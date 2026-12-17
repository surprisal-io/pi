import { createServer, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { stream } from "../src/api/openai-completions.ts";
import type { AssistantMessage, Model } from "../src/types.ts";
import { isRetryableAssistantError } from "../src/utils/retry.ts";
import { normalizeContext } from "../src/utils/transcript.ts";

type Script = (res: ServerResponse) => void;

let server: Server | undefined;
const timers: NodeJS.Timeout[] = [];

afterEach(async () => {
	for (const timer of timers.splice(0)) clearInterval(timer);
	server?.closeAllConnections();
	await new Promise<void>((resolve) => (server ? server.close(() => resolve()) : resolve()));
	server = undefined;
});

const chunk = (delta: object, finishReason: string | null = null) =>
	`data: ${JSON.stringify({
		id: "chatcmpl-1",
		object: "chat.completion.chunk",
		created: 0,
		model: "test-model",
		choices: [{ index: 0, delta, finish_reason: finishReason }],
	})}\n\n`;

async function run(script: Script, timeoutMs: number): Promise<AssistantMessage> {
	server = createServer((_req, res) => {
		res.writeHead(200, { "content-type": "text/event-stream" });
		script(res);
	});
	await new Promise<void>((resolve) => server?.listen(0, "127.0.0.1", resolve));
	const { port } = server.address() as AddressInfo;
	const model: Model<"openai-completions"> = {
		id: "test-model",
		name: "Test Model",
		api: "openai-completions",
		provider: "openrouter",
		baseUrl: `http://127.0.0.1:${port}/v1`,
		reasoning: false,
		input: ["text"],
		cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
		contextWindow: 100_000,
		maxTokens: 4_096,
	};
	const context = normalizeContext({ messages: [{ role: "user", content: "hi", timestamp: 0 }] });
	return stream(model, context, { apiKey: "test-key", timeoutMs }).result();
}

const keepAliveForever: Script = (res) => {
	timers.push(setInterval(() => res.write(": OPENROUTER PROCESSING\n\n"), 20));
};

describe("openai-completions stream idle timeout", () => {
	it("delivers a complete answer when the provider never closes the stream", async () => {
		const startedAt = Date.now();
		const message = await run((res) => {
			res.write(chunk({ role: "assistant", content: "done" }));
			res.write(chunk({}, "stop"));
			keepAliveForever(res);
		}, 200);

		expect(Date.now() - startedAt).toBeLessThan(2_000);
		expect(message.stopReason).toBe("stop");
		expect(message.content).toEqual([{ type: "text", text: "done" }]);
	});

	it("fails with a retryable error when the stream goes silent mid-answer", async () => {
		const message = await run((res) => {
			res.write(chunk({ role: "assistant", content: "par" }));
			keepAliveForever(res);
		}, 200);

		expect(message.stopReason).toBe("error");
		expect(message.errorMessage).toBe("Provider stream timed out after 200ms without events");
		expect(isRetryableAssistantError(message)).toBe(true);
	});

	it("fails with a retryable error when only keep-alive comments ever arrive", async () => {
		const message = await run(keepAliveForever, 200);

		expect(message.stopReason).toBe("error");
		expect(message.errorMessage).toBe("Provider stream timed out after 200ms without events");
		expect(isRetryableAssistantError(message)).toBe(true);
	});

	it("lets a slow stream finish when every gap is below the limit", async () => {
		const message = await run((res) => {
			const parts = ["a", "b", "c", "d"];
			const timer = setInterval(() => {
				const part = parts.shift();
				if (part !== undefined) {
					res.write(chunk({ role: "assistant", content: part }));
					return;
				}
				clearInterval(timer);
				res.write(chunk({}, "stop"));
				res.end("data: [DONE]\n\n");
			}, 120);
			timers.push(timer);
		}, 300);

		expect(message.stopReason).toBe("stop");
		expect(message.content).toEqual([{ type: "text", text: "abcd" }]);
	});
});
