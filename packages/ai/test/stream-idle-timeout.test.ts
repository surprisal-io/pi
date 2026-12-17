import { createServer, type Server, type ServerResponse } from "node:http";
import type { Socket } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
	DEFAULT_STREAM_FIRST_EVENT_TIMEOUT_MS,
	DEFAULT_STREAM_IDLE_TIMEOUT_MS,
	guardAssistantEventStream,
	resolveStreamIdleTimeouts,
} from "../src/api/lazy.ts";
import { stream as streamOpenAICompletions } from "../src/api/openai-completions.ts";
import { createModels, createProvider } from "../src/models.ts";
import type { AssistantMessage, Model } from "../src/types.ts";
import { AssistantMessageEventStream } from "../src/utils/event-stream.ts";
import { isRetryableAssistantError } from "../src/utils/retry.ts";
import { normalizeContext } from "../src/utils/transcript.ts";

const baseModel: Model<"openai-completions"> = {
	id: "test-model",
	name: "Test Model",
	api: "openai-completions",
	provider: "openrouter",
	baseUrl: "http://127.0.0.1:1/v1",
	reasoning: false,
	input: ["text"],
	cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
	contextWindow: 100_000,
	maxTokens: 4_096,
};

function createPartial(text: string): AssistantMessage {
	return {
		role: "assistant",
		content: text ? [{ type: "text", text }] : [],
		api: baseModel.api,
		provider: baseModel.provider,
		model: baseModel.id,
		usage: {
			input: 0,
			output: 0,
			cacheRead: 0,
			cacheWrite: 0,
			totalTokens: 0,
			cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
		},
		stopReason: "pending",
		timestamp: Date.now(),
	};
}

describe("stream idle timeout", () => {
	afterEach(() => {
		vi.useRealTimers();
	});

	it("resolves defaults and coupling between first-event and inter-event budgets", () => {
		expect(resolveStreamIdleTimeouts()).toEqual({
			firstEventTimeoutMs: DEFAULT_STREAM_FIRST_EVENT_TIMEOUT_MS,
			idleTimeoutMs: DEFAULT_STREAM_IDLE_TIMEOUT_MS,
		});
		expect(resolveStreamIdleTimeouts({ streamIdleTimeoutMs: 0 })).toEqual({
			firstEventTimeoutMs: 0,
			idleTimeoutMs: 0,
		});
		expect(resolveStreamIdleTimeouts({ streamIdleTimeoutMs: 60_000 })).toEqual({
			firstEventTimeoutMs: DEFAULT_STREAM_FIRST_EVENT_TIMEOUT_MS,
			idleTimeoutMs: 60_000,
		});
		expect(resolveStreamIdleTimeouts({ streamIdleTimeoutMs: 600_000 })).toEqual({
			firstEventTimeoutMs: 600_000,
			idleTimeoutMs: 600_000,
		});
		expect(resolveStreamIdleTimeouts({ streamFirstEventTimeoutMs: 45_000 })).toEqual({
			firstEventTimeoutMs: 45_000,
			idleTimeoutMs: DEFAULT_STREAM_IDLE_TIMEOUT_MS,
		});
		expect(resolveStreamIdleTimeouts({ streamFirstEventTimeoutMs: 0 })).toEqual({
			firstEventTimeoutMs: 0,
			idleTimeoutMs: DEFAULT_STREAM_IDLE_TIMEOUT_MS,
		});
	});

	it("clears all timers after normal completion, timeout, and user abort", async () => {
		vi.useFakeTimers();

		// 1. Normal completion leaves zero timers.
		const okStream = guardAssistantEventStream(
			baseModel,
			() => {
				const inner = new AssistantMessageEventStream();
				queueMicrotask(() => {
					const doneMsg = { ...createPartial("ok"), stopReason: "stop" as const };
					inner.push({ type: "start", partial: createPartial("") });
					inner.push({ type: "text_delta", contentIndex: 0, delta: "ok", partial: createPartial("ok") });
					inner.push({ type: "done", reason: "stop", message: doneMsg });
					inner.end(doneMsg);
				});
				return inner;
			},
			{ streamFirstEventTimeoutMs: 1_000, streamIdleTimeoutMs: 500 },
		);
		const okResult = await okStream.result();
		expect(okResult.stopReason).toBe("stop");
		expect(vi.getTimerCount()).toBe(0);

		// 2. Idle timeout aborts inner signal, emits retryable error, and leaves zero timers.
		let innerAborted = false;
		const stalledStream = guardAssistantEventStream(
			baseModel,
			(signal) => {
				signal?.addEventListener("abort", () => {
					innerAborted = true;
				});
				const inner = new AssistantMessageEventStream();
				queueMicrotask(() => {
					// "start" alone does not satisfy first-event timeout.
					inner.push({ type: "start", partial: createPartial("") });
				});
				return inner;
			},
			{ streamFirstEventTimeoutMs: 1_000, streamIdleTimeoutMs: 500 },
		);
		await vi.advanceTimersByTimeAsync(1_000);
		const stalledResult = await stalledStream.result();
		expect(innerAborted).toBe(true);
		expect(stalledResult.stopReason).toBe("error");
		expect(stalledResult.errorMessage).toContain("1000ms");
		expect(isRetryableAssistantError(stalledResult)).toBe(true);
		expect(vi.getTimerCount()).toBe(0);

		// 3. User abort cancels timers immediately and preserves stopReason "aborted".
		const userController = new AbortController();
		const abortedStream = guardAssistantEventStream(
			baseModel,
			(signal) => {
				const inner = new AssistantMessageEventStream();
				signal?.addEventListener("abort", () => {
					const msg: AssistantMessage = {
						...createPartial(""),
						stopReason: "aborted",
						errorMessage: "Request was aborted",
					};
					inner.push({ type: "error", reason: "aborted", error: msg });
					inner.end(msg);
				});
				return inner;
			},
			{ signal: userController.signal, streamFirstEventTimeoutMs: 1_000, streamIdleTimeoutMs: 500 },
		);
		await vi.advanceTimersByTimeAsync(100);
		userController.abort();
		const abortedResult = await abortedStream.result();
		expect(abortedResult.stopReason).toBe("aborted");
		expect(vi.getTimerCount()).toBe(0);
	});

	it("guards non-openai streaming APIs through the shared Models.streamSimple path", async () => {
		vi.useFakeTimers();
		let abortedByGuard = false;
		const customModel: Model<"anthropic-messages"> = {
			id: "test-model",
			name: "Test Model",
			api: "anthropic-messages",
			provider: "custom-anthropic",
			baseUrl: "http://127.0.0.1:1/v1",
			reasoning: false,
			input: ["text"],
			cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
			contextWindow: 100_000,
			maxTokens: 4_096,
		};
		const models = createModels();
		models.setProvider(
			createProvider({
				id: "custom-anthropic",
				auth: {
					apiKey: {
						name: "Test key",
						resolve: async () => ({ auth: { apiKey: "test-key" } }),
					},
				},
				models: [customModel],
				api: {
					"anthropic-messages": {
						stream: () => new AssistantMessageEventStream(),
						streamSimple: (_model, _context, options) => {
							const inner = new AssistantMessageEventStream();
							options?.signal?.addEventListener("abort", () => {
								abortedByGuard = true;
							});
							queueMicrotask(() => {
								const partial = createPartial("partial");
								inner.push({ type: "start", partial });
								inner.push({ type: "text_delta", contentIndex: 0, delta: "partial", partial });
							});
							return inner;
						},
					},
				},
			}),
		);

		const stream = models.streamSimple(
			customModel,
			{ messages: [{ role: "user", content: "hi", timestamp: 1 }] },
			{ apiKey: "test-key", streamFirstEventTimeoutMs: 5_000, streamIdleTimeoutMs: 250 },
		);
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(250);
		const result = await stream.result();

		expect(abortedByGuard).toBe(true);
		expect(result.stopReason).toBe("error");
		expect(result.errorMessage).toContain("250ms");
		expect(isRetryableAssistantError(result)).toBe(true);
		expect(vi.getTimerCount()).toBe(0);
	});

	it("counts usage-only chunks as meaningful activity in direct openai-completions streams", async () => {
		const openSockets = new Set<Socket>();
		const server: Server = createServer((req, res: ServerResponse) => {
			req.resume();
			req.on("end", () => {
				res.writeHead(200, {
					"Content-Type": "text/event-stream",
					"Cache-Control": "no-cache",
					Connection: "close",
				});
				const timers: Array<ReturnType<typeof setTimeout>> = [];
				res.on("close", () => {
					for (const t of timers) clearTimeout(t);
				});
				res.write(
					`data: ${JSON.stringify({ id: "c1", choices: [{ index: 0, delta: { content: "hi" }, finish_reason: null }] })}\n\n`,
				);
				// Gap 1: 75ms -> usage-only chunk (resets 120ms idle timer).
				timers.push(
					setTimeout(() => {
						if (res.writableEnded || res.destroyed) return;
						res.write(
							`data: ${JSON.stringify({ id: "c1", choices: [], usage: { prompt_tokens: 5, completion_tokens: 1, total_tokens: 6 } })}\n\n`,
						);
					}, 75),
				);
				// Gap 2: another 75ms (total 150ms > 120ms since content chunk, but only 75ms since usage chunk).
				timers.push(
					setTimeout(() => {
						if (res.writableEnded || res.destroyed) return;
						res.write(
							`data: ${JSON.stringify({ id: "c1", choices: [{ index: 0, delta: {}, finish_reason: "stop" }] })}\n\n`,
						);
						res.write("data: [DONE]\n\n");
						res.end();
					}, 150),
				);
			});
		});
		server.on("connection", (socket) => {
			openSockets.add(socket);
			socket.on("close", () => openSockets.delete(socket));
		});
		await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
		const addr = server.address();
		if (!addr || typeof addr === "string") throw new Error("Expected TCP address");

		try {
			const model: Model<"openai-completions"> = {
				...baseModel,
				baseUrl: `http://127.0.0.1:${addr.port}/v1`,
			};
			const context = normalizeContext({
				messages: [{ role: "user", content: [{ type: "text", text: "hi" }], timestamp: 1 }],
			});
			const s = streamOpenAICompletions(model, context, {
				apiKey: "test-key",
				streamFirstEventTimeoutMs: 120,
				streamIdleTimeoutMs: 120,
			});
			const result = await s.result();
			expect(result.stopReason).toBe("stop");
			expect(result.usage.totalTokens).toBe(6);
		} finally {
			for (const socket of openSockets) socket.destroy();
			await new Promise<void>((resolve, reject) => server.close((err) => (err ? reject(err) : resolve())));
		}
	});
});
