import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AssistantMessage, Model } from "@earendil-works/pi-ai";
import { Type } from "typebox";
import { afterEach, describe, expect, it } from "vitest";
import type { AgentSessionEvent } from "../src/core/agent-session.ts";
import { AuthStorage } from "../src/core/auth-storage.ts";
import type { ToolDefinition } from "../src/core/extensions/types.ts";
import { createAgentSession } from "../src/core/sdk.ts";
import { SessionManager } from "../src/core/session-manager.ts";
import { SettingsManager } from "../src/core/settings-manager.ts";
import { createModelRegistry, getModelRuntime } from "./model-runtime-test-utils.ts";
import { createTestResourceLoader } from "./utilities.ts";

type RequestHandler = (req: IncomingMessage, res: ServerResponse, attempt: number) => void;

interface FakeSseServer {
	url: string;
	getRequestCount: () => number;
	getOpenSocketCount: () => number;
	getClosedRequestCount: () => number;
	close: () => Promise<void>;
}

function sseData(payload: unknown): string {
	return `data: ${JSON.stringify(payload)}\n\n`;
}

function writeCompleteAnswer(res: ServerResponse, text: string): void {
	res.writeHead(200, {
		"Content-Type": "text/event-stream",
		"Cache-Control": "no-cache",
		Connection: "close",
	});
	res.write(
		sseData({
			id: "chatcmpl-ok",
			object: "chat.completion.chunk",
			created: 1,
			model: "deepseek/deepseek-v4-flash",
			choices: [{ index: 0, delta: { role: "assistant", content: text }, finish_reason: null }],
		}),
	);
	res.write(
		sseData({
			id: "chatcmpl-ok",
			object: "chat.completion.chunk",
			created: 1,
			model: "deepseek/deepseek-v4-flash",
			choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
			usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
		}),
	);
	res.write("data: [DONE]\n\n");
	res.end();
}

function startKeepAlives(res: ServerResponse, intervalMs = 25): ReturnType<typeof setInterval> {
	const timer = setInterval(() => {
		if (!res.writableEnded && !res.destroyed) {
			res.write(": OPENROUTER PROCESSING\n\n");
		}
	}, intervalMs);
	const stop = () => clearInterval(timer);
	res.on("close", stop);
	res.on("finish", stop);
	return timer;
}

async function startFakeSseServer(handler: RequestHandler): Promise<FakeSseServer> {
	const openSockets = new Set<Socket>();
	let requestCount = 0;
	let closedRequests = 0;

	const server: Server = createServer((req, res) => {
		requestCount++;
		const attempt = requestCount;
		res.on("close", () => {
			closedRequests++;
		});
		// Drain request body before streaming response.
		req.resume();
		req.on("end", () => {
			handler(req, res, attempt);
		});
	});

	server.on("connection", (socket: Socket) => {
		openSockets.add(socket);
		socket.on("close", () => {
			openSockets.delete(socket);
		});
	});

	await new Promise<void>((resolve) => {
		server.listen(0, "127.0.0.1", () => resolve());
	});

	const address = server.address();
	if (!address || typeof address === "string") {
		throw new Error("Expected TCP server address");
	}

	return {
		url: `http://127.0.0.1:${address.port}/v1`,
		getRequestCount: () => requestCount,
		getOpenSocketCount: () => openSockets.size,
		getClosedRequestCount: () => closedRequests,
		close: async () => {
			for (const socket of openSockets) {
				socket.destroy();
			}
			await new Promise<void>((resolve, reject) => {
				server.close((err) => (err ? reject(err) : resolve()));
			});
		},
	};
}

async function waitForCondition(predicate: () => boolean, timeoutMs = 1_000): Promise<boolean> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (predicate()) return true;
		await new Promise((resolve) => setTimeout(resolve, 15));
	}
	return predicate();
}

describe("stream idle timeout (OpenAI-compatible SSE)", () => {
	const cleanups: Array<() => Promise<void> | void> = [];

	afterEach(async () => {
		while (cleanups.length > 0) {
			const cleanup = cleanups.pop()!;
			await cleanup();
		}
	});

	async function setupSession(options: {
		handler: RequestHandler;
		streamIdleTimeoutMs: number;
		streamFirstEventTimeoutMs: number;
		maxRetries?: number;
		baseDelayMs?: number;
	}) {
		const server = await startFakeSseServer(options.handler);
		cleanups.push(() => server.close());

		const tempDir = mkdtempSync(join(tmpdir(), "pi-stream-idle-"));
		cleanups.push(() => rmSync(tempDir, { recursive: true, force: true }));

		const authStorage = AuthStorage.create(join(tempDir, "auth.json"));
		await authStorage.modify("openrouter", async () => ({ type: "api_key", key: "test-key" }));
		const modelRegistry = await createModelRegistry(authStorage, join(tempDir, "models.json"));
		const modelRuntime = getModelRuntime(modelRegistry);
		cleanups.push(() => modelRuntime.dispose());

		const model: Model<"openai-completions"> = {
			id: "deepseek/deepseek-v4-flash",
			name: "DeepSeek V4 Flash (fake)",
			api: "openai-completions",
			provider: "openrouter",
			baseUrl: server.url,
			reasoning: true,
			input: ["text"],
			cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
			contextWindow: 128_000,
			maxTokens: 4_096,
		};

		let finishToolCalls = 0;
		const finishTool: ToolDefinition = {
			name: "finish",
			label: "Finish",
			description: "Complete the task with a summary",
			parameters: Type.Object({ summary: Type.String() }),
			execute: async (_toolCallId, params) => {
				finishToolCalls++;
				return {
					content: [{ type: "text", text: `finished: ${(params as { summary: string }).summary}` }],
					details: undefined,
				};
			},
		};

		const settingsManager = SettingsManager.inMemory({
			retry: {
				enabled: true,
				maxRetries: options.maxRetries ?? 2,
				baseDelayMs: options.baseDelayMs ?? 15,
				maxAgentDelayMs: 100,
			},
			streamIdleTimeoutMs: options.streamIdleTimeoutMs,
			streamFirstEventTimeoutMs: options.streamFirstEventTimeoutMs,
		});

		const resourceLoader = createTestResourceLoader();
		const sessionManager = SessionManager.inMemory(tempDir);
		const { session } = await createAgentSession({
			cwd: tempDir,
			agentDir: tempDir,
			model,
			modelRuntime,
			settingsManager,
			sessionManager,
			resourceLoader,
			customTools: [finishTool],
		});
		cleanups.push(() => session.dispose());

		const events: AgentSessionEvent[] = [];
		session.subscribe((event) => events.push(event));

		const promptWithBound = async (text: string, maxDurationMs = 1_500): Promise<void> => {
			let timedOut = false;
			let timer: ReturnType<typeof setTimeout> | undefined;
			try {
				await Promise.race([
					session.prompt(text),
					new Promise<never>((_, reject) => {
						timer = setTimeout(() => {
							timedOut = true;
							reject(new Error(`Prompt stalled past ${maxDurationMs}ms bound`));
						}, maxDurationMs);
					}),
				]);
			} finally {
				if (timer) clearTimeout(timer);
				if (timedOut) {
					await session.abort();
				}
			}
		};

		return {
			server,
			session,
			events,
			getFinishToolCalls: () => finishToolCalls,
			promptWithBound,
		};
	}

	it("(a) aborts and retries when stream sends full answer + tool call then only keep-alive comments forever", async () => {
		const { server, session, events, getFinishToolCalls, promptWithBound } = await setupSession({
			streamIdleTimeoutMs: 150,
			streamFirstEventTimeoutMs: 2_000,
			handler: (_req, res, attempt) => {
				if (attempt === 1) {
					res.writeHead(200, {
						"Content-Type": "text/event-stream",
						"Cache-Control": "no-cache",
						Connection: "close",
					});
					// Reproduces the Dec 17 Discovery stall: thinking + text + complete finish tool call, then keep-alives forever.
					res.write(
						sseData({
							id: "chatcmpl-stall-a",
							choices: [
								{
									index: 0,
									delta: { role: "assistant", reasoning_content: "Thinking..." },
									finish_reason: null,
								},
							],
						}),
					);
					res.write(
						sseData({
							id: "chatcmpl-stall-a",
							choices: [{ index: 0, delta: { content: "Almost done." }, finish_reason: null }],
						}),
					);
					res.write(
						sseData({
							id: "chatcmpl-stall-a",
							choices: [
								{
									index: 0,
									delta: {
										tool_calls: [
											{
												index: 0,
												id: "call_stalled_finish",
												type: "function",
												function: { name: "finish", arguments: '{"summary":"stalled"}' },
											},
										],
									},
									finish_reason: null,
								},
							],
						}),
					);
					startKeepAlives(res, 25);
					return;
				}
				writeCompleteAnswer(res, "recovered after post-answer keepalive stall");
			},
		});

		await promptWithBound("run task", 1_500);

		expect(server.getRequestCount()).toBe(2);
		expect(getFinishToolCalls()).toBe(0);

		const retryStarts = events.filter((event) => event.type === "auto_retry_start");
		const retryEnds = events.filter((event) => event.type === "auto_retry_end");
		expect(retryStarts).toHaveLength(1);
		expect(retryStarts[0].type === "auto_retry_start" && retryStarts[0].errorMessage).toMatch(/timed out/i);
		expect(retryEnds).toHaveLength(1);
		expect(retryEnds[0].type === "auto_retry_end" && retryEnds[0].success).toBe(true);

		const assistantMessages = session.messages.filter((m): m is AssistantMessage => m.role === "assistant");
		expect(assistantMessages).toHaveLength(1);
		expect(assistantMessages[0].stopReason).toBe("stop");
		expect(assistantMessages[0].content).toEqual([
			{ type: "text", text: "recovered after post-answer keepalive stall" },
		]);

		expect(await waitForCondition(() => server.getOpenSocketCount() === 0)).toBe(true);
		expect(server.getClosedRequestCount()).toBe(2);
	});

	it("(b) aborts and retries when stream goes silent mid tool-call arguments without executing the cut tool call", async () => {
		const { server, session, events, getFinishToolCalls, promptWithBound } = await setupSession({
			streamIdleTimeoutMs: 150,
			streamFirstEventTimeoutMs: 2_000,
			handler: (_req, res, attempt) => {
				if (attempt === 1) {
					res.writeHead(200, {
						"Content-Type": "text/event-stream",
						"Cache-Control": "no-cache",
						Connection: "close",
					});
					res.write(
						sseData({
							id: "chatcmpl-stall-b",
							choices: [
								{
									index: 0,
									delta: {
										role: "assistant",
										tool_calls: [
											{
												index: 0,
												id: "call_cut_args",
												type: "function",
												function: { name: "finish", arguments: '{"summary":"incomp' },
											},
										],
									},
									finish_reason: null,
								},
							],
						}),
					);
					// Goes completely silent mid-JSON arguments (no more bytes, no finish_reason).
					return;
				}
				writeCompleteAnswer(res, "recovered after cut tool call");
			},
		});

		await promptWithBound("call finish", 1_500);

		expect(server.getRequestCount()).toBe(2);
		expect(getFinishToolCalls()).toBe(0);

		const retryStarts = events.filter((event) => event.type === "auto_retry_start");
		expect(retryStarts).toHaveLength(1);
		expect(retryStarts[0].type === "auto_retry_start" && retryStarts[0].errorMessage).toMatch(/timed out/i);

		const assistantMessages = session.messages.filter((m): m is AssistantMessage => m.role === "assistant");
		expect(assistantMessages).toHaveLength(1);
		expect(assistantMessages[0].stopReason).toBe("stop");
		expect(assistantMessages[0].content).toEqual([{ type: "text", text: "recovered after cut tool call" }]);

		expect(await waitForCondition(() => server.getOpenSocketCount() === 0)).toBe(true);
	});

	it("(c) completes normally when stream is slow but alive with inter-chunk gaps below the limit", async () => {
		const { server, session, events, promptWithBound } = await setupSession({
			streamIdleTimeoutMs: 250,
			streamFirstEventTimeoutMs: 2_000,
			handler: (_req, res) => {
				res.writeHead(200, {
					"Content-Type": "text/event-stream",
					"Cache-Control": "no-cache",
					Connection: "close",
				});
				const parts = ["slow ", "but ", "steady ", "alive ", "answer"];
				const timers: Array<ReturnType<typeof setTimeout>> = [];
				res.on("close", () => {
					for (const t of timers) clearTimeout(t);
				});
				parts.forEach((part, index) => {
					timers.push(
						setTimeout(
							() => {
								if (res.writableEnded || res.destroyed) return;
								res.write(": keep-alive\n\n");
								res.write(
									sseData({
										id: "chatcmpl-slow-ok",
										choices: [{ index: 0, delta: { content: part }, finish_reason: null }],
									}),
								);
								if (index === parts.length - 1) {
									res.write(
										sseData({
											id: "chatcmpl-slow-ok",
											choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
										}),
									);
									res.write("data: [DONE]\n\n");
									res.end();
								}
							},
							(index + 1) * 65,
						),
					);
				});
			},
		});

		// Total stream time ~325ms exceeds the 250ms idle limit, but each gap (~65ms) is well below 250ms.
		await promptWithBound("slow stream", 2_500);

		expect(server.getRequestCount()).toBe(1);
		expect(events.filter((event) => event.type === "auto_retry_start")).toHaveLength(0);

		const assistantMessages = session.messages.filter((m): m is AssistantMessage => m.role === "assistant");
		expect(assistantMessages).toHaveLength(1);
		expect(assistantMessages[0].stopReason).toBe("stop");
		expect(assistantMessages[0].content).toEqual([{ type: "text", text: "slow but steady alive answer" }]);
		expect(await waitForCondition(() => server.getOpenSocketCount() === 0)).toBe(true);
	});

	it("(d) aborts and retries when stream sends nothing but keep-alives from the start", async () => {
		const { server, session, events, promptWithBound } = await setupSession({
			streamIdleTimeoutMs: 250,
			streamFirstEventTimeoutMs: 250,
			handler: (_req, res, attempt) => {
				if (attempt === 1) {
					res.writeHead(200, {
						"Content-Type": "text/event-stream",
						"Cache-Control": "no-cache",
						Connection: "close",
					});
					res.write(": OPENROUTER PROCESSING\n\n");
					startKeepAlives(res, 25);
					return;
				}
				writeCompleteAnswer(res, "recovered after keepalive-only start");
			},
		});

		await promptWithBound("hello", 1_500);

		expect(server.getRequestCount()).toBe(2);
		const retryStarts = events.filter((event) => event.type === "auto_retry_start");
		expect(retryStarts).toHaveLength(1);
		expect(retryStarts[0].type === "auto_retry_start" && retryStarts[0].errorMessage).toMatch(/timed out/i);

		const assistantMessages = session.messages.filter((m): m is AssistantMessage => m.role === "assistant");
		expect(assistantMessages).toHaveLength(1);
		expect(assistantMessages[0].stopReason).toBe("stop");
		expect(assistantMessages[0].content).toEqual([{ type: "text", text: "recovered after keepalive-only start" }]);
		expect(await waitForCondition(() => server.getOpenSocketCount() === 0)).toBe(true);
	});

	it("lets user abort win immediately without retrying and closes the socket", async () => {
		const { server, session, events } = await setupSession({
			streamIdleTimeoutMs: 5_000,
			streamFirstEventTimeoutMs: 5_000,
			handler: (_req, res) => {
				res.writeHead(200, {
					"Content-Type": "text/event-stream",
					"Cache-Control": "no-cache",
					Connection: "close",
				});
				startKeepAlives(res, 25);
			},
		});

		const startedAt = Date.now();
		const abortTimer = setTimeout(() => {
			void session.abort();
		}, 60);
		try {
			await session.prompt("wait then abort");
		} finally {
			clearTimeout(abortTimer);
		}
		const elapsedMs = Date.now() - startedAt;

		expect(elapsedMs).toBeLessThan(1_000);
		expect(server.getRequestCount()).toBe(1);
		expect(events.filter((event) => event.type === "auto_retry_start")).toHaveLength(0);

		const assistantMessages = session.messages.filter((m): m is AssistantMessage => m.role === "assistant");
		expect(assistantMessages).toHaveLength(1);
		expect(assistantMessages[0].stopReason).toBe("aborted");
		expect(await waitForCondition(() => server.getOpenSocketCount() === 0)).toBe(true);
	});

	it("honors a longer first-event budget than inter-event idle budget for slow reasoning models", async () => {
		const { server, session, events, promptWithBound } = await setupSession({
			streamFirstEventTimeoutMs: 800,
			streamIdleTimeoutMs: 120,
			handler: (_req, res) => {
				res.writeHead(200, {
					"Content-Type": "text/event-stream",
					"Cache-Control": "no-cache",
					Connection: "close",
				});
				const keepAlive = startKeepAlives(res, 30);
				// Pause 240ms before first token (> streamIdleTimeoutMs 120ms, < streamFirstEventTimeoutMs 800ms).
				const sendTimer = setTimeout(() => {
					clearInterval(keepAlive);
					if (res.writableEnded || res.destroyed) return;
					res.write(
						sseData({
							id: "chatcmpl-reasoning",
							choices: [{ index: 0, delta: { content: "reasoned answer" }, finish_reason: null }],
						}),
					);
					res.write(
						sseData({
							id: "chatcmpl-reasoning",
							choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
						}),
					);
					res.write("data: [DONE]\n\n");
					res.end();
				}, 240);
				res.on("close", () => clearTimeout(sendTimer));
			},
		});

		await promptWithBound("hard reasoning problem", 2_500);

		expect(server.getRequestCount()).toBe(1);
		expect(events.filter((event) => event.type === "auto_retry_start")).toHaveLength(0);
		const assistantMessages = session.messages.filter((m): m is AssistantMessage => m.role === "assistant");
		expect(assistantMessages).toHaveLength(1);
		expect(assistantMessages[0].stopReason).toBe("stop");
		expect(assistantMessages[0].content).toEqual([{ type: "text", text: "reasoned answer" }]);
		expect(await waitForCondition(() => server.getOpenSocketCount() === 0)).toBe(true);
	});

	it("accepts streamIdleTimeoutMs and streamFirstEventTimeoutMs directly on createAgentSession SDK options", async () => {
		const server = await startFakeSseServer((_req, res, attempt) => {
			if (attempt === 1) {
				res.writeHead(200, {
					"Content-Type": "text/event-stream",
					"Cache-Control": "no-cache",
					Connection: "close",
				});
				startKeepAlives(res, 25);
				return;
			}
			writeCompleteAnswer(res, "sdk option override works");
		});
		cleanups.push(() => server.close());

		const tempDir = mkdtempSync(join(tmpdir(), "pi-stream-idle-sdk-"));
		cleanups.push(() => rmSync(tempDir, { recursive: true, force: true }));

		const authStorage = AuthStorage.create(join(tempDir, "auth.json"));
		await authStorage.modify("openrouter", async () => ({ type: "api_key", key: "test-key" }));
		const modelRegistry = await createModelRegistry(authStorage, join(tempDir, "models.json"));
		const modelRuntime = getModelRuntime(modelRegistry);
		cleanups.push(() => modelRuntime.dispose());

		const model: Model<"openai-completions"> = {
			id: "deepseek/deepseek-v4-flash",
			name: "DeepSeek V4 Flash (fake)",
			api: "openai-completions",
			provider: "openrouter",
			baseUrl: server.url,
			reasoning: true,
			input: ["text"],
			cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
			contextWindow: 128_000,
			maxTokens: 4_096,
		};

		const { session } = await createAgentSession({
			cwd: tempDir,
			agentDir: tempDir,
			model,
			modelRuntime,
			settingsManager: SettingsManager.inMemory({
				retry: { enabled: true, maxRetries: 1, baseDelayMs: 10, maxAgentDelayMs: 50 },
			}),
			sessionManager: SessionManager.inMemory(tempDir),
			resourceLoader: createTestResourceLoader(),
			streamIdleTimeoutMs: 250,
			streamFirstEventTimeoutMs: 250,
		});
		cleanups.push(() => session.dispose());

		await session.prompt("hello via sdk options");

		expect(server.getRequestCount()).toBe(2);
		const assistantMessages = session.messages.filter((m): m is AssistantMessage => m.role === "assistant");
		expect(assistantMessages).toHaveLength(1);
		expect(assistantMessages[0].stopReason).toBe("stop");
		expect(assistantMessages[0].content).toEqual([{ type: "text", text: "sdk option override works" }]);
		expect(await waitForCondition(() => server.getOpenSocketCount() === 0)).toBe(true);
	});
});
