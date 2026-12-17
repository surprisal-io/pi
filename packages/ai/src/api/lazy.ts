import type { Api, AssistantMessage, AssistantMessageEvent, Model, ProviderStreams } from "../types.ts";
import { AssistantMessageEventStream } from "../utils/event-stream.ts";

/**
 * Default maximum idle time in milliseconds between meaningful provider stream
 * events (content, thinking, tool-call delta, usage, or terminal event).
 * 2 minutes tolerates slow generation bursts while recovering quickly from
 * mid-stream or post-answer keep-alive stalls.
 */
export const DEFAULT_STREAM_IDLE_TIMEOUT_MS = 120_000;

/**
 * Default maximum time in milliseconds to wait for the first meaningful stream
 * event. 5 minutes matches `httpIdleTimeoutMs` so large prompt prefills and
 * non-streaming reasoning models are not cut off before emitting their first token.
 */
export const DEFAULT_STREAM_FIRST_EVENT_TIMEOUT_MS = 300_000;

export interface StreamIdleTimeoutOptions {
	/** Maximum idle time in ms between meaningful stream events. `0` disables. */
	streamIdleTimeoutMs?: number;
	/** Maximum wait in ms before the first meaningful stream event. `0` disables. */
	streamFirstEventTimeoutMs?: number;
}

export interface ResolvedStreamIdleTimeouts {
	firstEventTimeoutMs: number;
	idleTimeoutMs: number;
}

/** Synchronous, read-only observation of the stream's existing forwarding path. */
export interface LazyStreamObserver {
	onEvent?(event: AssistantMessageEvent): void;
	onResult?(result: AssistantMessage | undefined): void;
}

export interface GuardAssistantEventStreamOptions extends StreamIdleTimeoutOptions {
	signal?: AbortSignal;
	observer?: LazyStreamObserver;
}

const EMPTY_USAGE = {
	input: 0,
	output: 0,
	cacheRead: 0,
	cacheWrite: 0,
	totalTokens: 0,
	cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
};

const streamActivityNotifiers = new WeakMap<AbortSignal, () => void>();
const TIMEOUT_SENTINEL = Symbol("stream-idle-timeout");

function normalizeTimeoutMs(value: number | undefined, fallback: number): number {
	if (value === undefined) return fallback;
	if (!Number.isFinite(value) || value < 0) return fallback;
	return Math.floor(value);
}

/**
 * Resolve effective first-event and inter-event stream idle timeouts.
 *
 * When `streamFirstEventTimeoutMs` is omitted:
 * - disabling `streamIdleTimeoutMs` (`0`) disables the whole stream idle watchdog;
 * - otherwise, the first-event limit is at least `DEFAULT_STREAM_FIRST_EVENT_TIMEOUT_MS`
 *   and scales up if `streamIdleTimeoutMs` is configured higher.
 */
export function resolveStreamIdleTimeouts(options?: StreamIdleTimeoutOptions): ResolvedStreamIdleTimeouts {
	const idleTimeoutMs = normalizeTimeoutMs(options?.streamIdleTimeoutMs, DEFAULT_STREAM_IDLE_TIMEOUT_MS);
	if (options?.streamFirstEventTimeoutMs !== undefined) {
		return {
			firstEventTimeoutMs: normalizeTimeoutMs(
				options.streamFirstEventTimeoutMs,
				DEFAULT_STREAM_FIRST_EVENT_TIMEOUT_MS,
			),
			idleTimeoutMs,
		};
	}
	if (idleTimeoutMs === 0) {
		return { firstEventTimeoutMs: 0, idleTimeoutMs: 0 };
	}
	return {
		firstEventTimeoutMs: Math.max(DEFAULT_STREAM_FIRST_EVENT_TIMEOUT_MS, idleTimeoutMs),
		idleTimeoutMs,
	};
}

/**
 * Returns true when an `AssistantMessageEvent` represents meaningful model
 * progress (content, thinking, tool-call progress, or a terminal event).
 * `"start"` only marks stream/header open and does not count as progress.
 */
export function isMeaningfulStreamEvent(event: AssistantMessageEvent): boolean {
	return event.type !== "start";
}

/** True when `signal` is already managed by an outer stream idle timeout guard. */
export function hasStreamIdleTimeoutGuard(signal: AbortSignal | undefined): boolean {
	return signal !== undefined && streamActivityNotifiers.has(signal);
}

/**
 * Notify an active stream idle timeout guard of meaningful provider activity
 * that does not emit its own `AssistantMessageEvent` (for example a usage-only chunk).
 */
export function notifyStreamActivity(signal: AbortSignal | undefined): void {
	if (!signal) return;
	streamActivityNotifiers.get(signal)?.();
}

function sanitizePartialMessage(message: AssistantMessage): AssistantMessage {
	return {
		...message,
		content: message.content.map((block) => {
			const sanitized = { ...block } as typeof block & { index?: number; partialJson?: string };
			delete sanitized.index;
			delete sanitized.partialJson;
			return sanitized;
		}),
	};
}

function createTerminalErrorMessage(
	model: Model<Api>,
	partial: AssistantMessage | undefined,
	timestamp: number,
	stopReason: "error" | "aborted",
	errorMessage: string,
): AssistantMessage {
	if (partial) {
		return {
			...sanitizePartialMessage(partial),
			stopReason,
			errorMessage,
		};
	}
	return {
		role: "assistant",
		content: [],
		api: model.api,
		provider: model.provider,
		model: model.id,
		usage: { ...EMPTY_USAGE, cost: { ...EMPTY_USAGE.cost } },
		stopReason,
		errorMessage,
		timestamp,
	};
}

function hasResult(
	source: AsyncIterable<AssistantMessageEvent>,
): source is AsyncIterable<AssistantMessageEvent> & { result(): Promise<AssistantMessage> } {
	return typeof (source as { result?: unknown }).result === "function";
}

function extractPartial(event: AssistantMessageEvent): AssistantMessage | undefined {
	if (event.type === "done" || event.type === "error") return undefined;
	return event.partial;
}

async function forwardStream(
	target: AssistantMessageEventStream,
	source: AsyncIterable<AssistantMessageEvent>,
	observer: LazyStreamObserver | undefined,
	observeResult: (result: AssistantMessage | undefined) => void,
): Promise<void> {
	let result: AssistantMessage | undefined;
	for await (const event of source) {
		target.push(event);
		observer?.onEvent?.(event);
		if (event.type === "done") result = event.message;
		else if (event.type === "error") result = event.error;
	}
	if (hasResult(source)) result = await source.result();
	target.end(result);
	observeResult(result);
}

/**
 * Guards an `AssistantMessageEventStream` producer with first-event and
 * inter-event meaningful-activity idle timeouts.
 *
 * When the watchdog expires, it aborts the per-request child `AbortController`
 * passed to `start` (closing underlying HTTP/SSE sockets cleanly), stops
 * consuming the inner stream, and terminates the returned stream with a
 * retryable `stopReason: "error"` message. Caller aborts always win immediately.
 */
export function guardAssistantEventStream(
	model: Model<Api>,
	start: (
		signal: AbortSignal | undefined,
	) => Promise<AsyncIterable<AssistantMessageEvent>> | AsyncIterable<AssistantMessageEvent>,
	options: GuardAssistantEventStreamOptions = {},
): AssistantMessageEventStream {
	const startedAt = Date.now();
	const outer = new AssistantMessageEventStream();
	const callerSignal = options.signal;
	const observer = options.observer;
	const timeouts = resolveStreamIdleTimeouts(options);
	const guardEnabled =
		!hasStreamIdleTimeoutGuard(callerSignal) && (timeouts.firstEventTimeoutMs > 0 || timeouts.idleTimeoutMs > 0);

	let observedResult = false;
	const observeResult = (result: AssistantMessage | undefined): void => {
		if (observedResult) return;
		observedResult = true;
		observer?.onResult?.(result);
	};

	if (!guardEnabled) {
		void (async () => {
			try {
				const inner = await start(callerSignal);
				await forwardStream(outer, inner, observer, observeResult);
			} catch (error) {
				const reason = callerSignal?.aborted ? "aborted" : "error";
				const message = createTerminalErrorMessage(
					model,
					undefined,
					startedAt,
					reason,
					error instanceof Error ? error.message : String(error),
				);
				const event: AssistantMessageEvent = { type: "error", reason, error: message };
				outer.push(event);
				observer?.onEvent?.(event);
				outer.end(message);
				observeResult(message);
			}
		})();
		return outer;
	}

	const controller = new AbortController();
	let timer: ReturnType<typeof setTimeout> | undefined;
	let finished = false;
	let receivedMeaningfulEvent = false;
	let lastPartial: AssistantMessage | undefined;
	let timedOut: { phase: "first_event" | "between_events"; timeoutMs: number; errorMessage: string } | undefined;
	let resolveTimeoutWaiter: (() => void) | undefined;
	const timeoutPromise = new Promise<typeof TIMEOUT_SENTINEL>((resolve) => {
		resolveTimeoutWaiter = () => resolve(TIMEOUT_SENTINEL);
	});

	const clearTimer = (): void => {
		if (timer !== undefined) {
			clearTimeout(timer);
			timer = undefined;
		}
	};

	const armTimer = (): void => {
		clearTimer();
		if (finished || timedOut || callerSignal?.aborted) return;
		const timeoutMs = receivedMeaningfulEvent ? timeouts.idleTimeoutMs : timeouts.firstEventTimeoutMs;
		if (timeoutMs <= 0) return;
		const phase = receivedMeaningfulEvent ? "between_events" : "first_event";
		timer = setTimeout(() => {
			timer = undefined;
			if (finished || callerSignal?.aborted) return;
			const errorMessage =
				phase === "first_event"
					? `Provider stream timed out after ${timeoutMs}ms waiting for first event`
					: `Provider stream timed out after ${timeoutMs}ms without events`;
			timedOut = { phase, timeoutMs, errorMessage };
			controller.abort(new Error(errorMessage));
			resolveTimeoutWaiter?.();
		}, timeoutMs);
	};

	const markMeaningfulActivity = (): void => {
		if (finished || timedOut || callerSignal?.aborted) return;
		receivedMeaningfulEvent = true;
		armTimer();
	};

	const onCallerAbort = (): void => {
		clearTimer();
		if (!controller.signal.aborted) {
			controller.abort(callerSignal?.reason);
		}
	};

	if (callerSignal) {
		if (callerSignal.aborted) {
			onCallerAbort();
		} else {
			callerSignal.addEventListener("abort", onCallerAbort, { once: true });
		}
	}

	streamActivityNotifiers.set(controller.signal, markMeaningfulActivity);

	const emitTimeoutAndEnd = (): void => {
		if (!timedOut) return;
		const finalMessage = createTerminalErrorMessage(model, lastPartial, startedAt, "error", timedOut.errorMessage);
		const event: AssistantMessageEvent = { type: "error", reason: "error", error: finalMessage };
		outer.push(event);
		observer?.onEvent?.(event);
		outer.end(finalMessage);
		observeResult(finalMessage);
	};

	void (async () => {
		let iterator: AsyncIterator<AssistantMessageEvent> | undefined;
		try {
			armTimer();
			const startPromise = Promise.resolve().then(() => start(controller.signal));
			startPromise.catch(() => {});
			const started = await Promise.race([startPromise, timeoutPromise]);
			if (started === TIMEOUT_SENTINEL || timedOut) {
				emitTimeoutAndEnd();
				return;
			}

			const inner = started;
			iterator = inner[Symbol.asyncIterator]();
			let result: AssistantMessage | undefined;

			while (true) {
				const nextPromise = iterator.next();
				nextPromise.catch(() => {});
				const settled = await Promise.race([nextPromise, timeoutPromise]);
				if (settled === TIMEOUT_SENTINEL || timedOut) {
					void iterator.return?.().catch(() => {});
					emitTimeoutAndEnd();
					return;
				}
				if (settled.done) break;

				const event = settled.value;
				const partial = extractPartial(event);
				if (partial) lastPartial = partial;

				if (event.type === "done" || event.type === "error") {
					clearTimer();
					if (event.type === "done") result = event.message;
					else result = event.error;
					outer.push(event);
					observer?.onEvent?.(event);
					break;
				}

				if (isMeaningfulStreamEvent(event)) {
					markMeaningfulActivity();
				}

				outer.push(event);
				observer?.onEvent?.(event);
			}

			clearTimer();
			if (result === undefined && hasResult(inner)) {
				result = await inner.result();
			}
			outer.end(result);
			observeResult(result);
		} catch (error) {
			clearTimer();
			if (timedOut && !callerSignal?.aborted) {
				emitTimeoutAndEnd();
				return;
			}
			const reason = callerSignal?.aborted ? "aborted" : "error";
			const message = createTerminalErrorMessage(
				model,
				lastPartial,
				startedAt,
				reason,
				error instanceof Error ? error.message : String(error),
			);
			const event: AssistantMessageEvent = { type: "error", reason, error: message };
			outer.push(event);
			observer?.onEvent?.(event);
			outer.end(message);
			observeResult(message);
		} finally {
			finished = true;
			clearTimer();
			streamActivityNotifiers.delete(controller.signal);
			callerSignal?.removeEventListener("abort", onCallerAbort);
		}
	})();

	return outer;
}

/**
 * Returns a stream synchronously while running async setup (auth resolution,
 * lazy module loading) behind it. Setup failures terminate the stream with an
 * error event.
 */
export function lazyStream(
	model: Model<Api>,
	setup: () => Promise<AsyncIterable<AssistantMessageEvent>>,
	observer?: LazyStreamObserver,
	signal?: AbortSignal,
): AssistantMessageEventStream {
	const startedAt = Date.now();
	const outer = new AssistantMessageEventStream();
	let observedResult = false;
	const observeResult = (result: AssistantMessage | undefined): void => {
		if (observedResult) return;
		observedResult = true;
		observer?.onResult?.(result);
	};

	setup()
		.then((inner) => forwardStream(outer, inner, observer, observeResult))
		.catch((error) => {
			const reason = signal?.aborted ? "aborted" : "error";
			const message = createTerminalErrorMessage(
				model,
				undefined,
				startedAt,
				reason,
				error instanceof Error ? error.message : String(error),
			);
			const event: AssistantMessageEvent = { type: "error", reason, error: message };
			outer.push(event);
			observer?.onEvent?.(event);
			outer.end(message);
			observeResult(message);
		});

	return outer;
}

/**
 * Wraps a dynamically imported API implementation module as `ProviderStreams`.
 * The module loads on first stream call; the host's import cache deduplicates
 * loads. Load failures terminate the returned stream with an error event.
 */
export interface LazyApiCapabilities {
	fetchDeferred?: boolean;
	cancelDeferred?: boolean;
}

export function lazyApi(load: () => Promise<ProviderStreams>, capabilities?: LazyApiCapabilities): ProviderStreams {
	const api: ProviderStreams = {
		stream: (model, context, options) =>
			lazyStream(model, async () => (await load()).stream(model, context, options), undefined, options?.signal),
		streamSimple: (model, context, options) =>
			lazyStream(
				model,
				async () => (await load()).streamSimple(model, context, options),
				undefined,
				options?.signal,
			),
	};

	if (capabilities?.fetchDeferred) {
		api.fetchDeferred = (model, handle, options) =>
			lazyStream(
				model,
				async () => {
					const implementation = await load();
					if (!implementation.fetchDeferred) throw new Error("API does not support deferred responses");
					return implementation.fetchDeferred(model, handle, options);
				},
				undefined,
				options?.signal,
			);
	}
	if (capabilities?.cancelDeferred) {
		api.cancelDeferred = async (model, handle, options) => {
			const implementation = await load();
			if (!implementation.cancelDeferred) throw new Error("API cannot cancel deferred responses");
			await implementation.cancelDeferred(model, handle, options);
		};
	}

	return api;
}
