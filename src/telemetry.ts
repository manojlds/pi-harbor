import type { SpanAttributes, SpanOptions, TelemetryCarrier, TelemetryContext, TelemetrySpan } from "@earendil-works/pi-telemetry";

/**
 * Where a harbor's traces go: a Pi `TelemetryContext`, such as `otelTelemetry()` from `pi-harbor/otel`. Every session's
 * Harness gets it, so Pi Durable's and Pi AI's spans are recorded too. With `propagation`, a trace goes on across
 * sessions and servers: what sent an input, or started a task, is the parent of the run that follows.
 */
export interface HarborTelemetry extends TelemetryContext {
	/**
	 * The span that is current where this is called, if the backend keeps track of one, such as OpenTelemetry's active
	 * span: what `send()`, `call()` and `tasks.start()` continue when the caller is inside one.
	 */
	current?(): TelemetryContext | undefined;
}

/** The span of Pi Durable that admits an input and begins its trace. */
const SUBMIT = "pi.durable.submit";

/** The trace to go on in, as stored with a call or a task: `from`'s, or the current span's. Null if there is none. */
export function traceOf(telemetry: HarborTelemetry | undefined, from?: TelemetryContext): string | null {
	const propagation = telemetry?.propagation;
	if (telemetry === undefined || propagation === undefined) return null;
	try {
		const current = () => {
			const span = telemetry.current?.();
			return span === undefined ? undefined : propagation.inject(span);
		};
		const carrier = (from === undefined ? undefined : propagation.inject(from)) ?? current();
		return carrier === undefined ? null : JSON.stringify(carrier);
	} catch {
		return null; // telemetry never fails the work
	}
}

/** What a stored trace names, as the parent of what goes on in it; the root if there is none. */
export function parentOf(telemetry: HarborTelemetry, trace: string | null | undefined): TelemetryContext {
	if (trace == null || telemetry.propagation === undefined) return telemetry;
	try {
		return telemetry.propagation.extract(JSON.parse(trace) as TelemetryCarrier);
	} catch {
		return telemetry;
	}
}

/**
 * A session's telemetry. Pi Durable begins a trace of its own for every input; `under` makes the inputs admitted
 * within `work` go on in `parent`'s trace instead, so that a chat's request, the run it starts and the agents that run
 * hands work to are one trace. One at a time: a session's calls are.
 */
export function routed(telemetry: HarborTelemetry): { readonly telemetry: TelemetryContext; under<T>(parent: TelemetryContext, work: () => Promise<T>): Promise<T> } {
	let parent: TelemetryContext | undefined;
	return {
		telemetry: {
			metrics: telemetry.metrics,
			propagation: telemetry.propagation,
			startSpan: <T>(options: SpanOptions, callback: (span: TelemetrySpan) => T | Promise<T>) => (options.name === SUBMIT && parent !== undefined ? parent : telemetry).startSpan(options, callback),
		},
		under: async (span, work) => {
			parent = span;
			try {
				return await work();
			} finally {
				parent = undefined;
			}
		},
	};
}

/** `work` in a span under `parent`, or by itself if nothing is traced. */
export const spanned = <T>(parent: TelemetryContext | undefined, name: string, attributes: SpanAttributes, work: (span: TelemetrySpan | undefined) => Promise<T>): Promise<T> =>
	parent === undefined ? work(undefined) : parent.startSpan({ name, attributes }, work);

/** Marks `span` failed, with a message cut to what a trace should hold. */
export const failed = (span: TelemetrySpan | undefined, name: string, error: unknown): void => span?.setStatus({ status: "error", error: { name, message: String((error as Error)?.message ?? error).slice(0, 500) } });
