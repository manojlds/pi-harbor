import type { SpanAttributes, SpanLink, SpanOptions, SpanStatus, TelemetryCarrier, TelemetryContext, TelemetryMetrics, TelemetryPropagation, TelemetrySpan } from "@earendil-works/pi-telemetry";
import { type Attributes, context as active, createTraceState, isSpanContextValid, type Link, type Meter, metrics as meters, ROOT_CONTEXT, type SpanContext, SpanStatusCode, type Tracer, trace } from "@opentelemetry/api";
import type { HarborTelemetry } from "./telemetry.ts";

export interface OtelTelemetryOptions {
	/** Default: the tracer named `name` of the provider your OpenTelemetry SDK registered. */
	readonly tracer?: Tracer;
	/** Default: the meter named `name` of the provider your OpenTelemetry SDK registered. */
	readonly meter?: Meter;
	/** The instrumentation scope. Default `pi-harbor`. */
	readonly name?: string;
}

/** The attribute a failed span keeps its error's name in, as OpenTelemetry names it. */
export const ERROR_TYPE = "error.type";

const TRACEPARENT = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/;

/** Without what is undefined, and with arrays of its own: the caller may change its own afterwards. */
const clean = (attributes: SpanAttributes | undefined): Attributes => {
	const kept: Attributes = {};
	for (const [name, value] of Object.entries(attributes ?? {})) if (value !== undefined) kept[name] = Array.isArray(value) ? [...value] : (value as string | number | boolean);
	return kept;
};

/**
 * A harbor's telemetry as OpenTelemetry spans and metrics, through `@opentelemetry/api` alone: where they go is up to
 * the OpenTelemetry SDK your app starts, so to any collector that takes OTLP, by `OTEL_EXPORTER_OTLP_ENDPOINT`.
 * Without an SDK nothing is recorded and nothing fails.
 *
 * A trace is carried between servers as W3C `traceparent`. Each span is OpenTelemetry's active span while its work
 * runs, so that what other instrumentation records there (a database query, an HTTP request a tool makes) is under
 * it; and what is active where the harbor is called, such as a web framework's request span, is what `send()` goes on in.
 */
export function otelTelemetry(options: OtelTelemetryOptions = {}): HarborTelemetry {
	const name = options.name ?? "pi-harbor";
	const tracer = options.tracer ?? trace.getTracer(name);
	// Asked for when an instrument is made: there is no meter before the SDK has started.
	const meter = () => options.meter ?? meters.getMeter(name);
	/** The spans and remote parents of this adapter, by what the harbor holds of them. */
	const known = new WeakMap<TelemetryContext, SpanContext>();
	const within = (context: TelemetryContext | undefined) => {
		const parent = context === undefined ? undefined : known.get(context);
		return parent === undefined ? undefined : trace.setSpanContext(ROOT_CONTEXT, parent);
	};

	const metrics: TelemetryMetrics = {
		counter: (metric, { description, unit } = {}) => {
			const counter = meter().createCounter(metric, { description, unit });
			return { add: (value, attributes) => counter.add(value, clean(attributes)) };
		},
		upDownCounter: (metric, { description, unit } = {}) => {
			const counter = meter().createUpDownCounter(metric, { description, unit });
			return { add: (value, attributes) => counter.add(value, clean(attributes)) };
		},
		histogram: (metric, { description, unit, boundaries } = {}) => {
			const histogram = meter().createHistogram(metric, { description, unit, ...(boundaries === undefined ? {} : { advice: { explicitBucketBoundaries: [...boundaries] } }) });
			return { record: (value, attributes, context) => histogram.record(value, clean(attributes), within(context)) };
		},
	};

	const propagation: TelemetryPropagation = {
		inject: (context) => {
			const span = known.get(context);
			if (span === undefined) return undefined;
			const state = span.traceState?.serialize();
			return { traceparent: `00-${span.traceId}-${span.spanId}-${(span.traceFlags & 0xff).toString(16).padStart(2, "0")}`, ...(state ? { tracestate: state } : {}) };
		},
		extract: (carrier) => {
			const found = typeof carrier?.traceparent === "string" ? TRACEPARENT.exec(carrier.traceparent) : null;
			if (found === null) return root;
			const span: SpanContext = {
				traceId: found[1] as string,
				spanId: found[2] as string,
				traceFlags: Number.parseInt(found[3] as string, 16),
				isRemote: true,
				...(typeof carrier?.tracestate === "string" ? { traceState: createTraceState(carrier.tracestate) } : {}),
			};
			return isSpanContextValid(span) ? under(span) : root;
		},
	};

	const linksOf = (links: readonly SpanLink[] | undefined): Link[] =>
		(links ?? []).flatMap((link) => {
			const target = known.get(link.context);
			return target === undefined ? [] : [{ context: target, attributes: clean(link.attributes) }];
		});

	/** What a span that has ended gives to work started under it: the work runs, and nothing is recorded. */
	const inert: TelemetrySpan = {
		metrics,
		propagation,
		startSpan: (_options, callback) => {
			try {
				return Promise.resolve(callback(inert));
			} catch (error) {
				return Promise.reject(error);
			}
		},
		addLink: () => {},
		addEvent: () => {},
		setAttributes: () => {},
		setStatus: () => {},
	};

	function start<T>(parent: SpanContext | undefined, options: SpanOptions, callback: (span: TelemetrySpan) => T | Promise<T>): Promise<T> {
		const above = parent === undefined ? ROOT_CONTEXT : trace.setSpanContext(ROOT_CONTEXT, parent);
		const span = tracer.startSpan(options.name, { attributes: clean(options.attributes), links: linksOf(options.links), root: parent === undefined }, above);
		const own = span.spanContext();
		let settled = false;
		let said: SpanStatus | undefined;
		const self: TelemetrySpan = {
			metrics,
			propagation,
			startSpan: (child, work) => (settled ? inert.startSpan(child, work) : start(own, child, work)),
			addLink: (link) => {
				if (!settled) for (const each of linksOf([link])) span.addLink(each);
			},
			addEvent: (event, attributes) => {
				if (!settled) span.addEvent(event, clean(attributes));
			},
			setAttributes: (attributes) => {
				if (!settled) span.setAttributes(clean(attributes));
			},
			setStatus: (status) => {
				if (!settled) said = status;
			},
		};
		known.set(self, own);
		const end = (thrown?: { readonly error: unknown }) => {
			settled = true;
			const error = (error: unknown) => ({ name: (error as Error | undefined)?.name ?? "Error", message: String((error as Error | undefined)?.message ?? error) });
			const status: SpanStatus = said ?? (thrown === undefined ? { status: "ok" } : { status: "error", error: error(thrown.error) });
			// A span that went well is left unset, as OpenTelemetry has it.
			if (status.status === "error") {
				span.setStatus({ code: SpanStatusCode.ERROR, ...(status.error === undefined ? {} : { message: status.error.message }) });
				if (status.error !== undefined) span.setAttribute(ERROR_TYPE, status.error.name);
			}
			span.end();
		};
		let result: T | Promise<T>;
		try {
			result = active.with(trace.setSpan(above, span), () => callback(self));
		} catch (error) {
			end({ error });
			return Promise.reject(error);
		}
		return Promise.resolve(result).then(
			(value) => {
				end();
				return value;
			},
			(error: unknown) => {
				end({ error });
				throw error;
			},
		);
	}

	function under(parent: SpanContext): TelemetryContext {
		const context: TelemetryContext = { metrics, propagation, startSpan: (options, callback) => start(parent, options, callback) };
		known.set(context, parent);
		return context;
	}

	const root: HarborTelemetry = {
		metrics,
		propagation,
		startSpan: (options, callback) => start(undefined, options, callback),
		current: () => {
			const span = trace.getSpan(active.active())?.spanContext();
			return span !== undefined && isSpanContextValid(span) ? under(span) : undefined;
		},
	};
	return root;
}

export type { HarborTelemetry, TelemetryCarrier };
