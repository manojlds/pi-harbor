import type { RecordedTelemetrySpan } from "@earendil-works/pi-telemetry";
import { type SpanContext, SpanStatusCode } from "@opentelemetry/api";
import { type ReadableSpan, type SpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import { ERROR_TYPE } from "../src/otel.ts";

const carrierOf = (span: SpanContext) => ({ traceparent: `00-${span.traceId}-${span.spanId}-${span.traceFlags.toString(16).padStart(2, "0")}` });

/** An OpenTelemetry SDK that keeps every span it was given, in the order they began, for a test to read. */
export function recordingProvider(onEnd: (span: ReadableSpan) => void = () => {}) {
	const started: ReadableSpan[] = [];
	const ended: ReadableSpan[] = [];
	const processor: SpanProcessor = {
		onStart: (span) => void started.push(span as unknown as ReadableSpan),
		onEnd: (span) => {
			ended.push(span);
			onEnd(span);
		},
		forceFlush: async () => {},
		shutdown: async () => {},
	};
	const provider = new TracerProvider({ spanProcessors: [processor] });
	return {
		provider,
		tracer: provider.getTracer("test"),
		/** The spans as OpenTelemetry has them. */
		raw: (): readonly ReadableSpan[] => started,
		/** The spans as Pi's conformance suite reads them. */
		spans: (): RecordedTelemetrySpan[] =>
			started.map((span, index) => {
				const { [ERROR_TYPE]: errorName, ...attributes } = span.attributes;
				const parent = span.parentSpanContext;
				const local = parent === undefined ? -1 : started.findIndex((each) => each.spanContext().spanId === parent.spanId);
				const end = ended.indexOf(span);
				return {
					id: index,
					parentId: local === -1 ? null : local,
					context: carrierOf(span.spanContext()),
					parentContext: parent === undefined ? null : carrierOf(parent),
					links: span.links.map((link) => ({ context: carrierOf(link.context), attributes: (link.attributes ?? {}) as RecordedTelemetrySpan["attributes"] })),
					name: span.name,
					attributes: attributes as RecordedTelemetrySpan["attributes"],
					events: span.events.map((event) => ({ name: event.name, attributes: (event.attributes ?? {}) as RecordedTelemetrySpan["attributes"] })),
					status:
						span.status.code === SpanStatusCode.ERROR
							? { status: "error" as const, ...(typeof errorName === "string" ? { error: { name: errorName, message: span.status.message ?? "" } } : {}) }
							: { status: "ok" as const },
					settled: end !== -1,
					...(end === -1 ? {} : { endSequence: end }),
				};
			}),
	};
}
