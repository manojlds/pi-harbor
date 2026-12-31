import { createTelemetryAdapterConformance, type TelemetryAdapterFixture } from "@earendil-works/pi-telemetry/testing";
import { describe, expect, it } from "vitest";
import { otelTelemetry } from "../src/otel.ts";
import { recordingProvider } from "./otel-spans.ts";

/** `otelTelemetry` is a Pi telemetry adapter: Pi's own suite for adapters, on a real OpenTelemetry SDK. */

const conformance = createTelemetryAdapterConformance(async () => {
	const recording = recordingProvider();
	const context = otelTelemetry({ tracer: recording.tracer });
	return {
		context,
		propagation: context.propagation,
		getSpans: async () => recording.spans(),
		[Symbol.asyncDispose]: () => recording.provider.shutdown(),
	} satisfies TelemetryAdapterFixture;
});

for (const group of new Set(conformance.map((each) => each.group))) {
	describe(group, () => {
		for (const each of conformance.filter((candidate) => candidate.group === group)) it(each.name, () => each.run());
	});
}

describe("as OpenTelemetry", () => {
	it("carries a trace as W3C traceparent, and takes one made elsewhere", async () => {
		const recording = recordingProvider();
		const telemetry = otelTelemetry({ tracer: recording.tracer });
		const parent = telemetry.propagation?.extract({ traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", tracestate: "vendor=1" });
		await parent?.startSpan({ name: "child" }, (span) => {
			expect(telemetry.propagation?.inject(span)).toEqual({ traceparent: expect.stringMatching(/^00-0af7651916cd43dd8448eb211c80319c-[0-9a-f]{16}-01$/), tracestate: "vendor=1" });
		});
		const [child] = recording.raw();
		expect(child?.parentSpanContext?.spanId).toBe("b7ad6b7169203331");
		expect(child?.parentSpanContext?.isRemote).toBe(true);
	});

	it("without an SDK records nothing and runs the work", async () => {
		const telemetry = otelTelemetry();
		expect(await telemetry.startSpan({ name: "unrecorded" }, (span) => span.startSpan({ name: "child" }, () => 7))).toBe(7);
		telemetry.metrics?.counter("unrecorded").add(1);
		expect(telemetry.current?.()).toBeUndefined();
	});
});
