import { NodeSDK } from "@opentelemetry/sdk-node";
import type { HarborTelemetry } from "../src/index.ts";
import { otelTelemetry } from "../src/otel.ts";

/**
 * Traces and metrics, if `OTEL_EXPORTER_OTLP_ENDPOINT` says where to: any collector that takes OTLP. `mise run up` sets
 * it to the dashboard it starts. OpenTelemetry's SDK reads that and the other `OTEL_*` variables itself; pi-harbor only
 * hands it spans. Without the variable nothing is traced.
 */
export function startTelemetry(service: string): { readonly telemetry: HarborTelemetry | undefined; stop(): Promise<void> } {
	if (!process.env.OTEL_EXPORTER_OTLP_ENDPOINT) return { telemetry: undefined, stop: async () => {} };
	const sdk = new NodeSDK({ serviceName: process.env.OTEL_SERVICE_NAME ?? service });
	sdk.start();
	// What is still to be sent goes out before the process ends.
	return { telemetry: otelTelemetry(), stop: () => sdk.shutdown().catch(() => {}) };
}
