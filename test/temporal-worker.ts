import { NativeConnection } from "@temporalio/worker";
import { appendFileSync } from "node:fs";
import { createHarbor } from "../src/index.ts";
import { otelTelemetry } from "../src/otel.ts";
import { recordingProvider } from "./otel-spans.ts";
import { createTemporalWorker } from "../src/temporal/worker.ts";
import { DATABASE_URL } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** A Temporal worker for the tests to kill, or with SIGTERM to drain. */
const env = process.env as Record<string, string>;
// With SPANS, every span that ends here is a line of that file, for the test to read.
const recording = env.SPANS === undefined ? undefined : recordingProvider((span) => appendFileSync(env.SPANS as string, `${JSON.stringify({ name: span.name, traceId: span.spanContext().traceId, attributes: span.attributes })}\n`));
const harbor = createHarbor({ connectionString: DATABASE_URL, name: env.NAME as string, leaseMs: 1_000, pollMs: 50, ...(recording === undefined ? {} : { telemetry: otelTelemetry({ tracer: recording.tracer }) }) });
defineTaskAgents(harbor, env.PREFIX as string);
const connection = await NativeConnection.connect({ address: env.TEMPORAL as string });
const worker = await createTemporalWorker(harbor, { connection, taskQueue: env.PREFIX as string, drainMs: 10_000 });
const running = worker.run();
console.log("ready");
await running;
await connection.close();
console.log("drained");
