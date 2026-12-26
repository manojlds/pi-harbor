import { NativeConnection } from "@temporalio/worker";
import { createHarbor } from "../src/index.ts";
import { createTemporalWorker } from "../src/temporal/worker.ts";
import { DATABASE_URL } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** A Temporal worker for the tests to kill, or with SIGTERM to drain. */
const env = process.env as Record<string, string>;
const harbor = createHarbor({ connectionString: DATABASE_URL, name: env.NAME as string, leaseMs: 1_000, pollMs: 50 });
defineTaskAgents(harbor, env.PREFIX as string);
const connection = await NativeConnection.connect({ address: env.TEMPORAL as string });
const worker = await createTemporalWorker(harbor, { connection, taskQueue: env.PREFIX as string, drainMs: 10_000 });
const running = worker.run();
console.log("ready");
await running;
await connection.close();
console.log("drained");
