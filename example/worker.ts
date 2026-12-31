import { NativeConnection } from "@temporalio/worker";
import { createTemporalWorker } from "../src/temporal/worker.ts";
import { openHarbor, TEMPORAL } from "./harbor.ts";

/** A worker. It says nothing about any agent: they come with the harbor. Start as many as you need. */
const { address, namespace, taskQueue } = TEMPORAL;
const connection = await NativeConnection.connect({ address });
const harbor = await openHarbor(`worker-${process.pid}`);
const worker = await createTemporalWorker(harbor, { connection, namespace, taskQueue, maxSessions: 20 });
await worker.run(); // until SIGINT or SIGTERM
await harbor.flush();
await connection.close();
