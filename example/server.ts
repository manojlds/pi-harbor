import { Client, Connection } from "@temporalio/client";
import { startDevServer } from "../src/dev/server.ts";
import { startTemporalDispatcher } from "../src/temporal/dispatcher.ts";
import { examples } from "./agents.ts";
import { openHarbor, TEMPORAL } from "./harbor.ts";

/** The chat server. It runs the assistant, and hands the agents marked `on: "workers"` to Temporal. */
const { address, namespace, taskQueue } = TEMPORAL;
const connection = await Connection.connect({ address });
const harbor = await openHarbor(`server-${process.pid}`);
const dispatcher = startTemporalDispatcher(harbor, { client: new Client({ connection, namespace }), taskQueue });
await harbor.start();

// The page to try them on. In your own app: `createChatEndpoint` from pi-harbor/chat, with your users.
const page = await startDevServer(harbor, { port: Number(process.env.PORT ?? 4010), allowHosts: process.env.ALLOW_HOSTS?.split(","), examples });
console.log(`Chat: ${page.url}`);
if (process.env.OTEL_EXPORTER_OTLP_ENDPOINT) console.log(`Traces go to ${process.env.OTEL_EXPORTER_OTLP_ENDPOINT}`);

const stop = async () => {
	await page.close();
	await dispatcher.stop();
	await harbor.stop({ drainMs: 10_000 });
	await harbor.flush();
	await connection.close();
	process.exit(0);
};
process.once("SIGINT", stop);
process.once("SIGTERM", stop);
