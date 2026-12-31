import { createHarbor, type Harbor } from "../src/index.ts";
import { defineAgents } from "./agents.ts";
import { chosenModel, reportedCost } from "./models.ts";
import { startTelemetry } from "./telemetry.ts";

/** What the server and the workers have in common: the database, the limits, the agents, and where traces go. */
export async function openHarbor(name: string): Promise<Harbor & { /** After `stop()`: sends the traces that are left. */ flush(): Promise<void> }> {
	// `server-123` is the service `pi-harbor-server`.
	const tracing = startTelemetry(`pi-harbor-${name.replace(/-\d+$/, "")}`);
	const harbor = createHarbor({
		connectionString: process.env.DATABASE_URL ?? "postgres://harbor:harbor@127.0.0.1:55450/example",
		name,
		atOnce: { perUser: 5, total: 20 },
		spending: { total: { usd: 5, days: 1 } },
		reportedCost: reportedCost(),
		telemetry: tracing.telemetry,
		// What was said, in the traces too: for a dashboard on this machine. Elsewhere, think about who can read them.
		traceContent: process.env.TRACE_CONTENT === "1",
		log: (event, fields) => {
			if (/fail|lost/.test(event)) console.error(event, fields);
		},
	});
	defineAgents(harbor, { model: await chosenModel() });
	return Object.assign(harbor, { flush: tracing.stop });
}

export const TEMPORAL = {
	address: process.env.TEMPORAL_ADDRESS ?? "127.0.0.1:7234",
	namespace: process.env.TEMPORAL_NAMESPACE ?? "default",
	taskQueue: process.env.TEMPORAL_TASK_QUEUE ?? "pi-harbor",
};
