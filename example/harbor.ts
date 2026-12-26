import { createHarbor, type Harbor } from "../src/index.ts";
import { defineAgents } from "./agents.ts";
import { chosenModel } from "./models.ts";

/** What the server and the workers have in common: the database, the limits and the agents. */
export async function openHarbor(name: string): Promise<Harbor> {
	const harbor = createHarbor({
		connectionString: process.env.DATABASE_URL ?? "postgres://harbor:harbor@127.0.0.1:55450/example",
		name,
		atOnce: { perUser: 5, total: 20 },
		spending: { total: { usd: 5, days: 1 } },
		log: (event, fields) => {
			if (/fail|lost/.test(event)) console.error(event, fields);
		},
	});
	defineAgents(harbor, { model: await chosenModel() });
	return harbor;
}

export const TEMPORAL = {
	address: process.env.TEMPORAL_ADDRESS ?? "127.0.0.1:7234",
	namespace: process.env.TEMPORAL_NAMESPACE ?? "default",
	taskQueue: process.env.TEMPORAL_TASK_QUEUE ?? "pi-harbor",
};
