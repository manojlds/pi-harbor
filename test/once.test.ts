import { createModels } from "@earendil-works/pi-ai/models";
import { fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry } from "@earendil-works/pi-durable";
import { afterAll, expect, it } from "vitest";
import { createHarbor } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId } from "./helpers.ts";

afterAll(closeTestPool);

it("a call that ends while the server is reading which calls wait is not run again", { timeout: 20_000 }, async () => {
	const ran = new Map<string, number>();
	const harbor = createHarbor({ connectionString: DATABASE_URL, name: "once", pollMs: 1 });
	const models = createModels();
	models.setProvider(fauxProvider({ provider: "faux", api: "faux-once", models: [{ id: "m" }] }).provider);
	harbor.defineAgent("once", {
		models,
		registry: createRegistry(),
		model: { provider: "faux", modelId: "m" },
		actions: { count: ({ requestId }) => void ran.set(requestId, (ran.get(requestId) ?? 0) + 1) },
	});
	await harbor.start();
	// What was read reaches the server late, as from a busy database: calls end in between.
	const query = harbor.pool.query.bind(harbor.pool) as (...args: unknown[]) => Promise<unknown>;
	(harbor.pool as { query: unknown }).query = async (...args: unknown[]) => {
		const result = await query(...args);
		if (String(args[0]).includes("status = 'pending' ORDER BY id")) await new Promise((resolve) => setTimeout(resolve, 5));
		return result;
	};
	try {
		const session = await harbor.sessions.create("once", { id: newSessionId() });
		await Promise.all(Array.from({ length: 10 }, async (_, line) => {
			for (let n = 0; n < 20; n++) await session.call("count", null, { requestId: `${line}-${n}` });
		}));
		await new Promise((resolve) => setTimeout(resolve, 100));
		expect(ran.size).toBe(200);
		expect([...ran].filter(([, times]) => times !== 1)).toEqual([]);
	} finally {
		await harbor.stop();
	}
});
