import { afterAll, beforeAll, expect, it } from "vitest";
import { createHarbor, type Harbor } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Its own each time, so what an earlier run left is not counted. */
const PREFIX = `delete-${Date.now()}-`;
let servers: Harbor[] = [];
beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	servers = ["d1", "d2"].map((name) => createHarbor({ connectionString: DATABASE_URL, name, pollMs: 50, idleMs: 200 }));
	for (const server of servers) {
		defineTaskAgents(server, PREFIX);
		await server.start();
	}
});
afterAll(async () => {
	await Promise.all(servers.map((server) => server.stop()));
	await closeTestPool();
});

it("sessions deleted while they and their agents are at work go without an error, and leave nothing", { timeout: 40_000 }, async () => {
	const [harbor] = servers as [Harbor];
	const pool = await testPool();
	const deadlocks = async () => Number((await pool.query<{ deadlocks: string }>("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()")).rows[0]?.deadlocks);
	const before = await deadlocks();
	const results = await Promise.allSettled(Array.from({ length: 120 }, async (_, n) => {
		const session = await harbor.sessions.create(`${PREFIX}lead`, { id: newSessionId() });
		await session.send(
			n % 2 === 0
				? `delegate worker delegate worker a${n}; delegate worker b${n}`
				: `script await Promise.all([1, 2, 3, 4, 5, 6].map((r) => tools.run_agent({ agent: "PREFIXworker", task: "r" + r })));`,
		);
		await new Promise((resolve) => setTimeout(resolve, 20 + (n * 37) % 1500));
		await harbor.sessions.delete(session.id);
		expect(await harbor.tasks.list({ under: session.id })).toEqual([]);
	}));
	expect(results.filter((result) => result.status === "rejected").map((result) => String((result as PromiseRejectedResult).reason))).toEqual([]);
	await new Promise((resolve) => setTimeout(resolve, 1500));
	expect(await deadlocks()).toBe(before);
	const left = await pool.query("SELECT session_id FROM pw_sessions WHERE agent LIKE $1", [`${PREFIX}%`]);
	expect(left.rowCount).toBe(0);
});
