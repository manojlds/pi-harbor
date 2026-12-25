import { afterAll, beforeAll, expect, it } from "vitest";
import { createHarbor, type Harbor } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Single writes of a server that fail, as when its connection breaks under them. */

const PREFIX = `lost-${Date.now()}-`;
let harbor: Harbor;
/** The next queries whose text includes this fail, this many times. */
let failing: { text: string; times: number } | undefined;

beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	harbor = createHarbor({ connectionString: DATABASE_URL, name: "lost", pollMs: 50 });
	defineTaskAgents(harbor, PREFIX);
	const query = harbor.pool.query.bind(harbor.pool) as (...args: unknown[]) => Promise<unknown>;
	(harbor.pool as { query: unknown }).query = async (...args: unknown[]) => {
		if (failing !== undefined && failing.times > 0 && String(args[0]).includes(failing.text)) {
			failing.times--;
			throw new Error("Connection terminated unexpectedly");
		}
		return query(...args);
	};
	await harbor.start();
});
afterAll(async () => {
	await harbor.stop();
	await closeTestPool();
});

it("a task's end that could not be stored is stored soon after, not when its session is let go", { timeout: 15_000 }, async () => {
	failing = { text: "UPDATE pw_work w SET status", times: 2 };
	const id = await harbor.tasks.start({ agent: `${PREFIX}worker`, content: "hello" }, { id: newSessionId() });
	expect(await harbor.tasks.wait(id, { timeoutMs: 4000 })).toEqual({ status: "done", text: "echo: hello" });
	expect(failing.times).toBe(0);
});

it("an answer to an ask that could not be stored is stored soon after", { timeout: 15_000 }, async () => {
	const session = await harbor.sessions.create(`${PREFIX}worker`, { id: newSessionId() });
	failing = { text: "WITH settled AS (UPDATE pw_calls", times: 2 };
	expect(await session.ask("hello", { timeoutMs: 4000 })).toEqual({ status: "done", text: "echo: hello" });
	expect(failing.times).toBe(0);
});

it("a wake state that could not be stored is stored soon after, or no other server would know of the work", { timeout: 15_000 }, async () => {
	const session = await harbor.sessions.create(`${PREFIX}worker`, { id: newSessionId() });
	const active = async () => (await session.info())?.active;
	await session.ask("hello");
	await expect.poll(active, { timeout: 4000 }).toBe(false);
	failing = { text: "UPDATE pw_sessions SET active = $3, wake_at", times: 1000 };
	await session.ask("again");
	expect(await active()).toBe(true);
	failing = undefined;
	await expect.poll(active, { timeout: 4000 }).toBe(false);
});
