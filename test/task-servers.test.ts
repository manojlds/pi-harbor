import { type ChildProcess, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { createHarbor, type Harbor, type HarborOptions } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Servers for long work next to servers for chats: how much each takes on, and how one stops without cutting work off. */

const RUN = `apart-${Date.now()}-`;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
async function until<T>(what: string, check: () => Promise<T | undefined | false>, timeoutMs = 20_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await sleep(25);
	}
}

/** Runs no agents itself. */
let client: Harbor;
const up = new Set<Harbor>();
const boot = async (name: string, prefix: string, options: Partial<HarborOptions> = {}) => {
	const server = createHarbor({ connectionString: DATABASE_URL, name, pollMs: 50, ...options });
	defineTaskAgents(server, prefix, undefined, { maxRuns: 50, atOnce: 8 });
	await server.start();
	up.add(server);
	return server;
};
const stop = async (server: Harbor, options?: { drainMs?: number }) => {
	up.delete(server);
	await server.stop(options);
};
/** Wait until `calls` tool calls of a session are being worked on. */
const inTool = (id: string, calls = 1) => until("the tool call", async () => Number((await (await testPool()).query("SELECT count(*) FROM ph_tasks WHERE session_id = $1 AND kind = 'pi.tool' AND status = 'running'", [id])).rows[0].count) >= calls);
const begin = async (agent: string, content: string) => {
	const session = await client.sessions.create(agent, { id: newSessionId() });
	return { session, answer: session.ask(content, { timeoutMs: 40_000 }) };
};
const ownerOf = async (id: string) => (await client.sessions.get(id).info())?.owner?.split(":")[0];
const finished = async (id: string) => (await client.pool.query<{ text: string }>("SELECT text FROM test_danger WHERE session_id = $1 ORDER BY text", [id])).rows.map((row) => row.text);

beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	client = createHarbor({ connectionString: DATABASE_URL, name: "apart-client" });
	await client.start();
});
afterEach(async () => void (await Promise.all([...up].map((server) => stop(server)))));
afterAll(async () => {
	await client.stop();
	await closeTestPool();
});

describe("a server with maxSessions", { timeout: 60_000 }, () => {
	it("works on no more than that, the oldest first, and says how many wait", async () => {
		const prefix = `${RUN}cap-`;
		const started: Awaited<ReturnType<typeof begin>>[] = [];
		for (let i = 0; i < 7; i++) started.push(await begin(`${prefix}worker`, "slow 400"));
		await sleep(100);
		expect(await client.sessions.load().then((all) => all.filter((load) => load.agent === `${prefix}worker`))).toMatchObject([{ waiting: 7, running: 0 }]);
		let most = 0;
		// Not the order they were asked in: those requests race to the database.
		const stored = (await client.pool.query<{ session_id: string }>("SELECT session_id FROM ph_calls WHERE session_id = ANY($1) ORDER BY ph_calls.id", [started.map(({ session }) => session.id)])).rows.map((row) => row.session_id);
		expect(stored).toHaveLength(7);
		const taken: number[] = [];
		await boot("cap", prefix, {
			maxSessions: 2,
			log: (event, fields) => {
				if (event === "claimed") taken.push(stored.indexOf(fields.session as string));
			},
		});
		const all = Promise.all(started.map(({ answer }) => answer));
		let over = false;
		void all.finally(() => {
			over = true;
		});
		while (!over) {
			const held = await client.pool.query("SELECT 1 FROM ph_sessions WHERE agent = $1 AND owner IS NOT NULL", [`${prefix}worker`]);
			most = Math.max(most, held.rows.length);
			await sleep(15);
		}
		expect((await all).every((outcome) => outcome.status === "done" && outcome.text === "got: slept 400")).toBe(true);
		expect(most).toBe(2);
		// Two taken at once open side by side, in either order.
		expect(taken).toHaveLength(7);
		expect(taken.filter((session, place) => Math.abs(session - place) > 1), `taken as ${taken}`).toEqual([]);
	});

	it("is not blocked by sessions that wait for the ones without a place", async () => {
		const prefix = `${RUN}one-`;
		await boot("one", prefix, { maxSessions: 1 });
		const { answer } = await begin(`${prefix}lead`, 'script const run = (task) => tools.run_agent({ agent: "PREFIXworker", task });\ntext((await Promise.all([1, 2, 3].map((n) => run("delegate worker w" + n)))).join());');
		const outcome = await answer;
		for (const n of [1, 2, 3]) expect(JSON.stringify(outcome)).toContain(`echo: w${n}`);
	});
});

describe("a server that is stopped", { timeout: 60_000 }, () => {
	/** Stop `a` while it is in a tool call, with `b` there to go on. */
	const handOver = async (name: string, content: string, drainMs: number | undefined, during: (id: string) => Promise<unknown>) => {
		const prefix = `${RUN}${name}-`;
		const a = await boot("a", prefix);
		const { session, answer } = await begin(`${prefix}lead`, content);
		await during(session.id);
		expect(await ownerOf(session.id)).toBe("a");
		await boot("b", prefix);
		const at = Date.now();
		await stop(a, drainMs === undefined ? undefined : { drainMs });
		return { id: session.id, outcome: JSON.stringify(await answer), took: Date.now() - at, owner: await ownerOf(session.id) };
	};
	const started = (id: string) => inTool(id);

	it("cuts a tool call off without drainMs", async () => {
		const { outcome } = await handOver("cut", "slow 1500", undefined, started);
		expect(outcome).not.toContain("slept 1500");
	});

	it("lets it end with drainMs, and another server goes on with the result", async () => {
		const { id, outcome, owner } = await handOver("drain", "slow 1500", 20_000, started);
		expect(outcome).toContain("got: slept 1500");
		expect(await finished(id)).toEqual(["1500"]);
		expect(owner).toBe("b");
	});

	it("lets all calls of a turn end", async () => {
		const { id, outcome } = await handOver("turn", "slow 700; slow 1500 b; slow 900 c", 20_000, (id) => inTool(id, 3));
		expect(outcome).toContain("got: slept 700 + slept 1500 b + slept 900 c");
		expect((await finished(id)).sort()).toEqual(["1500 b", "700", "900 c"]);
	});

	it("hands a script over between two of its calls, and runs none twice", async () => {
		const { id, outcome, owner } = await handOver("script", 'script for (let i = 0; i < 8; i++) await tools.slow({ text: "300 " + i }); text("all")', 20_000, async (id) => until("two calls", async () => (await finished(id)).length >= 2));
		expect(outcome).toContain("all");
		expect(await finished(id)).toEqual([0, 1, 2, 3, 4, 5, 6, 7].map((i) => `300 ${i}`));
		expect(owner).toBe("b");
	});

	it("gives up after drainMs, and still takes an abort meanwhile", async () => {
		const prefix = `${RUN}late-`;
		const a = await boot("a", prefix);
		const [hanging, aborted] = await Promise.all([begin(`${prefix}lead`, "hang"), begin(`${prefix}lead`, "hang")]);
		await Promise.all([inTool(hanging.session.id), inTool(aborted.session.id)]);
		const at = Date.now();
		const stopping = stop(a, { drainMs: 2000 });
		await aborted.session.abort();
		expect(await aborted.answer).toEqual({ status: "unanswered", reason: "aborted" });
		expect(Date.now() - at).toBeLessThan(1900);
		await stopping;
		expect(Date.now() - at).toBeGreaterThan(1900);
		expect(Date.now() - at).toBeLessThan(6000);
		await client.sessions.delete(hanging.session.id);
		hanging.answer.catch(() => {});
	});

	it("keeps its claims while it drains for longer than a lease", async () => {
		const prefix = `${RUN}lease-`;
		const a = await boot("a", prefix, { leaseMs: 600 });
		const { session, answer } = await begin(`${prefix}worker`, "slow 3000");
		await inTool(session.id);
		await boot("b", prefix, { leaseMs: 600 });
		await stop(a, { drainMs: 20_000 });
		expect(JSON.stringify(await answer)).toContain("got: slept 3000");
		expect(await finished(session.id)).toEqual(["3000"]);
	});
});

describe("chat servers and task servers", { timeout: 60_000 }, () => {
	const PREFIX = `${RUN}split-`;
	const running = new Map<string, ChildProcess>();
	const spawnServer = async (name: string, env: Record<string, string>) => {
		const child = spawn(process.execPath, [fileURLToPath(new URL("./task-server.ts", import.meta.url))], { env: { ...process.env, NAME: name, PREFIX, IDLE_MS: "300", MAX_RUNS: "50", ...env }, stdio: ["ignore", "pipe", "inherit"] });
		running.set(name, child);
		await new Promise<void>((resolve, reject) => {
			child.stdout?.once("data", () => resolve());
			child.once("exit", () => reject(new Error(`${name} exited`)));
		});
	};
	const end = (name: string, signal: "SIGTERM" | "SIGKILL") =>
		new Promise<number | null>((resolve) => {
			const child = running.get(name) as ChildProcess;
			running.delete(name);
			child.once("exit", resolve);
			child.kill(signal);
		});
	afterEach(async () => void (await Promise.all([...running.keys()].map((name) => end(name, "SIGKILL")))));

	it("a workflow started from a chat runs on the task servers alone, while the chat goes on and task servers come and go", async () => {
		await Promise.all([spawnServer("chat1", { CHAT: "1" }), spawnServer("task1", { MAX_SESSIONS: "3" }), spawnServer("task2", { MAX_SESSIONS: "3" })]);
		const owners = new Map<string, Set<string>>();
		let watching = true;
		const watch = (async () => {
			while (watching) {
				const rows = await client.pool.query<{ agent: string; owner: string }>("SELECT agent, split_part(owner, ':', 1) AS owner FROM ph_sessions WHERE agent LIKE $1 AND owner IS NOT NULL", [`${PREFIX}%`]);
				for (const { agent, owner } of rows.rows) owners.set(agent, (owners.get(agent) ?? new Set()).add(owner));
				await sleep(20);
			}
		})().catch(() => {});
		const chat = await client.sessions.create(`${PREFIX}chat`, { id: newSessionId() });
		const first = await chat.ask('work script text((await Promise.all([1, 2, 3, 4, 5, 6, 7, 8, 9, 10].map((n) => tools.run_agent({ agent: "PREFIXworker", task: "slow 1200 " + n })))).join());');
		expect(JSON.stringify(first)).toContain("started:");
		// Nothing holds a chat server while the work goes on.
		await until("the chat let go", async () => (await chat.info())?.owner === undefined);
		await until("the workflow under way", async () => (await client.tasks.list({ under: chat.id, kind: "agent", status: "working" })).length > 5);
		await until("the chat let go", async () => (await chat.info())?.owner === undefined);
		// The chat answers meanwhile, and one task server is redeployed and another killed.
		expect(await chat.ask("still there?")).toEqual({ status: "done", text: "echo: still there?" });
		await spawnServer("task3", { MAX_SESSIONS: "3" });
		expect(await end("task1", "SIGTERM")).toBe(0);
		expect(await chat.ask("and now?")).toEqual({ status: "done", text: "echo: and now?" });
		const texts = await until("the work's answer in the chat", async () => {
			const lines = (await chat.transcript()).filter((line) => line.kind === "pi.assistant").map((line) => line.text ?? "");
			return lines.find((text) => text.includes("slept 1200 10")) !== undefined && lines;
		}, 40_000);
		watching = false;
		await watch;
		for (let n = 1; n <= 10; n++) expect(texts.join()).toContain(`slept 1200 ${n}`);
		expect([...(owners.get(`${PREFIX}chat`) ?? [])]).toEqual(["chat1"]);
		for (const agent of ["lead", "worker"]) expect([...(owners.get(`${PREFIX}${agent}`) ?? [])].filter((owner) => !owner.startsWith("task"))).toEqual([]);
		// Redeploying cut nothing off: every call ran once.
		const ran = await client.pool.query<{ text: string }>("SELECT d.text FROM test_danger d JOIN ph_sessions s USING (session_id) WHERE s.agent = $1", [`${PREFIX}worker`]);
		expect(ran.rows).toHaveLength(10);
	});
});
