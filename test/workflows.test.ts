import { type ChildProcess, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { createHarbor, type Harbor } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Workflows a model writes as scripts: agents side by side and in turn, their limits, people, and killed servers. */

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

let client: Harbor;
/** Start `code` in a new session of `<prefix>lead`. `run(task)` in it runs a worker. */
const script = async (prefix: string, code: string) => {
	const session = await client.sessions.create(`${prefix}lead`, { id: newSessionId() });
	await session.send(`script const run = (task) => tools.run_agent({ agent: "PREFIXworker", task });\n${code}`);
	return session.id;
};
const answer = (id: string) =>
	until(`the answer of ${id}`, async () => (await client.sessions.get(id).transcript()).filter((line) => line.kind === "pi.assistant").map((line) => line.text ?? "").find((text) => text.includes("got:")));
const runs = (id: string) => client.tasks.list({ under: id, kind: "agent" });
const questions = (id: string, count: number) =>
	until(`${count} questions`, async () => {
		const found = await client.tasks.list({ under: id, kind: "question", status: "working" });
		return found.length === count && found;
	});

beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	client = createHarbor({ connectionString: DATABASE_URL, name: "flow-client" });
	await client.start();
});
afterAll(async () => {
	await client.stop();
	await closeTestPool();
});

describe("workflow scripts", { timeout: 30_000 }, () => {
	const PREFIX = "flow-";
	let servers: Harbor[] = [];
	beforeAll(async () => {
		servers = ["f1", "f2"].map((name) => createHarbor({ connectionString: DATABASE_URL, name, pollMs: 50, idleMs: 200 }));
		for (const server of servers) {
			defineTaskAgents(server, PREFIX);
			await server.start();
		}
	});
	afterAll(async () => void (await Promise.all(servers.map((server) => server.stop()))));

	it("runs agents side by side, then one on what they answered", async () => {
		const id = await script(PREFIX, 'const parts = await Promise.all([1, 2, 3, 4, 5].map((n) => run("part " + n)));\nconst last = await run(parts.join(" & "));\ntext(last);');
		expect(await answer(id)).toContain("echo: echo: part 1 & echo: part 2 & echo: part 3 & echo: part 4 & echo: part 5");
		expect(await runs(id)).toHaveLength(6);
	});

	it("runs only so many at once, lets its session go while they wait, and starts the next as one ends", async () => {
		const id = await script(PREFIX, 'text((await Promise.all([1, 2, 3, 4, 5].map((n) => run("question q" + n)))).join());');
		const first = await questions(id, 3);
		await until("its session let go", async () => (await client.sessions.get(id).info())?.owner === undefined);
		await sleep(400);
		expect((await runs(id)).filter((task) => task.queued)).toHaveLength(2);
		expect(await client.tasks.list({ under: id, kind: "question" })).toHaveLength(3);
		await client.tasks.complete(first[0]?.id as string, "a");
		await until("the fourth", async () => (await client.tasks.list({ under: id, kind: "question" })).length === 4);
		expect((await runs(id)).filter((task) => task.queued)).toHaveLength(1);
		for (let done = 1; done < 5; done++) {
			const [open] = await until("an open question", async () => {
				const found = await client.tasks.list({ under: id, kind: "question", status: "working" });
				return found.length > 0 && found;
			});
			await client.tasks.complete(open?.id as string, "a");
		}
		expect(await answer(id)).toContain("got: a,got: a,got: a,got: a,got: a");
	});

	it("starts its agents at once also while sessions are being deleted all the time", async () => {
		let going = true;
		const deleting = Promise.all(Array.from({ length: 6 }, async () => {
			while (going) await client.sessions.delete((await client.sessions.create(`${PREFIX}worker`)).id);
		}));
		const started = Date.now();
		const id = await script(PREFIX, 'text((await Promise.all([1, 2, 3, 4, 5, 6, 7, 8].map((n) => run("d" + n)))).length + " done");');
		try {
			await until("the runs", async () => (await runs(id)).filter((task) => task.status === "done").length === 8, 8000);
		} finally {
			going = false;
			await deleting;
		}
		console.log(`8 runs in ${Date.now() - started} ms among deletes`);
		expect(await answer(id)).toContain("8 done");
	});

	it("refuses more runs than a script may start, and the script goes on with the others", async () => {
		const id = await script(PREFIX, 'const all = await Promise.allSettled(Array.from({ length: 14 }, (_, n) => run("r" + n)));\ntext(all.filter((r) => r.status === "fulfilled").length + " ran; " + String(all.find((r) => r.status === "rejected").reason));');
		expect(await answer(id)).toMatch(/12 ran; .*All 12 agent runs allowed here are used/);
		expect(await runs(id)).toHaveLength(12);
	});

	it("cancels what a script no longer waits for when it ends", async () => {
		const id = await script(PREFIX, 'text(await Promise.race([run("hang"), run("quick")]));');
		expect(await answer(id)).toContain("echo: quick");
		await until("the loser stopped", async () => (await runs(id)).some((task) => task.status === "cancelled"), 3000);
	});

	it("asks the user, holds a dangerous call for approval, and catches an agent that failed", async () => {
		const id = await script(PREFIX, 'const colour = await tools.ask_user({ question: "colour?" });\nconst did = await tools.danger({ text: colour });\nconst failed = await run("hang").catch((error) => "caught " + error.message);\ntext(did + "; " + failed);');
		const [question] = await questions(id, 1);
		expect(question?.input).toEqual({ text: "colour?" });
		await client.tasks.complete(question?.id as string, "red");
		const approval = await until("the approval", async () => (await client.tasks.list({ under: id, kind: "approval", status: "working" }))[0]);
		await client.tasks.approve(approval.id);
		const hanging = await until("the agent", async () => (await runs(id))[0]);
		await client.tasks.cancel(hanging.id, "enough");
		expect(await answer(id)).toMatch(/did red; caught .*did not finish: enough/);
	});

	it("stopping the session stops its agents, and those still queued never start", async () => {
		const id = await script(PREFIX, 'await Promise.all([1, 2, 3, 4, 5].map(() => run("question wait")));');
		await questions(id, 3);
		await client.sessions.get(id).abort();
		await until("all cancelled", async () => (await client.tasks.list({ under: id })).every((task) => task.status === "cancelled"));
		await sleep(300);
		expect(await runs(id)).toHaveLength(5);
		expect(await client.tasks.list({ under: id, kind: "question" })).toHaveLength(3);
		const made = await client.pool.query("SELECT 1 FROM ph_sessions WHERE session_id = ANY($1)", [(await runs(id)).map((task) => task.id)]);
		expect(made.rowCount).toBe(3);
	});
});

describe("workflow scripts and killed servers", { timeout: 60_000 }, () => {
	const PREFIX = "flowkill-";
	const running: ChildProcess[] = [];
	const boot = async (name: string) => {
		const child = spawn(process.execPath, [fileURLToPath(new URL("./task-server.ts", import.meta.url))], { env: { ...process.env, NAME: name, PREFIX, IDLE_MS: "200" }, stdio: ["ignore", "pipe", "inherit"] });
		running.push(child);
		await new Promise<void>((resolve, reject) => {
			child.stdout?.once("data", () => resolve());
			child.once("exit", () => reject(new Error(`${name} exited`)));
		});
	};
	const killAll = async () => {
		await Promise.all(running.splice(0).map((child) => new Promise((resolve) => {
			child.once("exit", resolve);
			child.kill("SIGKILL");
		})));
	};
	afterEach(killAll);

	it("a script killed while it waits goes on where it was, without running finished agents again", async () => {
		await boot("s1");
		const id = await script(PREFIX, 'const first = await Promise.all([1, 2, 3, 4, 5].map((n) => run("part " + n)));\nconst go = await tools.ask_user({ question: "go on?" });\ntext(await run(first.length + " parts, " + go));');
		const [question] = await questions(id, 1);
		await killAll();
		await client.tasks.complete(question?.id as string, "yes");
		await boot("s2");
		expect(await answer(id)).toContain("echo: 5 parts, yes");
		expect(await runs(id)).toHaveLength(6);
	});

	it("scripts whose server is killed again and again finish, with every agent run once", async () => {
		await boot("t0");
		const ids = await Promise.all(Array.from({ length: 5 }, (_, n) => script(PREFIX, `const parts = await Promise.all([1, 2, 3, 4, 5, 6].map((p) => run("s${n}p" + p)));\ntext(await run(parts.length + " of ${n}"));`)));
		for (let round = 1; round <= 4; round++) {
			await sleep(150 * round);
			await killAll();
			await boot(`t${round}`);
		}
		for (const [n, id] of ids.entries()) {
			expect(await answer(id)).toContain(`echo: 6 of ${n}`);
			const all = await runs(id);
			expect(all).toHaveLength(7);
			expect(all.every((task) => task.status === "done")).toBe(true);
		}
	});
});
