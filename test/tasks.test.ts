import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHarbor, type Harbor, type TaskInfo } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Work a session hands on and waits for without holding a server: other agents, approvals, outside jobs. */

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
async function until<T>(what: string, check: () => Promise<T | undefined | false>, timeoutMs = 15_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await sleep(25);
	}
}

/** Only asks: it runs no agents, so what the servers do, they do without it. */
let client: Harbor;
const PREFIX = "tasks-";
const answers = async (id: string) => (await client.sessions.get(id).transcript()).filter((line) => line.kind === "pi.assistant").map((line) => line.text ?? "");
const answered = (id: string, text: string) => until(`"${text}" in ${id}`, async () => (await answers(id)).find((answer) => answer.includes(text)));
const working = (under: string, kind: string) => until(`a ${kind} under ${under}`, async () => (await client.tasks.list({ under, kind, status: "working" }))[0]);
const send = async (content: string, agent = "lead") => {
	const session = await client.sessions.create(`${PREFIX}${agent}`, { id: newSessionId() });
	await session.send(content);
	return session.id;
};
/** Nobody holds it, and nobody claims it again while it waits. */
const letGo = async (id: string) => {
	await until(`${id} let go`, async () => (await client.sessions.get(id).info())?.owner === undefined);
	const epoch = async () => (await client.pool.query("SELECT epoch FROM ph_sessions WHERE session_id = $1", [id])).rows[0]?.epoch;
	const before = await epoch();
	await sleep(500);
	expect(await epoch()).toBe(before);
};
const danger = async (id: string) => (await client.pool.query<{ text: string }>("SELECT text FROM test_danger WHERE session_id = $1", [id])).rows.map((row) => row.text);

beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	client = createHarbor({ connectionString: DATABASE_URL, name: "client" });
	await client.start();
});
afterAll(async () => {
	await client.stop();
	await closeTestPool();
});

describe("tasks on two servers", { timeout: 30_000 }, () => {
	const settled: string[] = [];
	let servers: Harbor[] = [];
	beforeAll(async () => {
		servers = ["a", "b"].map((name) => createHarbor({ connectionString: DATABASE_URL, name, pollMs: 50, idleMs: 200 }));
		for (const server of servers) {
			defineTaskAgents(server, PREFIX, (id) => settled.push(id));
			await server.start();
		}
	});
	afterAll(async () => void (await Promise.all(servers.map((server) => server.stop()))));

	it("an agent hands work to two others in one turn and gets both answers, and the run settles once", async () => {
		const id = await send("delegate worker one; delegate worker two");
		expect(await answered(id, "got:")).toBe("got: echo: one + echo: two");
		await until("onSettled", async () => settled.includes(id));
		expect(settled.filter((each) => each === id)).toHaveLength(1);
		const tasks = await client.tasks.list({ under: id });
		expect(tasks.map((task) => [task.status, task.agent])).toEqual([["done", `${PREFIX}worker`], ["done", `${PREFIX}worker`]]);
	});

	it("an approval lets its session go, survives any wait, and the call runs once when approved", async () => {
		const id = await send("danger rm");
		const task = await working(id, "approval");
		expect(task.input).toEqual({ tool: "danger", arguments: { text: "rm" }, reason: "it is dangerous" });
		await letGo(id);
		expect(await client.sessions.busy(`${PREFIX}lead`)).toContain(id);
		expect(await danger(id)).toEqual([]);
		await expect(client.tasks.complete(task.id, { allow: true })).rejects.toThrow(/of kind approval/);
		expect(await client.tasks.approve(task.id, { by: "me" })).toBe(true);
		expect(await client.tasks.deny(task.id)).toBe(false);
		await answered(id, "got: did rm");
		expect(await danger(id)).toEqual(["rm"]);
		await until("onSettled", async () => settled.includes(id));
	});

	it("a refused call never runs, and the model is told why", async () => {
		const id = await send("danger drop");
		await client.tasks.deny((await working(id, "approval")).id, { reason: "too risky" });
		await answered(id, "Not approved: too risky");
		expect(await danger(id)).toEqual([]);
	});

	it("an approval deep in a tree is found from the top, and all of the tree is let go meanwhile", async () => {
		const id = await send("delegate worker delegate worker danger deep");
		const task = await working(id, "approval");
		await letGo(id);
		await letGo(task.sessionId as string);
		await client.tasks.approve(task.id);
		await answered(id, "got: got: got: did deep");
	});

	it("an ask is answered though its session was let go while it waited", async () => {
		const session = await client.sessions.create(`${PREFIX}worker`, { id: newSessionId() });
		const answer = session.ask("question ok?");
		const task = await working(session.id, "question");
		await letGo(session.id);
		await client.tasks.complete(task.id, "yes");
		expect(await answer).toEqual({ status: "done", text: "got: yes" });
	});

	it("a task nobody finishes in time is cancelled, also when its session was let go", async () => {
		const id = await send("question quick");
		await answered(id, "cancelled: timeout");
		expect((await client.tasks.list({ under: id }))[0]?.status).toBe("cancelled");
	});

	it("stopping a session stops all it waits for, however deep", async () => {
		const id = await send("delegate worker delegate worker hang; danger x");
		await working(id, "approval");
		const agents = await until("two agents", async () => {
			const found = await client.tasks.list({ under: id, kind: "agent" });
			return found.length === 2 && found;
		});
		await client.sessions.get(id).abort();
		await until("all cancelled", async () => (await client.tasks.list({ under: id })).every((task) => task.status === "cancelled"));
		for (const task of agents) await until("idle", async () => (await client.sessions.get(task.id).info())?.active === false);
		expect(await danger(id)).toEqual([]);
	});

	it("cancelling one task tells the agent that waits for it", async () => {
		const id = await send("delegate worker hang");
		const task = await working(id, "agent");
		await until("the worker's run", async () => (await client.sessions.get(task.id).info())?.active);
		expect(await client.tasks.cancel(task.id, "changed my mind")).toBe(true);
		await answered(id, "did not finish: changed my mind");
	});

	it("a background task leaves its session free, and its answer arrives as a message", async () => {
		const id = await send("background worker question when?");
		await answered(id, "in the background");
		const task = await working(id, "question");
		await client.sessions.get(id).send("meanwhile");
		await answered(id, "echo: meanwhile");
		await client.tasks.complete(task.id, "noon");
		await answered(id, 'echo: Background task "tasks-worker" finished:');
	});

	const lines = async (id: string) => (await client.sessions.get(id).transcript()).filter((line) => line.kind === "pi.user" || line.kind === "pi.assistant").map((line) => (line.text?.startsWith("Background task") ? "report" : line.kind));
	const bothDone = (id: string) => until("both tasks", async () => (await client.tasks.list({ under: id, kind: "agent" })).filter((task) => task.status === "done").length === 2);

	it("tells a busy agent of all tasks that ended meanwhile at once, in the run it is on", async () => {
		const id = await send("background worker one; background worker two; slow 2000");
		await bothDone(id);
		await until("the reports", async () => (await lines(id)).filter((line) => line === "report").length === 2);
		await answered(id, "echo: Background task");
		// The call, both reports with its result, and one answer to it all.
		expect(await lines(id)).toEqual(["pi.user", "pi.assistant", "report", "report", "pi.assistant"]);
	});

	it("keeps what tasks reported to an agent that was stopped for its next input, and lets it go meanwhile", async () => {
		const id = await send("background worker one; background worker two; hang");
		await bothDone(id);
		await sleep(300);
		await client.sessions.get(id).abort();
		await letGo(id);
		expect(await client.sessions.get(id).ask("hello")).toMatchObject({ status: "done" });
		expect((await lines(id)).filter((line) => line === "report")).toHaveLength(2);
	});

	it("a task is started once per id, waited for from outside, and its nesting has an end", async () => {
		const id = newSessionId();
		await client.tasks.start({ agent: `${PREFIX}worker`, content: "hello" }, { id });
		await client.tasks.start({ agent: `${PREFIX}worker`, content: "other" }, { id });
		expect(await client.tasks.wait(id, { timeoutMs: 10_000 })).toEqual({ status: "done", text: "echo: hello" });
		await expect(client.tasks.complete(id, "x")).rejects.toThrow(/of kind agent/);

		const loop = await send(`${"delegate worker ".repeat(12)}end`);
		await answered(loop, "nested more than 10 deep");
	});

	it("follow-ups run in turn in the session they name; cancelling a queued one leaves the others", async () => {
		const agent = `${PREFIX}worker`;
		const first = await client.tasks.start({ agent, content: "question go?" });
		const question = await working(first, "question");
		const dropped = await client.tasks.start({ agent, content: "never", session: first });
		const last = await client.tasks.start({ agent, content: "recall", session: first });
		await until("both queued", async () => (await client.pool.query("SELECT 1 FROM ph_submissions WHERE session_id = $1", [first])).rowCount === 3);
		await client.tasks.cancel(dropped);
		await until("the cancel", async () => (await client.pool.query("SELECT 1 FROM ph_calls WHERE request_id = $1 AND status = 'done'", [`cancel:${dropped}`])).rowCount === 1);
		await client.tasks.complete(question.id, "yes");
		expect(await client.tasks.wait(first, { timeoutMs: 10_000 })).toEqual({ status: "done", text: "got: yes" });
		expect(await client.tasks.wait(last, { timeoutMs: 10_000 })).toEqual({ status: "done", text: "you said: question go? | recall" });
		await expect(client.tasks.start({ agent: `${PREFIX}lead`, content: "x", session: first })).rejects.toThrow(/No session/);

		const waiting = await client.tasks.start({ agent, content: "hang", session: first });
		await client.sessions.delete(first);
		expect(await client.tasks.get(waiting)).toBeUndefined();
	});

	it("a start on a transaction that rolls back never happened", async () => {
		const sql = await client.pool.connect();
		const id = newSessionId();
		await sql.query("BEGIN");
		await client.tasks.start({ agent: `${PREFIX}worker`, content: "hello" }, { id, on: sql });
		await sql.query("ROLLBACK");
		sql.release();
		expect(await client.tasks.get(id)).toBeUndefined();
		expect(await client.sessions.get(id).info()).toBeUndefined();
	});

	it("deleting a session removes its tasks' sessions; deleting a task's session tells who waits", async () => {
		const id = await send("delegate worker question a");
		const task = await until("the worker", async () => (await working(id, "question")) && (await client.tasks.list({ under: id, kind: "agent" }))[0]);
		await client.sessions.delete(id);
		expect(await client.sessions.get(task.id).info()).toBeUndefined();
		expect(await client.tasks.list({ under: id })).toEqual([]);

		const other = await send("delegate worker question b");
		await working(other, "question");
		await client.sessions.delete(((await client.tasks.list({ under: other, kind: "agent" }))[0] as TaskInfo).id);
		await answered(other, "did not finish: deleted");
	});
});
