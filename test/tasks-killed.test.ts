import { type ChildProcess, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { createHarbor, type Harbor } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";

/** Tasks while the servers running them are killed. */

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
const PREFIX = "killed-";
const answers = async (id: string) => (await client.sessions.get(id).transcript()).filter((line) => line.kind === "pi.assistant").map((line) => line.text ?? "");
const answered = (id: string, text: string) => until(`"${text}" in ${id}`, async () => (await answers(id)).find((answer) => answer.includes(text)));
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

describe("tasks and killed servers", { timeout: 60_000 }, () => {
	const running: ChildProcess[] = [];
	const boot = async (name: string, idleMs = 30_000) => {
		const child = spawn(process.execPath, [fileURLToPath(new URL("./task-server.ts", import.meta.url))], { env: { ...process.env, NAME: name, PREFIX, IDLE_MS: String(idleMs) }, stdio: ["ignore", "pipe", "inherit"] });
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

	it.each([["still held", 30_000], ["let go", 200]])("every server is killed while tasks wait and their sessions are %s; approved with none up, a new one finishes", async (_name, idleMs) => {
		await Promise.all([boot("k1", idleMs), boot("k2", idleMs)]);
		const id = await send("delegate worker danger one; question two; danger three");
		const [inner, own, question] = await until("three waits", async () => {
			const waits = (await client.tasks.list({ under: id, status: "working" })).filter((task) => task.agent === undefined);
			const own = waits.find((task) => task.kind === "approval" && task.sessionId === id);
			const inner = waits.find((task) => task.kind === "approval" && task.sessionId !== id);
			const question = waits.find((task) => task.kind === "question");
			return own && inner && question && ([inner, own, question] as const);
		});
		if (idleMs < 1000) await letGo(id);
		await killAll();

		await client.tasks.approve(inner.id);
		await client.tasks.approve(own.id);
		await client.tasks.complete(question.id, "blue");
		await boot("k3");
		expect(await answered(id, "got:")).toBe("got: got: did one + blue + did three");
		expect(await danger(id)).toEqual(["three"]);
		expect(await danger(inner.sessionId as string)).toEqual(["one"]);
		expect(await client.tasks.list({ under: id, status: "working" })).toEqual([]);
	});

	it("servers killed again and again while an agent works through others: every answer arrives once", async () => {
		await boot("c0");
		const ids = await Promise.all(Array.from({ length: 12 }, (_, index) => send(`delegate worker delegate worker n${index}; delegate worker m${index}`)));
		for (let round = 1; round <= 4; round++) {
			await sleep(60 * round);
			await killAll();
			await boot(`c${round}`);
		}
		for (const [index, id] of ids.entries()) {
			expect(await answered(id, "got:")).toBe(`got: got: echo: n${index} + echo: m${index}`);
			expect((await answers(id)).filter((answer) => answer.includes("got:"))).toHaveLength(1);
			expect(await client.tasks.list({ under: id })).toHaveLength(3);
		}
	});
});
