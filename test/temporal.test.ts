import { type ChildProcess, spawn } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { TestWorkflowEnvironment } from "@temporalio/testing";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { createChatClient } from "../src/chat-client.ts";
import { createHarbor, type Harbor } from "../src/index.ts";
import { startTemporalDispatcher } from "../src/temporal/dispatcher.ts";
import { closeTestPool, DATABASE_URL, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Agents that run on Temporal workers, against a real Temporal server; whoever starts them runs none of them. */
const PREFIX = `temporal-${Date.now()}-`;
const ID = `${PREFIX}:`;
let temporal: TestWorkflowEnvironment;
let servers: Harbor[] = [];
let dispatchers: { stop(): Promise<void> }[] = [];
let workers: ChildProcess[] = [];
const errors: unknown[] = [];
const harbor = () => servers[0] as Harbor;

const until = async <T>(what: string, check: () => Promise<T | undefined | false>, timeoutMs = 30_000): Promise<T> => {
	for (const deadline = Date.now() + timeoutMs; ; ) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 50));
	}
};
const startWorker = async (name: string, /** A file for the spans it records. */ spans?: string): Promise<ChildProcess> => {
	const child = spawn(process.execPath, [fileURLToPath(new URL("./temporal-worker.ts", import.meta.url))], { env: { ...process.env, NAME: name, PREFIX, TEMPORAL: temporal.address, ...(spans === undefined ? {} : { SPANS: spans }) }, stdio: ["ignore", "pipe", "pipe"] });
	workers.push(child);
	let said = "";
	child.stderr?.on("data", (chunk) => (said += chunk));
	await new Promise<void>((resolve, reject) => {
		child.stdout?.on("data", (chunk) => String(chunk).includes("ready") && resolve());
		child.once("exit", (code) => reject(new Error(`The worker ended with ${code}: ${said}`)));
	});
	return child;
};
const exited = (child: ChildProcess) => (child.exitCode !== null || child.signalCode !== null ? Promise.resolve(child.exitCode) : new Promise<number | null>((resolve) => child.once("exit", resolve)));
const workflows = async (query = "") => {
	const found = [];
	for await (const each of temporal.client.workflow.list({ query: `TaskQueue = '${PREFIX}'${query}` })) found.push(each);
	return found;
};
const ends = (id: string) => harbor().tasks.wait(id, { timeoutMs: 40_000 });
const start = (content: string, agent = "worker") => harbor().tasks.start({ agent: `${PREFIX}${agent}`, content });
/** Until its tool call is under way: Pi Durable stores that it means to run it first, and one killed before that is begun elsewhere. */
const calling = (id: string) =>
	until("its tool call", async () => ((await (await testPool()).query("SELECT 1 FROM ph_tasks WHERE session_id = $1 AND record::json ->> 'kind' = 'pi.tool' AND record::json -> 'state' -> 'checkpoint' ->> 'replay' IS NOT NULL", [id])).rowCount ?? 0) > 0);
const ran = async (text: string) => (await (await testPool()).query("SELECT 1 FROM test_danger WHERE text = $1", [text])).rowCount;

beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	temporal = await TestWorkflowEnvironment.createLocal();
	// Two chat servers, that both see to the same work.
	for (const name of ["t-chat-1", "t-chat-2"]) {
		const server = createHarbor({ connectionString: DATABASE_URL, name, pollMs: 50 });
		await server.start();
		servers.push(server);
		dispatchers.push(startTemporalDispatcher(server, { client: temporal.client, taskQueue: PREFIX, agents: [`${PREFIX}lead`, `${PREFIX}worker`], idPrefix: ID, pollMs: 200, heartbeatMs: 2_000, onerror: (error) => errors.push(error) }));
	}
}, 90_000);
afterEach(async () => {
	// A worker killed before it said that a session is done leaves its workflow to the next one.
	await until("workflows to close", async () => (await workflows(" AND ExecutionStatus = 'Running'")).length === 0);
	for (const child of workers) child.kill("SIGKILL");
	await Promise.all(workers.map(exited));
	workers = [];
});
afterAll(async () => {
	await Promise.all(dispatchers.map((each) => each.stop()));
	await Promise.all(servers.map((each) => each.stop()));
	await temporal?.teardown();
	await closeTestPool();
}, 30_000);

it("keeps work until there is a worker, and holds none while an agent waits for its own or for people", { timeout: 60_000 }, async () => {
	const id = await start("delegate worker question ready?; delegate worker plain", "lead");
	await until("its workflow", async () => (await workflows()).length > 0);
	expect((await harbor().tasks.get(id))?.status).toBe("working");
	await startWorker("w1");
	const question = await until("the question", async () => (await harbor().tasks.list({ under: id, kind: "question", status: "working" }))[0]);
	await until("no workflow running", async () => (await workflows(" AND ExecutionStatus = 'Running'")).length === 0);
	expect((await harbor().tasks.get(id))?.status).toBe("working");
	await harbor().tasks.complete(question.id, "yes");
	expect(await ends(id)).toMatchObject({ status: "done", text: expect.stringMatching(/got: .*yes.*echo: plain/s) });
	// The lead and the asking worker twice, before and after they waited; the other one once.
	await until("all closed", async () => (await workflows(" AND ExecutionStatus = 'Completed'")).length === 5);
	expect(new Set((await workflows()).map((each) => each.workflowId)).size).toBe(3);
	expect(errors).toEqual([]);
});

it("goes on elsewhere when a worker is killed", { timeout: 60_000 }, async () => {
	const first = await startWorker("w1");
	const mark = `15000 killed ${PREFIX}`;
	const id = await start(`slow ${mark}`);
	await calling(id);
	first.kill("SIGKILL");
	await startWorker("w2");
	// Pi Durable does not repeat a tool call that may have had an effect: it tells the model that it was cut off.
	expect((await ends(id)).status).toBe("done");
	expect(await ran(mark)).toBe(0);
});

it("lets a tool call end when a worker is told to stop, and another worker goes on", { timeout: 60_000 }, async () => {
	const first = await startWorker("w1");
	const mark = `2000 drained ${PREFIX}`;
	const id = await start(`slow ${mark}`);
	await calling(id);
	first.kill("SIGTERM");
	const second = startWorker("w2");
	expect(await exited(first)).toBe(0);
	await second;
	expect(await ends(id)).toMatchObject({ status: "done", text: expect.stringContaining("slept 2000 drained") });
	expect(await ran(mark)).toBe(1);
});

it("stops the agent when its workflow is cancelled, and the workflow when the task is", { timeout: 60_000 }, async () => {
	await startWorker("w1");
	const [one, other] = [await start("hang x"), await start("hang y")];
	for (const id of [one, other]) await calling(id);
	await temporal.client.workflow.getHandle(ID + one).cancel();
	expect(await ends(one)).toMatchObject({ status: "cancelled" });
	await harbor().tasks.cancel(other);
	expect(await ends(other)).toMatchObject({ status: "cancelled" });
	await until("both closed", async () => (await workflows(" AND ExecutionStatus = 'Running'")).length === 0);
	expect((await temporal.client.workflow.getHandle(ID + one).describe()).status.name).toBe("CANCELLED");
	// Neither is taken up again.
	await new Promise((resolve) => setTimeout(resolve, 1_000));
	expect(await workflows(" AND ExecutionStatus = 'Running'")).toHaveLength(0);
	expect(await harbor().waiting([`${PREFIX}worker`])).toEqual([]);
});

it("keeps the work while Temporal cannot be reached, and gives it over after", { timeout: 60_000 }, async () => {
	const agent = `${PREFIX}away-worker`;
	const failures: unknown[] = [];
	let away = true;
	const client = { workflow: { start: (...args: Parameters<typeof temporal.client.workflow.start>) => (away ? Promise.reject(new Error("connect ECONNREFUSED")) : temporal.client.workflow.start(...args)) } } as unknown as typeof temporal.client;
	const dispatcher = startTemporalDispatcher(harbor(), { client, taskQueue: PREFIX, agents: [agent], idPrefix: ID, pollMs: 100, onerror: (error) => failures.push(error) });
	try {
		const id = await harbor().tasks.start({ agent, content: "hi" });
		await until("tries", async () => failures.length >= 3);
		// Less and less often.
		await new Promise((resolve) => setTimeout(resolve, 1_000));
		expect(failures.length).toBeLessThan(8);
		away = false;
		const workflow = await until("its workflow", async () => (await workflows()).find((each) => each.workflowId === ID + id));
		// No worker here defines this agent: stop it.
		await dispatcher.stop();
		await temporal.client.workflow.getHandle(workflow.workflowId).terminate();
	} finally {
		await dispatcher.stop();
	}
});

it("runs the example: one definition, a server that leaves its agents to workers, and one the model makes up", { timeout: 60_000 }, async () => {
	// Of its own, as its agents have plain names.
	const name = `example_${Date.now()}`;
	const admin = await testPool();
	await admin.query(`CREATE DATABASE ${name}`);
	const url = Object.assign(new URL(DATABASE_URL), { pathname: `/${name}` }).href;
	const env = { ...process.env, MODEL: undefined, DATABASE_URL: url, TEMPORAL_ADDRESS: temporal.address, TEMPORAL_TASK_QUEUE: name, PORT: "0" };
	const run = (file: string) => {
		const child = spawn(process.execPath, [fileURLToPath(new URL(`../example/${file}`, import.meta.url))], { env, stdio: ["ignore", "pipe", "pipe"] });
		let said = "";
		for (const from of [child.stdout, child.stderr]) from.on("data", (chunk) => (said += chunk));
		return { child, said: () => said };
	};
	const server = run("server.ts");
	const view = createHarbor({ connectionString: url, name: "view" });
	let worker: ReturnType<typeof run> | undefined;
	try {
		const page = await until("the server", async () => /Chat: (\S+)/.exec(server.said())?.[1]);
		const client = createChatClient({ url: `${page}/chats` });
		const { id } = await client.create({ content: "make Poet to write about harbors", agent: "assistant" });
		const session = `chat-${id}`;
		const task = await until("the poet", async () => (await view.tasks.list({ under: session }))[0]);
		expect(task).toMatchObject({ agent: "specialist", label: "Poet", status: "working" });
		// The server defines the specialist too, and leaves it to a worker.
		await new Promise((resolve) => setTimeout(resolve, 1_000));
		expect(await view.sessions.get(task.runsIn as string).transcript()).toEqual([]);
		worker = run("worker.ts");
		await until("its answer in the chat", async () => (await view.sessions.get(session).transcript()).some((line) => line.text?.includes("As asked: write about harbors")));
		for (const { child } of [worker, server]) child.kill("SIGTERM");
		expect(await Promise.all([exited(worker.child), exited(server.child)]), worker.said() + server.said()).toEqual([0, 0]);
	} finally {
		server.child.kill("SIGKILL");
		worker?.child.kill("SIGKILL");
		await view.pool.end();
		await admin.query(`DROP DATABASE ${name} WITH (FORCE)`);
	}
});

it("needs agents on workers", () => {
	const none = createHarbor({ connectionString: DATABASE_URL, name: "none" });
	defineTaskAgents(none, PREFIX);
	expect(() => startTemporalDispatcher(none, { client: temporal.client, taskQueue: "x" })).toThrow('on: "workers"');
});

it("records each attempt as a span in the trace of the work it ran", { timeout: 60_000 }, async () => {
	const file = join(mkdtempSync(join(tmpdir(), "pi-harbor-spans-")), "spans.jsonl");
	type Recorded = { name: string; traceId: string; attributes: Record<string, unknown> };
	const spans = (): Recorded[] => (existsSync(file) ? readFileSync(file, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line) as Recorded) : []);
	await startWorker("w1", file);
	const id = await start("delegate worker traced", "lead");
	expect(await ends(id)).toMatchObject({ status: "done" });
	const [task] = await harbor().tasks.list({ under: id });
	const worker = task?.runsIn as string;
	const of = (name: string) => spans().filter((span) => span.name === name && span.attributes["pi.harbor.session.id"] === worker);
	const [attempt] = await until("the worker's attempt", async () => (of("pi.harbor.temporal.activity").length > 0 ? of("pi.harbor.temporal.activity") : undefined));
	expect(attempt?.attributes).toMatchObject({
		"pi.harbor.temporal.activity": "runHarborSession",
		"pi.harbor.temporal.workflow.id": `${ID}${worker}`,
		"pi.harbor.temporal.attempt": 1,
		"pi.harbor.temporal.task_queue": PREFIX,
		"pi.harbor.outcome": "idle",
	});
	expect(typeof attempt?.attributes["pi.harbor.temporal.run.id"]).toBe("string");
	// The same trace as the run itself, which is that of the lead's tool call that started it.
	const [call] = of("pi.harbor.call");
	expect(attempt?.traceId).toBe(call?.traceId);
	expect(spans().some((span) => span.name === "pi.durable.phase" && span.traceId === call?.traceId && Object.values(span.attributes).includes("delegate"))).toBe(true);
	expect(errors).toEqual([]);
});
