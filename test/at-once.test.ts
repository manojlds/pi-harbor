import { randomUUID } from "node:crypto";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineExtension } from "@earendil-works/pi-durable";
import pg from "pg";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { type AgentDefinition, createHarbor, delegateTool, type Harbor, type HeldSession, type RunLimits } from "../src/index.ts";
import { DATABASE_URL } from "./helpers.ts";

/** How many agents work at once. In a database of its own: servers without these limits would start what waits. */
const name = `at_once_${randomUUID().slice(0, 8)}`;
const url = Object.assign(new URL(DATABASE_URL), { pathname: `/${name}` }).href;
const admin = new pg.Client({ connectionString: DATABASE_URL });
const gates = new Map<string, () => void>();
const log: string[] = [];
let harbors: Harbor[] = [];

const until = async (what: string, check: () => unknown | Promise<unknown>): Promise<void> => {
	for (const deadline = Date.now() + 15_000; !(await check()); ) {
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
};
/** Long enough for several passes of every server. */
const settle = () => new Promise((resolve) => setTimeout(resolve, 400));

/** `work x` is at work until `finish("x")`; `lead a b` has two workers do `work a` and `work b` and waits for them. */
const agent = (session: HeldSession): AgentDefinition => {
	const faux = fauxProvider({ provider: "faux", api: `faux-${session.id}`, models: [{ id: "m" }] });
	const step: Parameters<typeof faux.setResponses>[0][number] = async (request) => {
		faux.appendResponses([step]);
		const last = request.messages.at(-1);
		const text = typeof last?.content === "string" ? last.content : (last?.content ?? []).map((part) => ("text" in part ? part.text : "")).join("");
		if (last?.role === "toolResult") return fauxAssistantMessage("led");
		const [command, ...names] = text.split(" ");
		if (command === "lead") return fauxAssistantMessage(names.map((each) => fauxToolCall("delegate", { agent: "worker", task: `work ${each}` })), { stopReason: "toolUse" });
		if (command === "work") await new Promise<void>((resolve) => gates.set(names[0] as string, resolve));
		return fauxAssistantMessage(`did ${text}`);
	};
	faux.setResponses([step]);
	const models = createModels();
	models.setProvider(faux.provider);
	const registry = createRegistry();
	registry.install(defineExtension({ name: "t", tools: [delegateTool(session, { agents: { worker: "Works" } })] }));
	return { models, registry, model: { provider: "faux", modelId: "m" } };
};
const servers = async (atOnce: RunLimits, count = 1): Promise<Harbor> => {
	const made = Array.from({ length: count }, (_, index) => createHarbor({ connectionString: url, name: `s${index}`, pollMs: 50, idleMs: 200, atOnce, log: (event, fields) => log.push(`${event} ${fields.error}`) }));
	for (const each of made) {
		each.defineAgent("worker", agent);
		each.defineAgent("lead", agent);
		harbors.push(each);
		await each.start();
	}
	return made[0] as Harbor;
};
const start = (harbor: Harbor, content: string, owner?: string) => harbor.tasks.start({ agent: content.split(" ")[0] === "lead" ? "lead" : "worker", content, label: content }, owner === undefined ? {} : { owner });
const working = async (harbor: Harbor) => (await harbor.tasks.list({ status: "working" })).filter((task) => !task.queued).map((task) => task.label).sort();
const finish = async (each: string) => {
	await until(`${each} at work`, () => gates.has(each));
	gates.get(each)?.();
	gates.delete(each);
};
const ended = (harbor: Harbor, ids: string[]) => until("all to end", async () => (await Promise.all(ids.map((id) => harbor.tasks.get(id)))).every((task) => task?.status === "done"));

beforeAll(async () => {
	await admin.connect();
	await admin.query(`CREATE DATABASE ${name}`);
});
afterEach(async () => {
	// A stopped worker still waits in its model.
	for (const open of gates.values()) open();
	await Promise.all(harbors.map((each) => each.stop()));
	harbors = [];
	const clean = new pg.Client({ connectionString: url });
	await clean.connect();
	await clean.query("TRUNCATE ph_work, ph_calls, ph_sessions CASCADE");
	await clean.end();
	gates.clear();
	log.length = 0;
});
afterAll(async () => {
	await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
	await admin.end();
});

it("starts no more of a user's than it may, on two servers, and the next as one ends", { timeout: 30_000 }, async () => {
	const harbor = await servers({ perUser: 2 }, 2);
	const ids = await Promise.all(["work a", "work b", "work c", "work d", "work e"].map((each) => start(harbor, each, "ann")));
	const other = await start(harbor, "work z", "bob");
	const nobody = await Promise.all(["work n1", "work n2", "work n3"].map((each) => start(harbor, each)));
	await until("two of ann's and all others", async () => (await working(harbor)).length === 6);
	await settle();
	const now = await working(harbor);
	expect(now.filter((each) => /^work [a-e]$/.test(each))).toHaveLength(2);
	expect(now).toEqual(expect.arrayContaining(["work n1", "work n2", "work n3", "work z"]));
	// What waits under a limit is no reason to add servers.
	expect((await harbor.sessions.load()).reduce((sum, each) => sum + each.waiting, 0)).toBe(0);
	for (const each of ["z", "n1", "n2", "n3"]) await finish(each);
	let most = 0;
	for (let done = 0; done < 5; done++) {
		await until("one at work", () => gates.size > 0);
		most = Math.max(most, (await working(harbor)).filter((each) => /^work [a-e]$/.test(each)).length);
		await finish([...gates.keys()][0] as string);
	}
	await ended(harbor, [...ids, other, ...nobody]);
	expect(most).toBe(2);
});

it("does not count an agent that waits for its own, so they cannot block each other", { timeout: 30_000 }, async () => {
	const harbor = await servers({ total: 1 });
	const ids = [await start(harbor, "lead a b", "ann"), await start(harbor, "lead c d", "bob")];
	for (let done = 0; done < 4; done++) {
		await until("a worker", () => gates.size > 0);
		await settle();
		expect(gates.size).toBe(1);
		await finish([...gates.keys()][0] as string);
	}
	await ended(harbor, ids);
});

it("lets users take turns for what all may have together", { timeout: 30_000 }, async () => {
	const harbor = await servers({ total: 2 });
	const ids = [];
	for (const each of ["work a1", "work a2", "work a3", "work a4"]) ids.push(await start(harbor, each, "ann"));
	await until("ann's first two", () => gates.size === 2);
	ids.push(await start(harbor, "work b1", "bob"));
	await finish([...gates.keys()][0] as string);
	// Bob came last and has none at work: before ann's third.
	await until("bob's", () => gates.has("b1"));
	expect(gates.size).toBe(2);
	for (let done = 0; done < 4; done++) {
		await until("one at work", () => gates.size > 0);
		await finish([...gates.keys()][0] as string);
	}
	await ended(harbor, ids);
});

it("asks per user, starts nothing of one it cannot ask about, and counts what a chat's agents start for its user", { timeout: 30_000 }, async () => {
	let broken = true;
	const harbor = await servers({ perUser: (user) => {
		if (user === "eve" && broken) throw new Error("no such plan");
		return user === "ann" ? 1 : undefined;
	} });
	const session = await harbor.sessions.create("lead", { user: "ann" });
	await session.send("lead a b");
	const eve = await start(harbor, "work e", "eve");
	const free = await Promise.all([start(harbor, "work x", "bob"), start(harbor, "work y", "bob")]);
	await until("bob's and one of ann's", () => gates.size === 3);
	await settle();
	expect([...gates.keys()].filter((each) => ["a", "b"].includes(each))).toHaveLength(1);
	expect(gates.has("e")).toBe(false);
	expect(log.some((line) => line.includes("no such plan"))).toBe(true);
	broken = false;
	for (const each of ["e", "x", "y", ...(gates.has("a") ? ["a", "b"] : ["b", "a"])]) await finish(each);
	await ended(harbor, [eve, ...free]);
	await until("the lead's answer", async () => (await session.transcript()).some((line) => line.text === "led"));
});

it("frees the place of one that is cancelled, and never starts one cancelled while it waits", { timeout: 30_000 }, async () => {
	const harbor = await servers({ total: 1 });
	const [first, second, third] = [await start(harbor, "work a"), await start(harbor, "work b"), await start(harbor, "work c")] as [string, string, string];
	await until("the first", () => gates.has("a"));
	expect(await harbor.tasks.get(second)).toMatchObject({ status: "working", queued: true });
	await harbor.tasks.cancel(second);
	await harbor.tasks.cancel(first);
	await finish("c");
	await ended(harbor, [third]);
	expect(gates.has("b")).toBe(false);
});

it("refuses limits that make no sense", () => {
	for (const atOnce of [{ total: 0 }, { perUser: 1.5 }]) expect(() => createHarbor({ connectionString: url, name: "x", atOnce })).toThrow("atOnce");
});
