import type { Api, Model, Models } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry } from "@earendil-works/pi-durable";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createChatEndpoint } from "../src/chat.ts";
import { type ChatState, createChatClient } from "../src/chat-client.ts";
import { type AgentDefinition, createHarbor, type Harbor, type HeldSession, type Outcome, type Spending } from "../src/index.ts";
import { limitModels } from "../src/spending.ts";
import { closeTestPool, DATABASE_URL, testPool } from "./helpers.ts";

/** What agents may spend: per session, per user, and all together. */
const P = `spending-${Date.now()}-`;
const outcomes: { session: string; outcome: Outcome }[] = [];
let asked = 0;
const limits = new Map<string, number>();
const harbors: Harbor[] = [];

/** Each answer costs a cent. */
const agent = (session: HeldSession, more: Partial<AgentDefinition> = {}): AgentDefinition => {
	const faux = fauxProvider({ provider: "faux", api: `faux-${session.id}`, models: [{ id: "m" }] });
	faux.setResponses(Array.from({ length: 50 }, () => () => (asked++, fauxAssistantMessage("An answer of some words"))));
	const models = createModels();
	models.setProvider(faux.provider);
	// The faux provider charges nothing.
	const stream = models.streamSimple.bind(models);
	models.streamSimple = (...args) => {
		const answer = stream(...args);
		const events = answer[Symbol.asyncIterator].bind(answer);
		return Object.assign(answer, {
			async *[Symbol.asyncIterator]() {
				for await (const event of { [Symbol.asyncIterator]: events }) {
					if (event.type === "done") event.message.usage.cost.total = event.message.usage.cost.output = 0.01;
					yield event;
				}
			},
		});
	};
	return { models, registry: createRegistry(), model: { provider: "faux", modelId: "m" }, onSettled: (_context, outcome) => void outcomes.push({ session: session.id, outcome }), ...more };
};
const make = async (spending?: Spending): Promise<Harbor> => {
	const harbor = createHarbor({ connectionString: DATABASE_URL, name: "spending", pollMs: 50, idleMs: 200, ...(spending === undefined ? {} : { spending }) });
	harbors.push(harbor);
	return harbor;
};
const ended = async (session: string, count: number): Promise<Outcome> => {
	for (const deadline = Date.now() + 15_000; ; ) {
		const mine = outcomes.filter((each) => each.session === session);
		if (mine.length >= count) return (mine[count - 1] as { outcome: Outcome }).outcome;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for outcome ${count} of ${session}`);
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
};
const REFUSED = { status: "unanswered", reason: "spending_limit" };

let harbor: Harbor;
let maxCost = 0.000001;
beforeAll(async () => {
	harbor = await make({ perUser: (user) => (limits.has(user) ? { usd: limits.get(user) as number, days: 1 } : undefined) });
	harbor.defineAgent(`${P}small`, (session) => agent(session, { maxCost }));
	harbor.defineAgent(`${P}free`, (session) => agent(session));
	harbor.defineAgent(`${P}zero`, (session) => agent(session, { maxCost: 500 }));
	await harbor.start();
});
afterAll(async () => {
	await Promise.all(harbors.map((each) => each.stop()));
	await closeTestPool();
});

it("lets a session spend what it may, then asks no model until the limit is raised", { timeout: 30_000 }, async () => {
	const session = await harbor.sessions.create(`${P}small`);
	await session.send("one");
	expect(await ended(session.id, 1)).toMatchObject({ status: "done" });
	const before = asked;
	await session.send("two");
	expect(await ended(session.id, 2)).toMatchObject({ ...REFUSED, detail: expect.stringContaining(`${P}small`) });
	expect(asked).toBe(before);
	const used = await session.usage();
	expect(used?.agents[0]?.maxCost).toBe(maxCost);
	expect(used?.cost).toBeGreaterThan(maxCost);
	const recorded = await (await testPool()).query("SELECT sum(cost) AS cost FROM ph_spend WHERE session_id = $1", [session.id]);
	expect(recorded.rows[0].cost).toBeCloseTo(used?.cost as number, 10);

	maxCost = 100;
	try {
		// Applied when a server takes the session up again.
		await expect.poll(async () => (await session.info())?.owner, { timeout: 10_000 }).toBeUndefined();
		await session.send("three");
		expect(await ended(session.id, 3)).toMatchObject({ status: "done" });
	} finally {
		maxCost = 0.000001;
	}
});

it("counts what the agents under a session spend towards its limit, and refuses them too", { timeout: 30_000 }, async () => {
	const pool = await testPool();
	const parent = await harbor.sessions.create(`${P}zero`, { user: `${P}parent` });
	await parent.send("begin");
	await ended(parent.id, 1);
	const child = `${parent.id}-child`;
	// As a tool of the parent starts one.
	await pool.query("INSERT INTO ph_work (id, session_id, kind, agent, label, input, runs_in, depth) VALUES ($1, $2, 'agent', $3, 'child', '{\"content\":\"x\"}', $1, 1)", [child, parent.id, `${P}free`]);
	const under = await harbor.sessions.create(`${P}free`, { id: child });
	await under.send("one");
	expect(await ended(child, 1)).toMatchObject({ status: "done" });
	const spent = (await harbor.spent({ days: 1, user: `${P}parent` })) as number;
	expect(spent).toBeCloseTo((await parent.usage())?.cost as number, 10);
	expect(spent).toBeGreaterThan((await parent.usage())?.agents[0]?.cost as number);

	await pool.query("UPDATE ph_sessions SET max_cost = $2 WHERE session_id = $1", [parent.id, spent]);
	const before = asked;
	await under.send("two");
	expect(await ended(child, 2)).toMatchObject(REFUSED);
	expect(asked).toBe(before);
});

it("limits a user over all their chats, says so in the chat, and gives nothing back for deleting one", { timeout: 30_000 }, async () => {
	const user = `${P}ada`;
	limits.set(user, 0.000001);
	const endpoint = createChatEndpoint(harbor, { user: () => ({ id: user }), agents: { free: `${P}free` }, usage: true });
	const client = createChatClient({ url: "http://chat.example/chats", fetch: (url, init) => endpoint.fetch(new Request(url, init)) });
	const until = (id: string, check: (state: ChatState) => boolean) =>
		new Promise<ChatState>((resolve) => {
			const stop = client.follow(id, (state) => check(state) && (stop(), resolve(state)));
		});
	const first = await client.create({ content: "one" });
	await until(first.id, (state) => !state.busy && state.messages.length === 2);
	await client.remove(first.id);
	expect(await harbor.spent({ days: 1, user })).toBeGreaterThan(0);

	const second = await client.create({ content: "two" });
	const refused = await until(second.id, (state) => !state.busy && state.failure !== undefined);
	expect(refused.failure).toBe("spending_limit");
	expect(refused.messages.at(-1)).toMatchObject({ role: "assistant", text: "", incomplete: "spending_limit" });

	// Another user is not concerned; and raised, it holds for the next message.
	const other = await harbor.sessions.create(`${P}free`, { user: `${P}bob` });
	await other.send("one");
	expect(await ended(other.id, 1)).toMatchObject({ status: "done" });
	limits.set(user, 1_000);
	await client.send(second.id, "three");
	expect((await until(second.id, (state) => !state.busy && state.failure === undefined && state.messages.at(-1)?.text !== "")).messages.at(-1)?.text).toContain("An answer");
});

it("limits all together, and is not retried whatever the amount", { timeout: 30_000 }, async () => {
	await (await testPool()).query("INSERT INTO ph_spend (session_id, day, user_id, cost) VALUES ($1, (now() AT TIME ZONE 'utc')::date, NULL, 500)", [`${P}much`]);
	try {
		const strict = await make({ total: { usd: 500, days: 30 } });
		strict.defineAgent(`${P}total`, (session) => agent(session));
		await strict.start();
		const session = await strict.sessions.create(`${P}total`);
		const before = Date.now();
		await session.send("one");
		expect(await ended(session.id, 1)).toMatchObject({ ...REFUSED, detail: expect.stringContaining("$500 in 30 day(s) for everyone") });
		expect(Date.now() - before).toBeLessThan(1_500);
		expect((await session.usage())?.cost).toBe(0);
	} finally {
		await (await testPool()).query("DELETE FROM ph_spend WHERE session_id = $1", [`${P}much`]);
	}
});

it("asks again when it cannot tell, so a dropped connection does not end a run; and gives up when stopped", { timeout: 30_000 }, async () => {
	const { models } = agent({ id: "alone" } as HeldSession) as { models: Models };
	const model = models.getModel("faux", "m") as Model<Api>;
	let failures = 3;
	const flaky = limitModels(models, async () => {
		if (failures-- > 0) throw new Error("Connection terminated unexpectedly");
		return undefined;
	});
	expect((await flaky.streamSimple(model, { messages: [] }).result()).stopReason).toBe("stop");

	const stop = new AbortController();
	const gone = limitModels(models, async () => Promise.reject(new Error("no connection")));
	const answer = gone.streamSimple(model, { messages: [] }, { signal: stop.signal }).result();
	setTimeout(() => stop.abort(), 200);
	const before = Date.now();
	expect(await answer).toMatchObject({ stopReason: "error", errorMessage: "no connection" });
	expect(Date.now() - before).toBeLessThan(2_000);
});

it("counts days", async () => {
	const pool = await testPool();
	const user = `${P}days`;
	for (const ago of [0, 1, 6, 7]) await pool.query("INSERT INTO ph_spend (session_id, day, user_id, cost) VALUES ($1, (now() AT TIME ZONE 'utc')::date - $2::integer, $3, 1)", [`${P}d${ago}`, ago, user]);
	expect(await Promise.all([1, 2, 7, 8].map((days) => harbor.spent({ days, user })))).toEqual([1, 2, 3, 4]);
	await pool.query("DELETE FROM ph_spend WHERE user_id = $1", [user]);
});

it("refuses limits that make no sense", async () => {
	expect(() => createHarbor({ connectionString: DATABASE_URL, name: "x", spending: { perUser: { usd: -1, days: 1 } } })).toThrow("usd");
	expect(() => createHarbor({ connectionString: DATABASE_URL, name: "x", spending: { total: { usd: 1, days: 0.5 } } })).toThrow("days");
});
