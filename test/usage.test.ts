import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { AssistantMessageEventStream } from "@earendil-works/pi-ai";
import { calculateCost, createModels } from "@earendil-works/pi-ai/models";
import { createAssistantMessageEventStream } from "@earendil-works/pi-ai/utils/event-stream";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry } from "@earendil-works/pi-durable";
import { afterAll, beforeAll, expect, it } from "vitest";
import { defineAgents } from "../example/agents.ts";
import { createChatEndpoint } from "../src/chat.ts";
import { type ChatState, createChatClient } from "../src/chat-client.ts";
import { applyPatch, patchOf } from "../src/chat-state.ts";
import { createHarbor, type Harbor, type SessionUsage } from "../src/index.ts";
import { addSpend } from "../src/usage.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";

/** What a session and the agents under it spent, asked of a server that runs none of them. */
const PREFIX = `usage-${Date.now()}-`;
let agents: Harbor;
let web: Harbor;
async function until<T>(what: string, check: () => Promise<T | undefined | false> | T | undefined | false): Promise<T> {
	for (const deadline = Date.now() + 15_000; ; ) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
}
beforeAll(async () => {
	agents = createHarbor({
		connectionString: DATABASE_URL,
		name: "usage-agents",
		pollMs: 50,
		idleMs: 300,
		reportedCost: {
			headers: (headers) => (headers["x-billed"] === undefined ? undefined : Number(headers["x-billed"])),
			event: (event) => (event as { usage?: { cost?: number } }).usage?.cost,
		},
	});
	defineAgents(agents, { prefix: PREFIX, tokensPerSecond: 0 });
	agents.defineAgent(`${PREFIX}compacting`, () => {
		const faux = fauxProvider({ provider: "faux", api: `faux-${PREFIX}`, models: [{ id: "m" }] });
		faux.setResponses(Array.from({ length: 20 }, (_, index) => fauxAssistantMessage(`answer ${index}`)));
		const models = createModels();
		models.setProvider(faux.provider);
		return {
			models,
			registry: createRegistry(),
			model: { provider: "faux", modelId: "m" },
			settings: { compaction: { enabled: false, keepRecentTokens: 1 } },
			actions: { compact: async ({ harness, root }) => (await harness.waitForTask(await root.compact(undefined, BACKGROUND_CONTEXT), BACKGROUND_CONTEXT)).state.status },
		};
	});
	// A gateway that says what it billed: in a header for the first request, in the stream's last event from then on.
	for (const [name, cost] of [["billed", { input: 3, output: 15, cacheRead: 0, cacheWrite: 0 }], ["unpriced", undefined]] as const) {
		agents.defineAgent(`${PREFIX}${name}`, () => {
			const faux = fauxProvider({ provider: "gateway", api: `faux-${PREFIX}${name}`, models: [{ id: "m", ...(cost === undefined ? {} : { cost }) }] });
			faux.setResponses(Array.from({ length: 20 }, (_, index) => fauxAssistantMessage(`answer ${index}`)));
			const models = createModels();
			models.setProvider(faux.provider);
			let requests = 0;
			type Heard = { onResponse?: (response: { status: number; headers: Record<string, string> }, model: unknown) => unknown; onProviderStreamEvent?: (event: unknown, model: unknown) => unknown };
			const saying = (method: "stream" | "streamSimple") => (model: unknown, context: unknown, options: Heard | undefined) => {
				const request = requests++;
				if (request === 0) void options?.onResponse?.({ status: 200, headers: { "x-billed": "0.25" } }, model);
				else if (request < 3) for (const billed of [9, 0.5]) void options?.onProviderStreamEvent?.({ usage: { cost: billed } }, model);
				// The scripted provider counts tokens and charges nothing: charge its list price.
				const out = createAssistantMessageEventStream();
				void (async () => {
					for await (const event of (models[method] as (...args: unknown[]) => AssistantMessageEventStream)(model, context, options)) {
						if (event.type === "done") event.message.usage.cost = calculateCost(model as Parameters<typeof calculateCost>[0], event.message.usage);
						out.push(event);
					}
				})();
				return out;
			};
			const said: Record<string, unknown> = { stream: saying("stream"), streamSimple: saying("streamSimple") };
			const told = new Proxy(models, {
				get: (target, key) => {
					if (typeof key === "string" && Object.hasOwn(said, key)) return said[key];
					const value = Reflect.get(target, key, target) as unknown;
					return typeof value === "function" ? value.bind(target) : value;
				},
			});
			return { models: told, registry: createRegistry(), model: { provider: "gateway", modelId: "m" } };
		});
	}
	web = createHarbor({ connectionString: DATABASE_URL, name: "usage-web" });
	await Promise.all([agents.start(), web.start()]);
});
afterAll(async () => {
	await Promise.all([agents.stop(), web.stop()]);
	await closeTestPool();
});

const ended = (used: SessionUsage | undefined, agents: number) => used !== undefined && used.agents.length === agents && used.agents.slice(1).every((agent) => agent.status === "done") && used;

it("adds up a session with its agents and theirs, and says how full each context is", { timeout: 30_000 }, async () => {
	const id = newSessionId();
	const session = await web.sessions.create(`${PREFIX}assistant`, { id });
	expect(await session.usage()).toMatchObject({ cost: 0, tokens: { total: 0 }, agents: [{ sessionId: id, agent: `${PREFIX}assistant` }] });
	await session.send("research tides, tariffs");
	await until("the reports", async () => (await session.transcript()).filter((line) => line.text?.includes("Report:")).length >= 2 && (await web.sessions.busy(`${PREFIX}assistant`)).every((each) => each !== id));
	const used = await until("all five agents", async () => ended(await session.usage(), 5));

	const [own, ...under] = used.agents;
	expect(own).toMatchObject({ sessionId: id, model: "scripted/large", context: { window: 8_000 } });
	expect(own).not.toHaveProperty("parent");
	const researchers = under.filter((agent) => agent.agent === `${PREFIX}researcher`);
	const checkers = under.filter((agent) => agent.agent === `${PREFIX}checker`);
	expect(researchers.map((agent) => agent.parent)).toEqual([id, id]);
	expect(checkers.map((agent) => agent.parent).sort()).toEqual(researchers.map((agent) => agent.sessionId).sort());
	for (const agent of used.agents) {
		// What Pi Durable says of the session alone, and the size of its latest answer's request with the answer.
		const stored = await (await testPool()).query<{ usage: { totalTokens: number; cost: { total: number } } }>(
			"SELECT record::json -> 'model' -> 0 -> 'usage' AS usage FROM ph_entries WHERE session_id = $1 AND record::json ->> 'kind' = 'pi.assistant' ORDER BY id", [agent.sessionId]);
		expect(agent.cost).toBeGreaterThan(0);
		expect(agent.cost).toBeCloseTo(stored.rows.reduce((sum, row) => sum + row.usage.cost.total, 0), 10);
		expect(agent.tokens.total).toBe(stored.rows.reduce((sum, row) => sum + row.usage.totalTokens, 0));
		expect(agent.context?.tokens).toBe(stored.rows.at(-1)?.usage.totalTokens);
		// Nobody said what it billed: the cost is the estimate, and what was billed is not known.
		expect(agent.models[agent.model as string]).toEqual({ cost: agent.cost, estimated: agent.estimated, reported: null, tokens: agent.tokens });
		expect(agent.estimated).toBeCloseTo(agent.cost, 10);
	}
	expect(used.reported).toBeNull();
	const { cost, tokens } = used.agents.reduce(addSpend, { cost: 0, estimated: 0, reported: null, tokens: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } });
	expect({ cost: used.cost, tokens: used.tokens }).toEqual({ cost, tokens });
	// Another session is not in it, and one that is not there has none.
	expect(await web.sessions.get(newSessionId()).usage()).toBeUndefined();
	expect((await web.sessions.get(researchers[0]?.sessionId as string).usage())?.agents.map((agent) => agent.agent)).toEqual([`${PREFIX}researcher`, `${PREFIX}checker`]);
});

it("does not know how full a context is from a compaction until the next answer, and still counts what was spent", { timeout: 30_000 }, async () => {
	const session = await web.sessions.create(`${PREFIX}compacting`, { id: newSessionId() });
	for (const text of ["one", "two", "three"]) await session.ask(text.repeat(50));
	const before = (await session.usage()) as SessionUsage;
	expect(before.agents[0]?.context?.tokens).toBeGreaterThan(0);
	expect(await session.call("compact")).toBe("terminal");
	const after = (await session.usage()) as SessionUsage;
	expect(after.agents[0]).not.toHaveProperty("context");
	expect(after.tokens.total).toBeGreaterThan(before.tokens.total);
	await session.ask("four");
	expect((await session.usage())?.agents[0]?.context?.tokens).toBeGreaterThan(0);
});

it("reaches a chat's page as it changes, only if the endpoint shows it", { timeout: 30_000 }, async () => {
	const endpoint = (usage: boolean) => createChatEndpoint(web, { user: () => ({ id: "u" }), agents: { assistant: `${PREFIX}assistant` }, refreshMs: 50, usage });
	const [shown, hidden] = [endpoint(true), endpoint(false)];
	const client = (to: typeof shown) => createChatClient({ url: "http://localhost/chats", fetch: (url, init) => to.fetch(new Request(url, init)) });
	const { id } = await client(shown).create({ content: "research tides" });
	const states: ChatState[] = [];
	const stop = client(shown).follow(id, (state) => states.push(state));
	try {
		const { usage } = await until("the page to have all", () => {
			const now = states.at(-1);
			return now?.usage?.agents.length === 3 && now.usage.agents.slice(1).every((agent) => agent.status === "done") && !now.busy && now.messages.some((message) => message.role === "task") && now;
		});
		expect(usage?.agents[0]).toMatchObject({ id, model: "scripted/large" });
		expect(usage?.agents[1]?.parent).toBe(id);
		expect(states.at(-1)?.tasks.map((task) => task.id)).toEqual(expect.arrayContaining(usage?.agents.slice(1).map((agent) => agent.id) as string[]));
		await until("the same as when asked", async () => JSON.stringify((await client(shown).get(id)).usage) === JSON.stringify(states.at(-1)?.usage));
		const whole = await client(hidden).get(id);
		expect(whole).not.toHaveProperty("usage");
		const last = states.at(-1) as ChatState;
		expect(applyPatch(last, JSON.parse(JSON.stringify(patchOf(last, whole))))).toEqual(whole);
	} finally {
		stop();
		shown.close();
		hidden.close();
	}
});

it("keeps what a provider said it billed apart from the list price, and counts it where it was said", { timeout: 30_000 }, async () => {
	const session = await web.sessions.create(`${PREFIX}billed`, { id: newSessionId() });
	await session.ask("one");
	const first = (await session.usage()) as SessionUsage;
	// Said in a header: that is the cost, whatever the list price comes to.
	expect(first.reported).toBe(0.25);
	expect(first.cost).toBeCloseTo(0.25, 10);
	expect(first.estimated).toBeGreaterThan(0);
	expect(first.estimated).not.toBeCloseTo(0.25, 6);

	await session.ask("two");
	await session.ask("three");
	// Said twice in a stream: the last one is the request's.
	const said = (await session.usage()) as SessionUsage;
	expect(said.reported).toBeCloseTo(1.25, 10);
	expect(said.cost).toBeCloseTo(1.25, 10);

	// Not said of the fourth: it counts at its list price, and what was said stays what it was.
	await session.ask("four");
	const mixed = (await session.usage()) as SessionUsage;
	expect(mixed.reported).toBeCloseTo(1.25, 10);
	expect(mixed.estimated).toBeGreaterThan(said.estimated);
	expect(mixed.cost).toBeCloseTo(1.25 + (mixed.estimated - said.estimated), 10);
	expect(mixed.agents[0]?.models["gateway/m"]).toMatchObject({ reported: mixed.reported, estimated: mixed.estimated, cost: mixed.cost });
	// It is what limits count.
	expect(await web.spent({ days: 1 })).toBeGreaterThanOrEqual(1.25);

	// A model without a price is not free once its provider says what it billed.
	const unpriced = await web.sessions.create(`${PREFIX}unpriced`, { id: newSessionId() });
	await unpriced.ask("one");
	expect(await unpriced.usage()).toMatchObject({ cost: 0.25, estimated: 0, reported: 0.25 });

	// Deleting a session deletes what was said of it.
	await web.sessions.delete(session.id);
	expect((await (await testPool()).query("SELECT 1 FROM ph_reported WHERE session_id = $1", [session.id])).rowCount).toBe(0);
});
