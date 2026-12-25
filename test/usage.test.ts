import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry } from "@earendil-works/pi-durable";
import { afterAll, beforeAll, expect, it } from "vitest";
import { defineChatAgents } from "../example/chat-agents.ts";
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
	agents = createHarbor({ connectionString: DATABASE_URL, name: "usage-agents", pollMs: 50, idleMs: 300 });
	defineChatAgents(agents, { prefix: PREFIX, tokensPerSecond: 0 });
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
		expect(agent.models[agent.model as string]).toEqual({ cost: agent.cost, tokens: agent.tokens });
	}
	const { cost, tokens } = used.agents.reduce(addSpend, { cost: 0, tokens: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } });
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
