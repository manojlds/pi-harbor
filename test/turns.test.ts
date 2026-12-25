import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { configure, createRegistry, defineExtension, defineTool } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHarbor, type Outcome, type Harbor } from "../src/index.ts";
import { textOf } from "../src/transcript.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";

/** What an app needs to run its own turns: inputs on its transaction, settings per turn, stopping, and seeing helpers. */

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const outcomes = new Map<string, Outcome>();
let harbor: Harbor;

async function until<T>(what: string, check: () => T | undefined | false | Promise<T | undefined | false>, timeoutMs = 15_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await sleep(25);
	}
}

/** `<tool> <argument>` calls the tool if it is offered; anything else is answered with the model and the tools offered. */
function models() {
	const faux = fauxProvider({ provider: "faux", api: "faux-turns", models: [{ id: "small" }, { id: "large" }] });
	const step: Parameters<typeof faux.setResponses>[0][number] = (request, _options, _state, model) => {
		faux.appendResponses([step]);
		const last = request.messages.at(-1);
		if (last?.role === "toolResult") return fauxAssistantMessage(`tool said: ${textOf(last.content)}`);
		const [tool, ...rest] = textOf(last?.content).trim().split(/\s+/);
		const offered: string[] = [];
		for (const message of request.messages) {
			if (message.role !== "system") continue;
			for (const removed of message.toolsRemoved ?? []) offered.splice(offered.indexOf(removed.name), 1);
			offered.push(...(message.toolsAdded ?? []).map((added) => added.name));
		}
		if (tool !== undefined && offered.includes(tool)) return fauxAssistantMessage(fauxToolCall(tool, { text: rest.join(" ") }), { stopReason: "toolUse" });
		return fauxAssistantMessage(`${model.id}: ${offered.join(",") || "no tools"}`);
	};
	faux.setResponses(Array.from({ length: 50 }, () => step));
	const created = createModels();
	created.setProvider(faux.provider);
	return created;
}

beforeAll(async () => {
	const pool = await testPool();
	await pool.query("CREATE TABLE IF NOT EXISTS test_notes (session_id text, text text CHECK (text <> 'refused'))");
	harbor = createHarbor({ connectionString: DATABASE_URL, name: "turns", pollMs: 100 });
	harbor.defineAgent("turns", (session) => {
		const hang = defineTool({
			name: "hang",
			description: "Wait until stopped",
			parameters: obj({ text: str() }),
			execute: async (_args, _api, ctx) => {
				await new Promise((_, reject) => ctx.abortSignal?.addEventListener("abort", () => reject(new Error("stopped")), { once: true }));
				return { output: [] };
			},
		});
		const note = defineTool({
			name: "note",
			description: "Keep a note",
			parameters: obj({ text: str() }),
			execute: async (args, api, ctx) => {
				await session.commit(api, (_tx, also) => {
					also(async (sql) => void (await sql.query("INSERT INTO test_notes VALUES ($1, $2)", [session.id, args.text])));
				}, ctx);
				return { output: [{ type: "text", text: "noted" }] };
			},
		});
		const helper = defineTool({
			name: "helper",
			description: "Ask a helper",
			parameters: obj({ text: str() }),
			execute: async (args, api, ctx) => {
				const id = await api.commit(async (tx) => {
					const made = await tx.createConversation({ ownership: { kind: "task", taskId: api.taskId } });
					await configure(tx, made.id, { model: { provider: "faux", modelId: "large" }, tools: [] });
					return made.id;
				}, ctx);
				const child = await api.conversation(id, ctx);
				await (await child?.submit({ type: "input", content: args.text, requestId: "help" }, ctx))?.wait(ctx);
				return { output: [{ type: "text", text: "helped" }] };
			},
		});
		const tools = [hang, note, helper];
		const registry = createRegistry();
		registry.install(defineExtension({ name: "turns", tools }));
		return {
			models: models(),
			registry,
			model: { provider: "faux", modelId: "small" },
			onInput: async (tx, { root, data }) => {
				const { model, tools: names } = (data ?? {}) as { model?: string; tools?: string[] };
				if (model === "none") throw new Error("no such model");
				await configure(tx, root.id, { model: { provider: "faux", modelId: model ?? "small" }, tools: tools.filter((tool) => names?.includes(tool.name)) });
			},
			onSettled: ({ sessionId, requestId }, outcome) => void outcomes.set(`${sessionId}/${requestId}`, outcome),
		};
	});
	await harbor.start();
});

afterAll(async () => {
	await harbor.stop();
	await closeTestPool();
});

const settled = (id: string, requestId: string) => until(`the end of ${requestId}`, () => outcomes.get(`${id}/${requestId}`));

describe("turns", { timeout: 20_000 }, () => {
	it("an input sent on the caller's transaction exists with it, or not at all", async () => {
		const pool = await testPool();
		const kept = newSessionId();
		const dropped = newSessionId();
		for (const [id, end] of [[kept, "COMMIT"], [dropped, "ROLLBACK"]] as const) {
			const client = await pool.connect();
			await client.query("BEGIN");
			await client.query("INSERT INTO test_notes VALUES ($1, 'asked')", [id]);
			const session = await harbor.sessions.create("turns", { id, on: client });
			await session.send("hello", { requestId: "r1", on: client });
			// Nothing runs before the caller commits.
			await sleep(200);
			expect(await session.info()).toBeUndefined();
			await client.query(end);
			client.release();
		}
		expect(await settled(kept, "r1")).toMatchObject({ status: "done", text: "small: no tools" });
		expect(await harbor.sessions.get(dropped).info()).toBeUndefined();
		expect((await pool.query("SELECT 1 FROM test_notes WHERE session_id = $1", [dropped])).rowCount).toBe(0);
	});

	it("each input sets the model and tools of its own run", async () => {
		const session = await harbor.sessions.create("turns", { id: newSessionId() });
		await session.send("one", { requestId: "r1", data: { model: "large", tools: ["note"] } });
		expect(await settled(session.id, "r1")).toMatchObject({ text: "large: note" });
		await session.send("two", { requestId: "r2", data: { tools: ["hang", "helper"] } });
		expect(await settled(session.id, "r2")).toMatchObject({ text: "small: hang,helper" });
		// The first again: admitted once, and the settings of the later one stand.
		await session.send("one", { requestId: "r1", data: { model: "large", tools: ["note"] } });
		await session.send("three", { requestId: "r3", data: { model: "none" } });
		expect(await settled(session.id, "r3")).toEqual({ status: "unanswered", reason: "refused", detail: "no such model" });
		const lines = await session.transcript();
		expect(lines.filter((line) => line.kind === "pi.user").map((line) => line.text)).toEqual(["one", "two"]);
	});

	it("abort stops the run and its tool; the next input runs", async () => {
		const session = await harbor.sessions.create("turns", { id: newSessionId() });
		await session.send("hang on", { requestId: "r1", data: { tools: ["hang"] } });
		const watched = await session.watch(() => {});
		await until("the tool to run", () => watched.value.conversations.get(1)?.live?.tools?.some((tool) => tool.status === "running"));
		await session.abort();
		expect(await settled(session.id, "r1")).toMatchObject({ status: "unanswered", reason: "aborted" });
		await session.send("again", { requestId: "r2" });
		expect(await settled(session.id, "r2")).toMatchObject({ status: "done" });
		watched.stop();
		// Nothing to stop: it says so by returning.
		await session.abort();
	});

	it("a tool's commit carries the app's SQL, and shows nothing of it in the transcript", async () => {
		const pool = await testPool();
		const session = await harbor.sessions.create("turns", { id: newSessionId() });
		const notes = async () => (await pool.query<{ text: string }>("SELECT text FROM test_notes WHERE session_id = $1", [session.id])).rows.map((row) => row.text);
		await session.send("note first", { requestId: "r1", data: { tools: ["note"] } });
		expect(await settled(session.id, "r1")).toMatchObject({ text: "tool said: noted" });
		await session.send("note second", { requestId: "r2", data: { tools: ["note"] } });
		await settled(session.id, "r2");
		expect(await notes()).toEqual(["first", "second"]);
		expect((await session.transcript()).map((line) => line.kind)).not.toContain("pw.effect");
	});

	it("a server that is the only one takes what its last process held at once", async () => {
		const agent = `sole-${newSessionId()}`;
		const pool = await testPool();
		await pool.query("INSERT INTO pw_sessions (session_id, agent, owner, epoch, lease_until) VALUES ($1, $1, 'gone', 3, now() + interval '1 hour')", [agent]);
		const answered: string[] = [];
		const sole = createHarbor({ connectionString: DATABASE_URL, name: "sole", pollMs: 50, sole: true });
		sole.defineAgent(agent, { models: models(), registry: createRegistry(), model: { provider: "faux", modelId: "small" }, onSettled: (_context, outcome) => void answered.push(outcome.status) });
		await sole.start();
		await sole.sessions.get(agent).send("hello");
		expect(await sole.sessions.busy(agent)).toEqual([agent]);
		await until("an answer", () => answered.length === 1);
		// Stopping what is not running leaves it idle, not marked busy.
		await sole.sessions.get(agent).abort();
		await until("an idle session", async () => (await sole.sessions.busy(agent)).length === 0);
		expect(answered).toEqual(["done"]);
		await sole.stop();
	});

	it("a watch shows child conversations too, and one started later catches up", async () => {
		const session = await harbor.sessions.create("turns", { id: newSessionId() });
		let told = 0;
		const watched = await session.watch(() => told++);
		expect(watched.value.conversations.size).toBe(0);
		await session.send("helper look this up", { requestId: "r1", data: { tools: ["helper"] } });
		await settled(session.id, "r1");
		const texts = (view: typeof watched.value, id: number) => view.conversations.get(id)?.entries.flatMap((entry) => entry.model ?? []).map((message) => textOf(message.content)) ?? [];
		await until("the answer", () => texts(watched.value, 1).at(-1) === "tool said: helped");
		const child = [...watched.value.conversations.values()].find((each) => each.ownerTaskId !== undefined);
		expect(texts(watched.value, child?.id ?? 0)).toEqual(["look this up", "large: no tools"]);
		expect(told).toBeGreaterThan(1);
		const late = await session.watch(() => {});
		watched.stop();
		const fresh = createHarbor({ connectionString: DATABASE_URL, name: "viewer" });
		const elsewhere = await fresh.sessions.get(session.id).watch(() => {});
		expect([...elsewhere.value.conversations.values()].map((each) => each.entries)).toEqual([...late.value.conversations.values()].map((each) => each.entries));
		late.stop();
		elsewhere.stop();
		await fresh.stop();
	});
});
