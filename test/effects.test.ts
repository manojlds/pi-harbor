import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineExtension, defineTool, Harness } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { textOf } from "../example/agent.ts";
import { createWorld, EFFECT_KIND, PgJournalStorage, StorageFenced, type World } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";

/** An app table and a session changed in one transaction. */

const context = BACKGROUND_CONTEXT;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
let world: World;

const card = async (id: string) =>
	(await (await testPool()).query<{ status: string; moves: number }>("SELECT status, moves FROM test_cards WHERE id = $1", [id])).rows[0];
const newCard = async () => {
	const id = newSessionId();
	await (await testPool()).query("INSERT INTO test_cards (id) VALUES ($1)", [id]);
	return id;
};

/** `move <card> <status>` becomes a call of the `move` tool. */
function models() {
	const faux = fauxProvider({ provider: "faux", api: "faux-mover", models: [{ id: "scripted" }] });
	const step: Parameters<typeof faux.setResponses>[0][number] = (transcript) => {
		faux.appendResponses([step]);
		const last = transcript.messages.at(-1);
		if (last?.role === "toolResult") return fauxAssistantMessage(`tool said: ${textOf(last.content)}`);
		const [, id, status] = textOf(last?.content).trim().split(/\s+/);
		return fauxAssistantMessage(fauxToolCall("move", { card: id ?? "", status: status ?? "" }), { stopReason: "toolUse" });
	};
	faux.setResponses([step]);
	const created = createModels();
	created.setProvider(faux.provider);
	return created;
}

beforeAll(async () => {
	const pool = await testPool();
	await pool.query(`CREATE TABLE IF NOT EXISTS test_cards (
		id text PRIMARY KEY, status text NOT NULL DEFAULT 'todo' CHECK (status IN ('todo', 'doing', 'done')), moves int NOT NULL DEFAULT 0)`);
	world = createWorld({ connectionString: DATABASE_URL, name: "effects", pollMs: 100 });
	world.defineAgent("mover", (session) => {
		const move = defineTool({
			name: "move",
			description: "Move a card",
			parameters: obj({ card: str(), status: str() }),
			replay: "safe",
			execute: async (args, api) => {
				const result = await session.transact(api, {
					key: `move:${api.callId}`,
					run: async (sql) => {
						const moved = await sql.query("UPDATE test_cards SET status = $2, moves = moves + 1 WHERE id = $1 RETURNING moves", [
							args.card,
							args.status,
						]);
						return moved.rows[0]?.moves as number;
					},
				});
				return { output: [{ type: "text", text: result.applied ? `moved (${result.value})` : "already moved" }] };
			},
		});
		const registry = createRegistry();
		registry.install(defineExtension({ name: "board", tools: [move] }));
		return {
			models: models(),
			registry,
			model: { provider: "faux", modelId: "scripted" },
			actions: {
				/** The same effect twice, as a rerun would: the second finds it landed. */
				twice: async ({ root }, input) => {
					const { card: id, key } = input as { card: string; key: string };
					const run = (sql: { query: (text: string, values: unknown[]) => Promise<unknown> }) =>
						sql.query("UPDATE test_cards SET status = 'doing', moves = moves + 1 WHERE id = $1", [id]);
					const first = await session.transact(root, { key, run });
					const second = await session.transact(root, { key, run });
					return [first.applied, second.applied];
				},
			},
		};
	});
	await world.start();
});

afterAll(async () => {
	await world.stop();
	await closeTestPool();
});

async function answers(sessionId: string, count: number) {
	const deadline = Date.now() + 15_000;
	for (;;) {
		const transcript = await world.sessions.get(sessionId).transcript();
		const said = transcript.filter((line) => line.kind === "pi.assistant" && line.text?.startsWith("tool said"));
		if (said.length >= count) return { transcript, said: said.map((line) => line.text ?? "") };
		if (Date.now() > deadline) throw new Error(`Timed out waiting for answer ${count}`);
		await sleep(50);
	}
}

describe("effects", () => {
	it("a tool moves a card and records it in its session, together", async () => {
		const id = await newCard();
		const session = await world.sessions.create("mover");
		await session.send(`move ${id} doing`, { requestId: "r1" });
		const { transcript, said } = await answers(session.id, 1);
		expect(said[0]).toBe("tool said: moved (1)");
		expect(await card(id)).toEqual({ status: "doing", moves: 1 });
		const effects = transcript.filter((line) => line.kind === EFFECT_KIND);
		expect(effects).toHaveLength(1);
		expect((effects[0]?.data as { key: string }).key).toMatch(/^move:/);
	});

	it("an effect that landed is not run again", async () => {
		const id = await newCard();
		const session = await world.sessions.create("mover");
		expect(await session.call("twice", { card: id, key: "k1" })).toEqual([true, false]);
		expect(await card(id)).toEqual({ status: "doing", moves: 1 });
		const effects = (await session.transcript()).filter((line) => line.kind === EFFECT_KIND);
		expect(effects).toHaveLength(1);
	});

	it("a failing app write changes nothing, and the session goes on", async () => {
		const id = await newCard();
		const session = await world.sessions.create("mover");
		await session.send(`move ${id} nowhere`, { requestId: "r1" }); // refused by the table's check
		const first = await answers(session.id, 1);
		expect(first.said[0]).toContain("test_cards_status_check");
		expect(await card(id)).toEqual({ status: "todo", moves: 0 });
		expect(first.transcript.filter((line) => line.kind === EFFECT_KIND)).toHaveLength(0);

		await session.send(`move ${id} done`, { requestId: "r2" });
		expect((await answers(session.id, 2)).said[1]).toBe("tool said: moved (1)");
		expect(await card(id)).toEqual({ status: "done", moves: 1 });
	});

	it("a server that lost the session cannot change the app's tables through it", async () => {
		const pool = await testPool();
		const id = await newCard();
		const sessionId = newSessionId();
		const claim = async (owner: string) =>
			Number(
				(
					await pool.query<{ epoch: string }>(
						`INSERT INTO pw_sessions (session_id, agent, owner, epoch) VALUES ($1, 'test', $2, 1)
						 ON CONFLICT (session_id) DO UPDATE SET owner = $2, epoch = pw_sessions.epoch + 1 RETURNING epoch`,
						[sessionId, owner],
					)
				).rows[0]?.epoch,
			);
		const open = async (owner: string) => {
			const storage = await PgJournalStorage.open(pool, sessionId, { epoch: await claim(owner) });
			const harness = await Harness.open(storage, { models: createModels(), registry: createRegistry() }, context);
			return { storage, root: await harness.root(context) };
		};
		const move = ({ storage, root }: Awaited<ReturnType<typeof open>>, key: string, status: string) =>
			storage.transact(
				key,
				(sql) => sql.query("UPDATE test_cards SET status = $2, moves = moves + 1 WHERE id = $1", [id, status]),
				(effectId) => root.commit((tx) => tx.appendEntry(root.id, { kind: EFFECT_KIND, data: { id: effectId, key } }), context),
			);

		const old = await open("old");
		expect((await move(old, "first", "doing")).applied).toBe(true);
		const next = await open("new");

		// The old server still believes it holds the session. Its card update is undone with its refused commit.
		const refused = await move(old, "second", "done").then(
			() => undefined,
			(error: unknown) => error,
		);
		expect(refused instanceof StorageFenced || (refused as { cause?: unknown })?.cause instanceof StorageFenced).toBe(true);
		expect(await card(id)).toEqual({ status: "doing", moves: 1 });
		const keys = await pool.query("SELECT key FROM pw_effects WHERE session_id = $1", [sessionId]);
		expect(keys.rows).toEqual([{ key: "first" }]);

		// The new owner's go through, the refused key included: it never landed.
		expect((await move(next, "second", "done")).applied).toBe(true);
		expect(await card(id)).toEqual({ status: "done", moves: 2 });
	});
});
