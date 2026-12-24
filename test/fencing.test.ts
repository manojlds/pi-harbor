import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { afterAll, describe, expect, it } from "vitest";
import { PgJournalStorage, StorageFenced } from "../src/storage.ts";
import { closeTestPool, newSessionId, testPool } from "./helpers.ts";

const context = BACKGROUND_CONTEXT;
afterAll(closeTestPool);

const open = async (storage: PgJournalStorage) =>
	Harness.open(storage, { models: createModels(), registry: createRegistry() }, context);

/** Append one entry of our own kind to the root conversation. */
const note = async (harness: Harness, text: string) => {
	const root = await harness.root(context);
	await root.commit((tx) => tx.appendEntry(root.id, { kind: "test.note", data: { text } }), context);
};

const notes = async (harness: Harness) => {
	const root = await harness.root(context);
	const page = await root.entries({ order: "ascending" }, 100, undefined, context);
	return page.items.filter((entry) => entry.kind === "test.note").map((entry) => (entry.data as { text: string }).text);
};

/** Whether `work` rejected because the storage was fenced: with the error itself, or a `SessionFailed` caused by it. */
const fencedBy = async (work: Promise<unknown>) => {
	try {
		await work;
		return false;
	} catch (error) {
		return error instanceof StorageFenced || (error as { cause?: unknown }).cause instanceof StorageFenced;
	}
};

const claim = async (sessionId: string, owner: string) => {
	const pool = await testPool();
	const row = await pool.query<{ epoch: string }>(
		`INSERT INTO pw_sessions (session_id, agent, owner, epoch) VALUES ($1, 'test', $2, 1)
		 ON CONFLICT (session_id) DO UPDATE SET owner = $2, epoch = pw_sessions.epoch + 1 RETURNING epoch`,
		[sessionId, owner],
	);
	return Number(row.rows[0]?.epoch);
};

describe("PgJournalStorage", () => {
	it("reopens a session as it was left", async () => {
		const pool = await testPool();
		const sessionId = newSessionId();
		const first = await open(await PgJournalStorage.open(pool, sessionId));
		await note(first, "one");
		await note(first, "two");
		await first.close(context);

		const storage = await PgJournalStorage.open(pool, sessionId);
		const second = await open(storage);
		expect(await notes(second)).toEqual(["one", "two"]);
		await note(second, "three");
		await second.close(context);

		const third = await open(await PgJournalStorage.open(pool, sessionId));
		expect(await notes(third)).toEqual(["one", "two", "three"]);
		await third.close(context);
	});

	it("refuses the second of two writers at the same seq", async () => {
		const pool = await testPool();
		const sessionId = newSessionId();
		const seed = await open(await PgJournalStorage.open(pool, sessionId));
		await note(seed, "seed");
		await seed.close(context);

		const a = await open(await PgJournalStorage.open(pool, sessionId));
		const b = await open(await PgJournalStorage.open(pool, sessionId));
		await note(a, "from a");
		expect(await fencedBy(note(b, "from b"))).toBe(true);
		// The Session failed with it: nothing more goes through this view.
		expect(await fencedBy(note(b, "b again"))).toBe(true);
		await note(a, "a again");
		await a.close(context);

		const after = await open(await PgJournalStorage.open(pool, sessionId));
		expect(await notes(after)).toEqual(["seed", "from a", "a again"]);
		await after.close(context);
	});

	it("refuses the old owner once the session is claimed again, before the new owner wrote", async () => {
		const pool = await testPool();
		const sessionId = newSessionId();
		const old = await open(await PgJournalStorage.open(pool, sessionId, { epoch: await claim(sessionId, "old") }));
		await note(old, "old 1");

		const next = await open(await PgJournalStorage.open(pool, sessionId, { epoch: await claim(sessionId, "new") }));
		expect(await fencedBy(note(old, "old 2"))).toBe(true);
		await note(next, "new 1");
		expect(await notes(next)).toEqual(["old 1", "new 1"]);
		await next.close(context);
	});
});
