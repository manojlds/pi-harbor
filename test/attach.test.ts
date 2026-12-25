import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { afterAll, describe, expect, it } from "vitest";
import { PgStorage } from "../src/pg-storage.ts";
import { EFFECT_KIND } from "../src/storage.ts";
import { closeTestPool, newSessionId, testPool } from "./helpers.ts";

const context = BACKGROUND_CONTEXT;
afterAll(closeTestPool);

describe("PgStorage.attach", () => {
	it("SQL attached to commits lands with them, in order, also when several commits are written together; a failing one takes its commit down", async () => {
		const pool = await testPool();
		await pool.query("CREATE TABLE IF NOT EXISTS test_attached (session_id text, n integer CHECK (n >= 0))");
		const sessionId = newSessionId();
		const storage = await PgStorage.open(pool, sessionId);
		const harness = await Harness.open(storage, { models: createModels(), registry: createRegistry() }, context);
		const root = await harness.root(context);
		const stored = async () => (await pool.query<{ n: number }>("SELECT n FROM test_attached WHERE session_id = $1 ORDER BY n", [sessionId])).rows.map((row) => row.n);
		const heard: number[] = [];
		const write = (n: number) =>
			root.commit(async (tx) => {
				const id = storage.attach(
					async (sql) => void (await sql.query("INSERT INTO test_attached VALUES ($1, $2)", [sessionId, n])),
					() => heard.push(n),
				);
				await tx.appendEntry(root.id, { kind: EFFECT_KIND, data: { id } });
			}, context);

		// Started together, so the Session may hand them to the storage as one call.
		await Promise.all([write(1), write(2), write(3)]);
		expect(await stored()).toEqual([1, 2, 3]);

		// An attach whose commit is never made writes nothing.
		storage.detach(storage.attach(async (sql) => void (await sql.query("INSERT INTO test_attached VALUES ($1, 99)", [sessionId]))));
		await write(4);
		expect(await stored()).toEqual([1, 2, 3, 4]);

		// The table refuses it: the commit fails, and neither its entry nor its row is there.
		const before = storage.lastSeq;
		await expect(write(-1)).rejects.toThrow();
		expect(await stored()).toEqual([1, 2, 3, 4]);
		// Told of each one stored, and not of the one refused.
		expect(heard).toEqual([1, 2, 3, 4]);
		const after = await PgStorage.view(pool, sessionId);
		expect(after.lastSeq).toBe(before);
	});
});
