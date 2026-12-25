import { randomUUID } from "node:crypto";
import pg from "pg";
import { afterAll, describe, expect, it } from "vitest";
import { migrate, prune, SCHEMA_VERSION } from "../src/storage.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";

afterAll(closeTestPool);

describe("schema", () => {
	it("a database made before steps were counted is brought up to date, and one made by newer code is refused", async () => {
		const name = `pw_schema_${randomUUID().replaceAll("-", "")}`;
		const admin = await testPool();
		await admin.query(`CREATE DATABASE ${name}`);
		const url = new URL(DATABASE_URL);
		url.pathname = `/${name}`;
		const pool = new pg.Pool({ connectionString: url.toString() });
		// Dropping the database may cut a connection that is still closing.
		pool.on("error", () => {});
		const version = async () => (await pool.query<{ version: number }>("SELECT version FROM pw_schema")).rows[0]?.version;
		try {
			await migrate(pool);
			await migrate(pool);
			expect(await version()).toBe(SCHEMA_VERSION);

			// As the first pi-harbor left a database: the tables, no version, and none of the later steps.
			await pool.query("DROP TABLE pw_schema");
			await pool.query("ALTER TABLE pw_calls DROP COLUMN at");
			await pool.query("INSERT INTO pw_calls (session_id, request_id, kind, input) VALUES ('s', 'r', 'k', '1')");
			await migrate(pool);
			expect(await version()).toBe(SCHEMA_VERSION);
			expect((await pool.query("SELECT at FROM pw_calls WHERE session_id = 's'")).rows[0]?.at).toBeInstanceOf(Date);

			await pool.query("UPDATE pw_schema SET version = $1", [SCHEMA_VERSION + 1]);
			await expect(migrate(pool)).rejects.toThrow(/Run a newer pi-harbor/);
		} finally {
			await pool.end();
			await admin.query(`DROP DATABASE ${name} WITH (FORCE)`);
		}
	});

	it("prune removes answered calls and effect keys older than it is told to keep, and nothing else", async () => {
		const pool = await testPool();
		const session = newSessionId();
		const call = (request: string, status: string, age: string) =>
			pool.query(`INSERT INTO pw_calls (session_id, request_id, kind, input, status, at) VALUES ($1, $2, 'k', '1', $3, now() - $4::interval)`, [session, request, status, age]);
		await call("old-done", "done", "2 hours");
		await call("old-pending", "pending", "2 hours");
		await call("new-done", "done", "1 minute");
		await pool.query("INSERT INTO pw_effects (session_id, key, at) VALUES ($1, 'old', now() - interval '2 hours'), ($1, 'new', now())", [session]);
		await prune(pool, 3_600_000);
		const calls = await pool.query<{ request_id: string }>("SELECT request_id FROM pw_calls WHERE session_id = $1 ORDER BY request_id", [session]);
		expect(calls.rows.map((row) => row.request_id)).toEqual(["new-done", "old-pending"]);
		const effects = await pool.query<{ key: string }>("SELECT key FROM pw_effects WHERE session_id = $1", [session]);
		expect(effects.rows.map((row) => row.key)).toEqual(["new"]);
		await pool.query("DELETE FROM pw_calls WHERE session_id = $1", [session]);
	});
});
