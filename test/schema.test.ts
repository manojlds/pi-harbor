import { randomUUID } from "node:crypto";
import pg from "pg";
import { afterAll, describe, expect, it } from "vitest";
import { migrate, prune, SCHEMA_VERSION } from "../src/storage.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";

afterAll(closeTestPool);

describe("schema", () => {
	it("a database made before steps were counted is brought up to date, and one made by newer code is refused", async () => {
		const name = `ph_schema_${randomUUID().replaceAll("-", "")}`;
		const admin = await testPool();
		await admin.query(`CREATE DATABASE ${name}`);
		const url = new URL(DATABASE_URL);
		url.pathname = `/${name}`;
		const pool = new pg.Pool({ connectionString: url.toString() });
		// Dropping the database may cut a connection that is still closing.
		pool.on("error", () => {});
		const version = async () => (await pool.query<{ version: number }>("SELECT version FROM ph_schema")).rows[0]?.version;
		try {
			await migrate(pool);
			await migrate(pool);
			expect(await version()).toBe(SCHEMA_VERSION);

			// As the first pi-harbor left a database: the tables, no version, and none of the later steps.
			await pool.query("DROP TABLE ph_schema");
			await pool.query("ALTER TABLE ph_calls DROP COLUMN at");
			await pool.query("INSERT INTO ph_calls (session_id, request_id, kind, input) VALUES ('s', 'r', 'k', '1')");
			await migrate(pool);
			expect(await version()).toBe(SCHEMA_VERSION);
			expect((await pool.query("SELECT at FROM ph_calls WHERE session_id = 's'")).rows[0]?.at).toBeInstanceOf(Date);

			await pool.query("UPDATE ph_schema SET version = $1", [SCHEMA_VERSION + 1]);
			await expect(migrate(pool)).rejects.toThrow(/Run a newer pi-harbor/);
		} finally {
			await pool.end();
			await admin.query(`DROP DATABASE ${name} WITH (FORCE)`);
		}
	});

	it("a database with the names pi-harbor had up to 0.6 gets the new ones, with what is in it, and is refused by those versions", async () => {
		const name = `ph_rename_${randomUUID().replaceAll("-", "")}`;
		const admin = await testPool();
		await admin.query(`CREATE DATABASE ${name}`);
		const url = new URL(DATABASE_URL);
		url.pathname = `/${name}`;
		const pool = new pg.Pool({ connectionString: url.toString() });
		pool.on("error", () => {});
		const names = async (like: string) => (await pool.query<{ name: string }>("SELECT relname AS name FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relname LIKE $1 ORDER BY 1", [like])).rows.map((row) => row.name);
		try {
			await migrate(pool);
			const fresh = await names("ph\\_%");
			// Back to how 0.6 had it, beside a table of an app that is not pi-harbor's.
			await pool.query("DROP TABLE ph_models");
			for (const each of fresh.filter((each) => !each.startsWith("ph_models"))) {
				const kind = (await pool.query<{ relkind: string }>("SELECT relkind FROM pg_class WHERE relname = $1", [each])).rows[0]?.relkind;
				await pool.query(`ALTER ${kind === "r" ? "TABLE" : kind === "S" ? "SEQUENCE" : "INDEX"} ${each} RENAME TO pw_${each.slice(3)}`);
			}
			await pool.query("UPDATE pw_schema SET version = 8");
			await pool.query("CREATE TABLE pw_of_an_app (a text)");
			await pool.query("INSERT INTO pw_sessions (session_id, agent) VALUES ('s', 'a')");
			await pool.query("INSERT INTO pw_calls (session_id, request_id, kind, input) VALUES ('s', 'r', 'pw.input', $1)", [JSON.stringify('he said "pw.input" once')]);
			await pool.query("INSERT INTO pw_entries (session_id, id, conversation_id, commit_seq, record) VALUES ('s', 2, 1, 1, $1)", [JSON.stringify({ kind: "pw.effect", text: '"pw.effect"' })]);
			await Promise.all([migrate(pool), migrate(pool)]);
			expect(await names("ph\\_%")).toEqual(fresh);
			expect(await names("pw\\_%")).toEqual(["pw_of_an_app", "pw_schema", "pw_schema_pkey"]);
			expect((await pool.query("SELECT kind, input FROM ph_calls")).rows).toEqual([{ kind: "ph.input", input: JSON.stringify('he said "pw.input" once') }]);
			expect(JSON.parse((await pool.query("SELECT record FROM ph_entries")).rows[0].record)).toEqual({ kind: "ph.effect", text: '"pw.effect"' });
			expect((await pool.query("SELECT version FROM pw_schema")).rows[0].version).toBeGreaterThan(SCHEMA_VERSION);
		} finally {
			await pool.end();
			await admin.query(`DROP DATABASE ${name} WITH (FORCE)`);
		}
	});

	it("prune removes answered calls and effect keys older than it is told to keep, and nothing else", async () => {
		const pool = await testPool();
		const session = newSessionId();
		const call = (request: string, status: string, age: string) =>
			pool.query(`INSERT INTO ph_calls (session_id, request_id, kind, input, status, at) VALUES ($1, $2, 'k', '1', $3, now() - $4::interval)`, [session, request, status, age]);
		await call("old-done", "done", "2 hours");
		await call("old-pending", "pending", "2 hours");
		await call("new-done", "done", "1 minute");
		await pool.query("INSERT INTO ph_effects (session_id, key, at) VALUES ($1, 'old', now() - interval '2 hours'), ($1, 'new', now())", [session]);
		await prune(pool, 3_600_000);
		const calls = await pool.query<{ request_id: string }>("SELECT request_id FROM ph_calls WHERE session_id = $1 ORDER BY request_id", [session]);
		expect(calls.rows.map((row) => row.request_id)).toEqual(["new-done", "old-pending"]);
		const effects = await pool.query<{ key: string }>("SELECT key FROM ph_effects WHERE session_id = $1", [session]);
		expect(effects.rows.map((row) => row.key)).toEqual(["new"]);
		await pool.query("DELETE FROM ph_calls WHERE session_id = $1", [session]);
	});
});
