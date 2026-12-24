import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import pg from "pg";
import { migrate, PgJournalStorage } from "../src/storage.ts";

/** How long a session takes to open, by the number of commits in its journal: `node bench/open.ts 1000 10000`. */
const context = BACKGROUND_CONTEXT;
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL ?? "postgres://world:world@127.0.0.1:55450/world" });
await migrate(pool);
const text = "x".repeat(1000);

for (const commits of process.argv.slice(2).map(Number)) {
	const sessionId = `bench-${commits}-${Date.now()}`;
	const harness = await Harness.open(
		await PgJournalStorage.open(pool, sessionId),
		{ models: createModels(), registry: createRegistry() },
		context,
	);
	const root = await harness.root(context);
	const wrote = performance.now();
	for (let index = 0; index < commits; index++) {
		await root.commit((tx) => tx.appendEntry(root.id, { kind: "bench.note", data: { index, text } }), context);
	}
	const writeMs = performance.now() - wrote;
	await harness.close(context);

	const before = process.memoryUsage().heapUsed;
	const opened = performance.now();
	const storage = await PgJournalStorage.open(pool, sessionId);
	const openMs = performance.now() - opened;
	const heapMb = (process.memoryUsage().heapUsed - before) / 1e6;
	console.log(
		`${commits} commits of 1 KB: write ${(writeMs / commits).toFixed(2)} ms each, open ${openMs.toFixed(0)} ms, heap +${heapMb.toFixed(1)} MB (seq ${storage.lastSeq})`,
	);
	await pool.query("DELETE FROM pw_journal WHERE session_id = $1", [sessionId]);
}
await pool.end();
