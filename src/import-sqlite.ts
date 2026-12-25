import { MemoryStorage } from "@earendil-works/pi-durable";
import type { Cursor, DocumentId, Page, Seq, Storage, StorageWrite } from "@earendil-works/pi-durable";
import { DatabaseSync } from "node:sqlite";
import type { Pool } from "pg";

type Json = Record<string, unknown>;
type Revision = { document_id: number; seq: number; kind: "base" | "delta"; version: number; content: string };

/** What an import wrote. */
export type SqliteImport = {
	readonly commits: number;
	readonly lastSeq: number;
	readonly conversations: number;
	readonly entries: number;
	readonly tasks: number;
	readonly submissions: number;
	readonly documents: number;
};

const CHUNK = 500;

/**
 * Copy a Pi Durable SQLite store (`openNodeSqliteStorage`, schema version 3) into the journal of `sessionId`, which
 * must be empty. The file is only read. Everything is written in one transaction: all of it lands or none.
 *
 * SQLite keeps the current state, not the commits that led to it, so the journal written here is a shorter history
 * with the same end: every record with its id, every entry at the seq it was committed at, every document revision
 * the file still holds at its seq, documents created and retired at their seqs, and the next id and seq where the
 * file had them. Conversations, tasks and submissions are written once, as they are now.
 *
 * Before anything is written the journal is replayed into a `MemoryStorage`, as opening the session will do, so a
 * store this cannot represent fails here and leaves Postgres untouched.
 */
export async function importSqlite(
	pool: Pool,
	sessionId: string,
	file: string,
	options: { prefix?: string } = {},
): Promise<SqliteImport> {
	const t = (name: string) => `${options.prefix ?? ""}${name}`;
	const db = new DatabaseSync(file, { readOnly: true });
	const batches = new Map<number, StorageWrite[]>();
	const at = (seq: number) => {
		let writes = batches.get(seq);
		if (writes === undefined) batches.set(seq, (writes = []));
		return writes;
	};
	let counts: Omit<SqliteImport, "commits" | "lastSeq">;
	let nextSeq: number;
	let nextId: number;
	try {
		// One read transaction: the file may belong to a running app.
		db.exec("BEGIN");
		const schema = db.prepare(`SELECT version FROM ${t("durable_schema")}`).get() as { version: number };
		if (schema.version !== 3) throw new Error(`${file} is at schema version ${schema.version}; open it with Pi Durable 1.8 or later first`);
		const meta = db.prepare(`SELECT next_id, next_seq FROM ${t("durable_metadata")}`).get() as { next_id: string; next_seq: number };
		nextSeq = meta.next_seq;
		nextId = Number(meta.next_id);

		const entries = db.prepare(`SELECT commit_seq, record FROM ${t("entries")} ORDER BY id`).all() as { commit_seq: number; record: string }[];
		for (const row of entries) at(row.commit_seq).push({ type: "entry", value: JSON.parse(row.record) });

		const revisions = new Map<number, Revision[]>();
		for (const row of db.prepare(`SELECT document_id, seq, kind, version, content FROM ${t("document_revisions")} ORDER BY document_id, seq`).all() as Revision[]) {
			const list = revisions.get(row.document_id);
			if (list === undefined) revisions.set(row.document_id, [row]);
			else list.push(row);
		}
		const content = (row: Revision) =>
			row.kind === "base"
				? { kind: "base" as const, version: row.version, value: JSON.parse(row.content) }
				: { kind: "delta" as const, version: row.version, ops: JSON.parse(row.content) };
		const documents = db.prepare(`SELECT record FROM ${t("documents")} ORDER BY id`).all() as { record: string }[];
		for (const row of documents) {
			const { createdAt, retiredAt, ...record } = JSON.parse(row.record) as Json & { id: number; createdAt: number; retiredAt?: number };
			const kept = revisions.get(record.id) ?? [];
			const first = kept[0];
			if (first !== undefined && first.kind !== "base") throw new Error(`Document ${record.id} has no base revision`);
			// A document that keeps only its current state lost its first content at a later base or at retirement: it is
			// created with the oldest content left, and that base is written again at its own seq, which leaves the same
			// revisions as the file.
			const born = first !== undefined && first.seq === createdAt;
			at(createdAt).push({
				type: "document.create",
				record,
				content: first === undefined ? { kind: "base", version: 1, value: {} } : (content(first) as never),
			} as unknown as StorageWrite);
			for (const revision of born ? kept.slice(1) : kept) {
				if (revision.seq <= createdAt) throw new Error(`Document ${record.id} has a revision before it was created`);
				at(revision.seq).push({ type: "document.change", id: record.id, content: content(revision) } as unknown as StorageWrite);
			}
			if (retiredAt !== undefined) at(retiredAt).push({ type: "document.retire", id: record.id } as unknown as StorageWrite);
		}

		// Records kept only as they are now go in once, spread over the commits there are so that no row is huge.
		const conversations = db.prepare(`SELECT record FROM ${t("conversations")} ORDER BY id`).all() as { record: string }[];
		const tasks = db.prepare(`SELECT record FROM ${t("tasks")} ORDER BY id`).all() as { record: string }[];
		const submissions = db.prepare(`SELECT record FROM ${t("submissions")} ORDER BY id`).all() as { record: string }[];
		if (batches.size === 0 && nextSeq > 1) at(nextSeq - 1);
		const seqs = [...batches.keys()].sort((a, b) => a - b);
		const current: StorageWrite[] = [
			...conversations.map((row) => ({ type: "conversation", value: JSON.parse(row.record) }) as StorageWrite),
			...tasks.map((row) => ({ type: "task", value: JSON.parse(row.record) }) as StorageWrite),
			...submissions.map((row) => ({ type: "submission", value: JSON.parse(row.record) }) as StorageWrite),
		];
		if (current.length > 0 && seqs.length === 0) throw new Error(`${file} has records but no commit`);
		for (let index = 0, slot = 0; index < current.length; index += CHUNK, slot++) {
			// Past the last commit the rest goes into it.
			const seq = seqs[Math.min(slot, seqs.length - 1)] as number;
			(batches.get(seq) as StorageWrite[]).unshift(...current.slice(index, index + CHUNK));
		}
		counts = {
			conversations: conversations.length,
			entries: entries.length,
			tasks: tasks.length,
			submissions: submissions.length,
			documents: documents.length,
		};
		db.exec("COMMIT");
	} finally {
		db.close();
	}
	// The newest commit may have changed only records kept as they are now: an empty commit holds its seq.
	if (nextSeq > 1 && !batches.has(nextSeq - 1)) at(nextSeq - 1);
	const seqs = [...batches.keys()].sort((a, b) => a - b);
	if (seqs.length > 0 && (seqs.at(-1) as number) >= nextSeq) throw new Error(`${file} holds a commit past its next seq`);

	// What opening the session will do. It throws for a history the journal cannot hold.
	const memory = new MemoryStorage();
	for (const seq of seqs) memory.prepareCommit(batches.get(seq) as StorageWrite[], seq as Seq).apply();
	const minted = Number(await memory.mintId());
	if (minted > nextId) throw new Error(`${file} holds the id ${minted - 1}, past its next id ${nextId}`);
	if (minted < nextId) throw new Error(`${file} gave out ids up to ${nextId - 1} that no record holds; the journal would give them out again`);

	const client = await pool.connect();
	try {
		await client.query("BEGIN");
		// Of two imports at once, the second waits here and then finds the journal.
		await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", [`pw.import:${sessionId}`]);
		const existing = await client.query("SELECT 1 FROM pw_journal WHERE session_id = $1 LIMIT 1", [sessionId]);
		if (existing.rowCount !== 0) throw new Error(`Session ${sessionId} already has a journal; import into an empty session`);
		for (let index = 0; index < seqs.length; index += CHUNK) {
			const page = seqs.slice(index, index + CHUNK);
			await client.query(
				"INSERT INTO pw_journal (session_id, seq, writes) SELECT $1, u.seq, u.writes FROM unnest($2::bigint[], $3::text[]) AS u(seq, writes)",
				[sessionId, page, page.map((seq) => JSON.stringify(batches.get(seq)))],
			);
		}
		await client.query("COMMIT");
	} catch (error) {
		await client.query("ROLLBACK").catch(() => {});
		throw error;
	} finally {
		client.release();
	}
	return { commits: seqs.length, lastSeq: seqs.at(-1) ?? 0, ...counts };
}

/**
 * Read `file` and the journal of `sessionId` side by side through Pi Durable's own storages and list where they
 * differ, at most `limit` differences: every conversation, its entries and the seq each was committed at, every task
 * and submission, every document's record and value now, and each kept revision of a document at its seq. An empty
 * list means the import holds what the file holds. Neither side is written.
 */
export async function verifyImport(
	pool: Pool,
	sessionId: string,
	file: string,
	options: { prefix?: string; limit?: number } = {},
): Promise<string[]> {
	const { BACKGROUND_CONTEXT: context } = await import("@earendil-works/chord/context");
	const { openNodeSqliteStorage } = await import("@earendil-works/pi-durable/storage/sqlite/node");
	const { PgJournalStorage } = await import("./storage.ts");
	const t = (name: string) => `${options.prefix ?? ""}${name}`;
	const limit = options.limit ?? 20;
	const differences: string[] = [];
	const same = (what: string, a: unknown, b: unknown) => {
		if (differences.length < limit && JSON.stringify(a) !== JSON.stringify(b)) differences.push(what);
	};
	const read = async <T>(work: () => Promise<T>): Promise<T | { refused: string }> => work().catch((error) => ({ refused: String((error as Error).message) }));

	const db = new DatabaseSync(file, { readOnly: true });
	const documentIds = (db.prepare(`SELECT id FROM ${t("documents")} ORDER BY id`).all() as { id: number }[]).map((row) => row.id);
	const points = db.prepare(`SELECT document_id, seq FROM ${t("document_revisions")} ORDER BY document_id, seq`).all() as { document_id: number; seq: number }[];
	const meta = db.prepare(`SELECT next_id, next_seq FROM ${t("durable_metadata")}`).get() as { next_id: string; next_seq: number };
	db.close();

	const sqlite = await openNodeSqliteStorage(file, options.prefix === undefined ? {} : { prefix: options.prefix });
	const journal = await PgJournalStorage.open(pool, sessionId);
	try {
		same("newest seq", meta.next_seq - 1, journal.lastSeq);
		const all = async <T>(scan: (storage: Storage, cursor: Cursor | undefined) => Promise<Page<T, Cursor>>, storage: Storage) => {
			const items: T[] = [];
			for (let cursor: Cursor | undefined; ; ) {
				const page = await scan(storage, cursor);
				items.push(...page.items);
				if (page.next === undefined) return items;
				cursor = page.next;
			}
		};
		const both = async <T>(what: string, scan: (storage: Storage, cursor: Cursor | undefined) => Promise<Page<T, Cursor>>) => {
			const a = await all(scan, sqlite as unknown as Storage);
			const b = await all(scan, journal as unknown as Storage);
			same(`${what}: ${a.length} in the file, ${b.length} in the journal`, a.length, b.length);
			for (let index = 0; index < a.length; index++) same(`${what} #${index}`, a[index], b[index]);
			return a;
		};
		const conversations = await both("conversations", (storage, cursor) => storage.scanConversations({}, 500, cursor, context));
		const tasks = await both("tasks", (storage, cursor) => storage.scanTasks({}, 500, cursor, context));
		await both("submissions", (storage, cursor) => storage.scanSubmissions({}, 500, cursor, context));
		await both("session documents", (storage, cursor) => storage.scanDocuments({ scope: { kind: "session" }, at: "current" }, 500, cursor, context));
		for (const conversation of conversations) {
			const id = conversation.id;
			const entries = await both(`entries of conversation ${id}`, (storage, cursor) => storage.scanEntries({ conversationId: id }, 500, cursor, context));
			for (const entry of entries) {
				if (entry.conversationId !== id) continue;
				same(`entry ${entry.id}`, await sqlite.entry(entry.id, context), await journal.entry(entry.id, context));
			}
			await both(`documents of conversation ${id}`, (storage, cursor) =>
				storage.scanDocuments({ scope: { kind: "conversation", conversationId: id }, at: "current" }, 500, cursor, context),
			);
		}
		for (const task of tasks) {
			await both(`documents of task ${task.id}`, (storage, cursor) =>
				storage.scanDocuments({ scope: { kind: "task", taskId: task.id }, at: "current" }, 500, cursor, context),
			);
		}
		for (const id of documentIds) {
			same(
				`document ${id} now`,
				await read(() => sqlite.document(id as DocumentId, "current", context)),
				await read(() => journal.document(id as DocumentId, "current", context)),
			);
		}
		for (const point of points) {
			same(
				`document ${point.document_id} at seq ${point.seq}`,
				await read(() => sqlite.document(point.document_id as DocumentId, point.seq as Seq, context)),
				await read(() => journal.document(point.document_id as DocumentId, point.seq as Seq, context)),
			);
		}
		same("next id", String(await journal.mintId()), meta.next_id);
	} finally {
		await sqlite.close(context);
		await journal.close(context);
	}
	return differences;
}
