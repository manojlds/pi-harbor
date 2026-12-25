import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { Cursor, DocumentId, Page, Seq, Storage, StorageWrite } from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { DatabaseSync } from "node:sqlite";
import type { Pool, PoolClient } from "pg";
import { PgStorage } from "./pg-storage.ts";
import { PgJournalStorage } from "./storage.ts";

/** What an import wrote. */
export type Imported = {
	readonly lastSeq: number;
	readonly conversations: number;
	readonly entries: number;
	readonly tasks: number;
	readonly submissions: number;
	readonly documents: number;
};

const CHUNK = 500;
type Row = Record<string, string | number | null>;

/** Each table of a Pi Durable SQLite store, its columns, and the Postgres table and column types they go to. */
const COPIES: readonly { from: string; to: string; columns: readonly [name: string, type: string][] }[] = [
	{ from: "record_ids", to: "ph_record_ids", columns: [["id", "bigint"], ["record_type", "text"]] },
	{ from: "conversations", to: "ph_conversations", columns: [["id", "bigint"], ["owner_conversation_id", "bigint"], ["owner_task_id", "bigint"], ["record", "text"]] },
	{ from: "entries", to: "ph_entries", columns: [["id", "bigint"], ["conversation_id", "bigint"], ["head", "bigint"], ["commit_seq", "bigint"], ["record", "text"]] },
	{ from: "tasks", to: "ph_tasks", columns: [["id", "bigint"], ["conversation_id", "bigint"], ["kind", "text"], ["status", "text"], ["abort_requested", "boolean"], ["background", "boolean"], ["record", "text"]] },
	{ from: "submissions", to: "ph_submissions", columns: [["id", "bigint"], ["conversation_id", "bigint"], ["request_id", "text"], ["status", "text"], ["record", "text"]] },
	{ from: "documents", to: "ph_documents", columns: [["id", "bigint"], ["kind", "text"], ["family", "smallint"], ["key_value", "text"], ["scope_kind", "text"], ["owner_id", "bigint"], ["created_at", "bigint"], ["retired_at", "bigint"], ["record", "text"]] },
	{ from: "document_revisions", to: "ph_revisions", columns: [["document_id", "bigint"], ["seq", "bigint"], ["kind", "text"], ["version", "integer"], ["content", "text"]] },
];

async function inTransaction<T>(pool: Pool, work: (client: PoolClient) => Promise<T>): Promise<T> {
	const client = await pool.connect();
	try {
		await client.query("BEGIN");
		const value = await work(client);
		await client.query("COMMIT");
		return value;
	} catch (error) {
		await client.query("ROLLBACK").catch(() => {});
		throw error;
	} finally {
		client.release();
	}
}

/**
 * Copy a Pi Durable SQLite store (`openNodeSqliteStorage`, schema version 3) into the tables of `sessionId`, which
 * must be empty: row for row, with every id, seq and document revision as the file has them. The file is only read,
 * and everything is written in one transaction: all of it lands or none.
 */
export async function importSqlite(pool: Pool, sessionId: string, file: string, options: { prefix?: string } = {}): Promise<Imported> {
	const t = (name: string) => `${options.prefix ?? ""}${name}`;
	const db = new DatabaseSync(file, { readOnly: true });
	try {
		// One read transaction: the file may belong to a running app.
		db.exec("BEGIN");
		const schema = db.prepare(`SELECT version FROM ${t("durable_schema")}`).get() as { version: number };
		if (schema.version !== 3) throw new Error(`${file} is at schema version ${schema.version}; open it with Pi Durable 1.8 or later first`);
		const meta = db.prepare(`SELECT next_id, next_seq FROM ${t("durable_metadata")}`).get() as { next_id: string; next_seq: number };
		const counts: Record<string, number> = {};
		await inTransaction(pool, async (client) => {
			const taken = await client.query(
				"INSERT INTO ph_meta (session_id, next_id, next_seq) VALUES ($1, $2, $3) ON CONFLICT (session_id) DO UPDATE SET next_id = $2, next_seq = $3 WHERE ph_meta.next_seq = 1 AND ph_meta.next_id = 2 RETURNING 1",
				[sessionId, meta.next_id, meta.next_seq],
			);
			if (taken.rowCount === 0) throw new Error(`Session ${sessionId} already holds commits; import into an empty session`);
			for (const copy of COPIES) {
				const names = copy.columns.map(([name]) => name);
				const insert = `INSERT INTO ${copy.to} (session_id, ${names.join(", ")}) SELECT $1, * FROM unnest(${copy.columns.map(([, type], index) => `$${index + 2}::${type}[]`).join(", ")})`;
				let count = 0;
				let chunk: Row[] = [];
				const flush = async () => {
					if (chunk.length === 0) return;
					const rows = chunk;
					chunk = [];
					await client.query(insert, [sessionId, ...copy.columns.map(([name, type]) => rows.map((row) => (type === "boolean" ? row[name] === 1 : row[name])))]);
				};
				for (const row of db.prepare(`SELECT ${names.join(", ")} FROM ${t(copy.from)}`).iterate() as Iterable<Row>) {
					chunk.push(row);
					count++;
					if (chunk.length === CHUNK) await flush();
				}
				await flush();
				counts[copy.from] = count;
			}
		});
		db.exec("COMMIT");
		return {
			lastSeq: meta.next_seq - 1,
			conversations: counts.conversations ?? 0,
			entries: counts.entries ?? 0,
			tasks: counts.tasks ?? 0,
			submissions: counts.submissions ?? 0,
			documents: counts.documents ?? 0,
		};
	} finally {
		db.close();
	}
}

/**
 * Move a session kept as a journal (`PgJournalStorage`) into the tables (`PgStorage`): every journal commit is made
 * again at its seq. The tables of the session must be empty. The journal is left as it is; compare the two with
 * `verifyJournalImport`, then delete it. A failure removes what was written to the tables.
 */
export async function importJournal(pool: Pool, sessionId: string): Promise<{ commits: number; lastSeq: number }> {
	if (await PgStorage.holds(pool, sessionId)) throw new Error(`Session ${sessionId} already holds commits in the tables`);
	const storage = await PgStorage.open(pool, sessionId);
	let commits = 0;
	let last = 0;
	try {
		for (;;) {
			const page = await pool.query<{ seq: string; writes: string }>("SELECT seq, writes FROM ph_journal WHERE session_id = $1 AND seq > $2 ORDER BY seq LIMIT $3", [sessionId, last, CHUNK]);
			if (page.rows.length === 0) break;
			const result = await storage.commitAt(page.rows.map((row) => JSON.parse(row.writes) as StorageWrite[]), page.rows.map((row) => Number(row.seq)));
			if (result.kind !== "stored") throw new Error(`Journal commit ${Number(page.rows[result.stored]?.seq)} of session ${sessionId} was refused`, { cause: result.refused });
			commits += page.rows.length;
			last = Number((page.rows.at(-1) as { seq: string }).seq);
			if (page.rows.length < CHUNK) break;
		}
	} catch (error) {
		await PgStorage.erase(pool, sessionId).catch(() => {});
		throw error;
	} finally {
		await storage.close(BACKGROUND_CONTEXT);
	}
	return { commits, lastSeq: last };
}

/**
 * Read two storages side by side and list where they differ, at most `limit` differences: every conversation, its
 * entries and the seq each was committed at, every task and submission, the documents of every scope, and each of
 * `documents` now and at each of `points`. An empty list means they hold the same. Neither is written.
 */
export async function compareStorages(
	a: Storage,
	b: Storage,
	options: { documents?: readonly number[]; points?: readonly { document: number; seq: number }[]; limit?: number } = {},
): Promise<string[]> {
	const context = BACKGROUND_CONTEXT;
	const limit = options.limit ?? 20;
	const differences: string[] = [];
	const same = (what: string, left: unknown, right: unknown) => {
		if (differences.length < limit && JSON.stringify(left) !== JSON.stringify(right)) differences.push(what);
	};
	const read = async <T>(work: () => Promise<T>): Promise<T | { refused: string }> => work().catch((error) => ({ refused: String((error as Error).message) }));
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
		const [left, right] = await Promise.all([all(scan, a), all(scan, b)]);
		same(`${what}: ${left.length} against ${right.length}`, left.length, right.length);
		for (let index = 0; index < left.length; index++) same(`${what} #${index}`, left[index], right[index]);
		return left;
	};
	const conversations = await both("conversations", (storage, cursor) => storage.scanConversations({}, 500, cursor, context));
	const tasks = await both("tasks", (storage, cursor) => storage.scanTasks({}, 500, cursor, context));
	await both("submissions", (storage, cursor) => storage.scanSubmissions({}, 500, cursor, context));
	await both("session documents", (storage, cursor) => storage.scanDocuments({ scope: { kind: "session" }, at: "current" }, 500, cursor, context));
	for (const conversation of conversations) {
		const id = conversation.id;
		const entries = await both(`entries of conversation ${id}`, (storage, cursor) => storage.scanEntries({ conversationId: id }, 500, cursor, context));
		await both(`entries of conversation ${id}, oldest first`, (storage, cursor) => storage.scanEntries({ conversationId: id, order: "ascending" }, 500, cursor, context));
		for (const entry of entries) {
			if (entry.conversationId !== id) continue;
			same(`entry ${entry.id}`, await a.entry(entry.id, context), await b.entry(entry.id, context));
		}
		same(`head of conversation ${id}`, await a.findLatestHeadMarker(id, undefined, context), await b.findLatestHeadMarker(id, undefined, context));
		await both(`documents of conversation ${id}`, (storage, cursor) => storage.scanDocuments({ scope: { kind: "conversation", conversationId: id }, at: "current" }, 500, cursor, context));
	}
	for (const task of tasks) {
		await both(`documents of task ${task.id}`, (storage, cursor) => storage.scanDocuments({ scope: { kind: "task", taskId: task.id }, at: "current" }, 500, cursor, context));
	}
	for (const id of options.documents ?? []) {
		same(`document ${id} now`, await read(() => a.document(id as DocumentId, "current", context)), await read(() => b.document(id as DocumentId, "current", context)));
	}
	for (const point of options.points ?? []) {
		same(
			`document ${point.document} at seq ${point.seq}`,
			await read(() => a.document(point.document as DocumentId, point.seq as Seq, context)),
			await read(() => b.document(point.document as DocumentId, point.seq as Seq, context)),
		);
	}
	same("next id", String(await a.mintId()), String(await b.mintId()));
	return differences;
}

const POINTS = 12;
/**
 * Every document of a session's tables, and the seqs to read each at. A document's value at a seq is its base and
 * every delta up to it, so reading one with thousands of revisions at each of them is quadratic: past `POINTS`
 * revisions it is read at its first and last and at ones spread evenly between.
 */
async function documentsOf(pool: Pool, sessionId: string) {
	const documents = await pool.query<{ id: string }>("SELECT id FROM ph_documents WHERE session_id = $1 ORDER BY id", [sessionId]);
	const revisions = await pool.query<{ document_id: string; seq: string }>("SELECT document_id, seq FROM ph_revisions WHERE session_id = $1 ORDER BY document_id, seq", [sessionId]);
	const seqs = new Map<number, number[]>();
	for (const row of revisions.rows) {
		const id = Number(row.document_id);
		const list = seqs.get(id);
		if (list === undefined) seqs.set(id, [Number(row.seq)]);
		else list.push(Number(row.seq));
	}
	const points: { document: number; seq: number }[] = [];
	for (const [document, list] of seqs) {
		const picked = list.length <= POINTS ? list : [...new Set(Array.from({ length: POINTS }, (_, index) => list[Math.round((index * (list.length - 1)) / (POINTS - 1))] as number))];
		for (const seq of picked) points.push({ document, seq });
	}
	return { documents: documents.rows.map((row) => Number(row.id)), points };
}

/** Whether the file's revision rows and the session's are the same rows: every seq, kind, version and content. */
async function sameRevisions(pool: Pool, sessionId: string, file: string, prefix: string): Promise<string[]> {
	const db = new DatabaseSync(file, { readOnly: true });
	try {
		const differences: string[] = [];
		const local = db.prepare(`SELECT document_id, seq, kind, version, content FROM ${prefix}document_revisions ORDER BY document_id, seq`).iterate() as Iterator<Row>;
		let after: [number, number] = [-1, -1];
		let count = 0;
		for (;;) {
			const page = await pool.query<{ document_id: string; seq: string; kind: string; version: number; content: string }>(
				"SELECT document_id, seq, kind, version, content FROM ph_revisions WHERE session_id = $1 AND (document_id, seq) > ($2, $3) ORDER BY document_id, seq LIMIT 2000",
				[sessionId, after[0], after[1]],
			);
			for (const row of page.rows) {
				const step = local.next();
				const mine = step.done ? undefined : (step.value as Row);
				count++;
				if (mine === undefined || mine.document_id !== Number(row.document_id) || mine.seq !== Number(row.seq) || mine.kind !== row.kind || mine.version !== row.version || mine.content !== row.content) {
					differences.push(`revision row ${count} (document ${row.document_id} at seq ${row.seq})`);
					return differences;
				}
				after = [Number(row.document_id), Number(row.seq)];
			}
			if (page.rows.length < 2000) break;
		}
		if (!local.next().done) differences.push(`the file holds more than ${count} revision rows`);
		return differences;
	} finally {
		db.close();
	}
}

/** Compare `file` with the tables of `sessionId` through Pi Durable's storages; an empty list means the import holds what the file holds. */
export async function verifyImport(pool: Pool, sessionId: string, file: string, options: { prefix?: string; limit?: number } = {}): Promise<string[]> {
	const sqlite = await openNodeSqliteStorage(file, options.prefix === undefined ? {} : { prefix: options.prefix });
	const tables = await PgStorage.view(pool, sessionId);
	try {
		const differences = await compareStorages(sqlite as unknown as Storage, tables, { ...(await documentsOf(pool, sessionId)), limit: options.limit });
		return [...differences, ...(await sameRevisions(pool, sessionId, file, options.prefix ?? ""))];
	} finally {
		await sqlite.close(BACKGROUND_CONTEXT);
		await tables.close(BACKGROUND_CONTEXT);
	}
}

/** Compare the journal of `sessionId` with its tables; an empty list means `importJournal` moved everything. */
export async function verifyJournalImport(pool: Pool, sessionId: string, options: { limit?: number } = {}): Promise<string[]> {
	const journal = await PgJournalStorage.open(pool, sessionId);
	const tables = await PgStorage.view(pool, sessionId);
	try {
		const differences = await compareStorages(journal as unknown as Storage, tables, { ...(await documentsOf(pool, sessionId)), limit: options.limit });
		if (journal.lastSeq !== tables.lastSeq) differences.push(`newest seq: ${journal.lastSeq} against ${tables.lastSeq}`);
		return differences;
	} finally {
		await journal.close(BACKGROUND_CONTEXT);
		await tables.close(BACKGROUND_CONTEXT);
	}
}
