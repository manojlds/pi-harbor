import type { Context } from "@earendil-works/chord/context";
import { apply } from "@earendil-works/chord/delta";
import type { JsonValue } from "@earendil-works/chord/json";
import { defineDoc, ROOT_CONVERSATION_ID, StorageRequestError } from "@earendil-works/pi-durable";
import type {
	CommitOptions,
	CommitResult,
	ConversationId,
	ConversationQuery,
	ConversationRecord,
	Cursor,
	DocumentAddress,
	DocumentId,
	DocumentPoint,
	DocumentQuery,
	DocumentRecord,
	EntryId,
	EntryQuery,
	EntryRecord,
	Id,
	Page,
	Seq,
	Storage,
	StorageWrite,
	StoredDocument,
	SubmissionId,
	SubmissionQuery,
	SubmissionRecord,
	TaskId,
	TaskQuery,
	TaskRecord,
	Tx,
} from "@earendil-works/pi-durable";
import { randomUUID } from "node:crypto";
import type { Pool, PoolClient } from "pg";
import { EFFECT_KIND, JOURNAL_CHANNEL, StorageFenced } from "./storage.ts";
import { answeredBy } from "./usage.ts";
import { recordSpend } from "./spending.ts";

// A Pi Durable Storage in Postgres tables: the records as rows, read with queries. It follows Pi Durable's own SQLite
// storage (MIT, @earendil-works/pi-durable, storage/sqlite) table for table and check for check, with a session id on
// every row so that all sessions share the tables, and Postgres in place of SQLite's JSON functions.

type StoredTask = TaskRecord<JsonValue, JsonValue, JsonValue>;
type Queryable = Pick<Pool, "query">;
type DocumentCreate = Extract<StorageWrite, { type: "document.create" }>["record"];
type DocumentContent = Extract<StorageWrite, { type: "document.change" }>["content"];
type CopySource = Extract<StorageWrite, { type: "document.copy" }>["source"];
type Action = { create?: DocumentCreate; content?: DocumentContent; copy?: CopySource; retire: boolean };
type Actions = Map<number, Action>;
type RecordTable = "conversation" | "entry" | "task" | "submission" | "document";

const parse = <T>(text: string): T => JSON.parse(text) as T;
const MAX = Number.MAX_SAFE_INTEGER;

/** A write's record id and table, if it claims one. */
const claimOf = (write: StorageWrite): { id: number; table: RecordTable } | undefined => {
	switch (write.type) {
		case "conversation":
		case "entry":
		case "task":
		case "submission":
			return { id: write.value.id, table: write.type };
		case "document.create":
		case "document.copy":
			return { id: write.record.id, table: "document" };
		default:
			return undefined;
	}
};

type AddressParts = { kind: string; scopeKind: string; ownerId: number; family: number; keyValue: string };
const scopeColumns = (scope: DocumentRecord["scope"]): { scopeKind: string; ownerId: number } => {
	switch (scope.kind) {
		case "session":
			return { scopeKind: "session", ownerId: 0 };
		case "conversation":
			return { scopeKind: "conversation", ownerId: scope.conversationId };
		case "task":
			return { scopeKind: "task", ownerId: scope.taskId };
	}
};
const addressParts = (address: { kind: string; scope: DocumentRecord["scope"]; key?: string }): AddressParts => ({
	kind: address.kind,
	...scopeColumns(address.scope),
	family: address.key === undefined ? 0 : 1,
	keyValue: address.key ?? "",
});
const partsKey = (p: AddressParts) => JSON.stringify([p.kind, p.scopeKind, p.ownerId, p.family, p.keyValue]);
const addressKey = (address: { kind: string; scope: DocumentRecord["scope"]; key?: string }) => partsKey(addressParts(address));
/** Whether a document keeps only its current state: its revisions go at each new base and at retirement. */
const isCurrentOnly = (record: { scope: DocumentRecord["scope"]; history?: string }) =>
	record.scope.kind !== "conversation" || record.history === "latest";
const isAliveAt = (record: DocumentRecord, at: DocumentPoint) =>
	at === "current" ? record.retiredAt === undefined : record.createdAt <= at && (record.retiredAt === undefined || at < record.retiredAt);

/** One batch's writes per document; throws when a document gets two content commands or two retirements. */
function prepareDocumentActions(writes: readonly StorageWrite[]): Actions {
	const actions: Actions = new Map();
	for (const write of writes) {
		if (write.type !== "document.create" && write.type !== "document.copy" && write.type !== "document.change" && write.type !== "document.retire") continue;
		const id = write.type === "document.create" || write.type === "document.copy" ? write.record.id : write.id;
		let action = actions.get(id);
		if (action === undefined) actions.set(id, (action = { retire: false }));
		switch (write.type) {
			case "document.create":
				if (action.create !== undefined || action.content !== undefined || action.copy !== undefined) throw new Error(`Document ${id} has more than one content command`);
				action.create = write.record;
				action.content = write.content;
				break;
			case "document.copy":
				if (action.create !== undefined || action.content !== undefined || action.copy !== undefined) throw new Error(`Document ${id} has more than one content command`);
				action.create = write.record;
				action.copy = write.source;
				break;
			case "document.change":
				if (action.content !== undefined || action.copy !== undefined) throw new Error(`Document ${id} has more than one content command`);
				action.content = write.content;
				break;
			case "document.retire":
				if (action.retire) throw new Error(`Document ${id} is retired more than once`);
				action.retire = true;
				break;
		}
	}
	return actions;
}

/**
 * What the checks of one call's batches read: the stored state of every id, document and address they touch, read in
 * a few statements when the call starts, then advanced in memory by each accepted batch.
 */
class CommitState {
	readonly #recordIds: Map<number, RecordTable>;
	readonly #documents: Map<number, DocumentRecord>;
	readonly #versions: Map<number, number>;
	readonly #current: Map<string, number | undefined>;

	private constructor(recordIds: Map<number, RecordTable>, documents: Map<number, DocumentRecord>, versions: Map<number, number>, current: Map<string, number | undefined>) {
		this.#recordIds = recordIds;
		this.#documents = documents;
		this.#versions = versions;
		this.#current = current;
	}

	static async read(sql: Queryable, session: string, batches: readonly (readonly StorageWrite[])[]): Promise<CommitState> {
		const ids = new Set<number>();
		const documentIds = new Set<number>();
		const deltaIds = new Set<number>();
		const addresses = new Map<string, AddressParts>();
		for (const writes of batches) {
			for (const write of writes) {
				const claim = claimOf(write);
				if (claim !== undefined) ids.add(claim.id);
				if (write.type === "document.create" || write.type === "document.copy") {
					documentIds.add(write.record.id);
					addresses.set(addressKey(write.record), addressParts(write.record));
				} else if (write.type === "document.change") {
					documentIds.add(write.id);
					if (write.content.kind === "delta") deltaIds.add(write.id);
				} else if (write.type === "document.retire") {
					documentIds.add(write.id);
				}
			}
		}
		const recordIds = new Map<number, RecordTable>();
		if (ids.size > 0) {
			const found = await sql.query<{ id: string; record_type: RecordTable }>(
				"SELECT id, record_type FROM ph_record_ids WHERE session_id = $1 AND id = ANY($2::bigint[])",
				[session, [...ids]],
			);
			for (const row of found.rows) recordIds.set(Number(row.id), row.record_type);
		}
		const documents = new Map<number, DocumentRecord>();
		if (documentIds.size > 0) {
			const found = await sql.query<{ record: string }>(
				"SELECT record FROM ph_documents WHERE session_id = $1 AND id = ANY($2::bigint[])",
				[session, [...documentIds]],
			);
			for (const row of found.rows) {
				const record = parse<DocumentRecord>(row.record);
				documents.set(record.id, record);
			}
		}
		const versions = new Map<number, number>();
		if (deltaIds.size > 0) {
			const found = await sql.query<{ document_id: string; version: number }>(
				`SELECT DISTINCT ON (document_id) document_id, version FROM ph_revisions
				 WHERE session_id = $1 AND document_id = ANY($2::bigint[]) ORDER BY document_id, seq DESC`,
				[session, [...deltaIds]],
			);
			for (const row of found.rows) versions.set(Number(row.document_id), row.version);
		}
		const current = new Map<string, number | undefined>();
		for (const key of addresses.keys()) current.set(key, undefined);
		if (addresses.size > 0) {
			const parts = [...addresses.values()];
			const found = await sql.query<{ id: string; kind: string; scope_kind: string; owner_id: string; family: number; key_value: string }>(
				`SELECT d.id, d.kind, d.scope_kind, d.owner_id, d.family, d.key_value
				 FROM unnest($2::text[], $3::text[], $4::bigint[], $5::smallint[], $6::text[]) AS a(kind, scope_kind, owner_id, family, key_value)
				 JOIN ph_documents d ON d.session_id = $1 AND d.kind = a.kind AND d.scope_kind = a.scope_kind
					AND d.owner_id = a.owner_id AND d.family = a.family AND d.key_value = a.key_value
				 WHERE d.retired_at IS NULL`,
				[session, parts.map((p) => p.kind), parts.map((p) => p.scopeKind), parts.map((p) => p.ownerId), parts.map((p) => p.family), parts.map((p) => p.keyValue)],
			);
			for (const row of found.rows) {
				current.set(partsKey({ kind: row.kind, scopeKind: row.scope_kind, ownerId: Number(row.owner_id), family: row.family, keyValue: row.key_value }), Number(row.id));
			}
		}
		return new CommitState(recordIds, documents, versions, current);
	}

	/** Durable's own checks of one batch that need no copy source: throws the refusal. */
	check(writes: readonly StorageWrite[], actions: Actions): void {
		const claimed = new Map<number, RecordTable>();
		for (const write of writes) {
			const claim = claimOf(write);
			if (claim === undefined) continue;
			const { id, table } = claim;
			const existing = this.#recordIds.get(id);
			const earlier = claimed.get(id);
			if (table === "conversation" || table === "entry" || table === "document") {
				if (existing !== undefined) throw new Error(`ID ${id} already belongs to ${existing}`);
				if (earlier !== undefined) throw new Error(`ID ${id} is written more than once`);
			} else {
				if (existing !== undefined && existing !== table) throw new Error(`ID ${id} already belongs to ${existing}`);
				if (earlier !== undefined && earlier !== table) throw new Error(`ID ${id} is written as two record types`);
			}
			claimed.set(id, table);
		}
		const liveCounts = new Map<string, number>();
		for (const [id, action] of actions) {
			if (action.copy !== undefined && actions.has(action.copy.id)) throw new Error(`Document copy ${id} source is changed in the copy batch`);
			const existing = this.#documents.get(id);
			if (action.create === undefined && existing === undefined) throw new Error(`Unknown document: ${id}`);
			if (action.create !== undefined && existing !== undefined) throw new Error(`Document ${id} already exists`);
			if (existing?.retiredAt !== undefined) throw new Error(`Document ${id} is retired`);
			if (action.content?.kind === "delta") {
				const previous = this.#versions.get(id);
				if (previous === undefined) throw new Error(`Document ${id} delta has no base`);
				if (previous !== action.content.version) throw new Error(`Document ${id} version transition requires a base`);
			}
			if (action.create === undefined && !action.retire) continue;
			const key = addressKey((action.create ?? existing) as DocumentCreate);
			let live = liveCounts.get(key);
			if (live === undefined) live = this.#current.get(key) === undefined ? 0 : 1;
			if (action.retire && existing !== undefined) live--;
			if (action.create !== undefined && !action.retire) live++;
			liveCounts.set(key, live);
		}
		for (const live of liveCounts.values()) if (live > 1) throw new Error("Document address already has a current incarnation");
	}

	/** Advances the state past an accepted batch stored at `seq`, its copies resolved to their content. */
	apply(writes: readonly StorageWrite[], actions: Actions, seq: number): void {
		for (const write of writes) {
			const claim = claimOf(write);
			if (claim !== undefined) this.#recordIds.set(claim.id, claim.table);
		}
		for (const [id, action] of actions) {
			if (action.create !== undefined) {
				const record = { ...action.create, createdAt: seq, ...(action.retire ? { retiredAt: seq } : {}) } as unknown as DocumentRecord;
				this.#documents.set(id, record);
				if (!action.retire) this.#current.set(addressKey(record), id);
			} else if (action.retire) {
				const record = { ...(this.#documents.get(id) as DocumentRecord), retiredAt: seq } as unknown as DocumentRecord;
				this.#documents.set(id, record);
				const key = addressKey(record);
				if (this.#current.get(key) === id) this.#current.set(key, undefined);
			}
			if (action.content !== undefined) this.#versions.set(id, action.content.version);
		}
	}

	document(id: number): DocumentRecord | undefined {
		return this.#documents.get(id);
	}
}

/**
 * The writes of the accepted batches not yet written, per table, as their net effect: a task or submission written
 * twice is written once, as last written; a current-only document's revisions before its latest base or retirement
 * are dropped, and its stored ones deleted.
 */
class PendingWrites {
	readonly #recordIds = new Map<number, RecordTable>();
	#conversations: ConversationRecord[] = [];
	#entries: { entry: EntryRecord; seq: number }[] = [];
	readonly #tasks = new Map<number, StoredTask>();
	readonly #submissions = new Map<number, SubmissionRecord>();
	readonly #documents = new Map<number, DocumentRecord>();
	readonly #cleared = new Set<number>();
	readonly #revisions = new Map<number, { seq: number; kind: string; version: number; content: string }[]>();

	add(writes: readonly StorageWrite[], actions: Actions, seq: number, state: CommitState): void {
		for (const write of writes) {
			const claim = claimOf(write);
			if (claim !== undefined) this.#recordIds.set(claim.id, claim.table);
			if (write.type === "conversation") this.#conversations.push(write.value);
			else if (write.type === "entry") this.#entries.push({ entry: write.value, seq });
			else if (write.type === "task") this.#tasks.set(write.value.id, write.value);
			else if (write.type === "submission") this.#submissions.set(write.value.id, write.value);
		}
		for (const [id, action] of actions) {
			const record = state.document(id) as DocumentRecord;
			if (action.create !== undefined || action.retire) this.#documents.set(id, record);
			const content = action.content;
			if (content !== undefined) {
				if (content.kind === "base" && isCurrentOnly(record)) this.#clear(id);
				let revisions = this.#revisions.get(id);
				if (revisions === undefined) this.#revisions.set(id, (revisions = []));
				revisions.push({ seq, kind: content.kind, version: content.version, content: JSON.stringify(content.kind === "base" ? content.value : content.ops) });
			}
			if (action.retire && isCurrentOnly(record)) this.#clear(id);
		}
	}

	#clear(id: number): void {
		this.#cleared.add(id);
		this.#revisions.delete(id);
	}

	/** Writes everything pending, one statement per table, and forgets it. */
	async flush(sql: Queryable, session: string): Promise<void> {
		if (this.#recordIds.size > 0) {
			await sql.query(
				`INSERT INTO ph_record_ids (session_id, id, record_type) SELECT $1, * FROM unnest($2::bigint[], $3::text[]) ON CONFLICT DO NOTHING`,
				[session, [...this.#recordIds.keys()], [...this.#recordIds.values()]],
			);
		}
		if (this.#conversations.length > 0) {
			const rows = this.#conversations;
			await sql.query(
				`INSERT INTO ph_conversations (session_id, id, owner_conversation_id, owner_task_id, record)
				 SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::bigint[], $5::text[])`,
				[session, rows.map((r) => r.id), rows.map((r) => r.owner?.conversationId ?? null), rows.map((r) => r.owner?.taskId ?? null), rows.map((r) => JSON.stringify(r))],
			);
		}
		if (this.#entries.length > 0) {
			const rows = this.#entries;
			await sql.query(
				`INSERT INTO ph_entries (session_id, id, conversation_id, head, commit_seq, record)
				 SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::bigint[], $5::bigint[], $6::text[])`,
				[session, rows.map((r) => r.entry.id), rows.map((r) => r.entry.conversationId), rows.map((r) => r.entry.head ?? null), rows.map((r) => r.seq), rows.map((r) => JSON.stringify(r.entry))],
			);
		}
		if (this.#tasks.size > 0) {
			const rows = [...this.#tasks.values()];
			await sql.query(
				`INSERT INTO ph_tasks (session_id, id, conversation_id, kind, status, abort_requested, background, record)
				 SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::text[], $5::text[], $6::boolean[], $7::boolean[], $8::text[])
				 ON CONFLICT (session_id, id) DO UPDATE SET conversation_id = excluded.conversation_id, kind = excluded.kind,
					status = excluded.status, abort_requested = excluded.abort_requested, background = excluded.background, record = excluded.record`,
				[session, rows.map((r) => r.id), rows.map((r) => r.conversationId), rows.map((r) => r.kind), rows.map((r) => r.state.status), rows.map((r) => Boolean(r.abortRequested)), rows.map((r) => Boolean(r.background)), rows.map((r) => JSON.stringify(r))],
			);
		}
		if (this.#submissions.size > 0) {
			const rows = [...this.#submissions.values()];
			await sql.query(
				`INSERT INTO ph_submissions (session_id, id, conversation_id, request_id, status, record)
				 SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::text[], $5::text[], $6::text[])
				 ON CONFLICT (session_id, id) DO UPDATE SET conversation_id = excluded.conversation_id,
					request_id = excluded.request_id, status = excluded.status, record = excluded.record`,
				[session, rows.map((r) => r.id), rows.map((r) => r.conversationId), rows.map((r) => r.requestId ?? null), rows.map((r) => r.status), rows.map((r) => JSON.stringify(r))],
			);
		}
		if (this.#documents.size > 0) {
			const rows = [...this.#documents.values()];
			const parts = rows.map(addressParts);
			await sql.query(
				`INSERT INTO ph_documents (session_id, id, kind, family, key_value, scope_kind, owner_id, created_at, retired_at, record)
				 SELECT $1, * FROM unnest($2::bigint[], $3::text[], $4::smallint[], $5::text[], $6::text[], $7::bigint[], $8::bigint[], $9::bigint[], $10::text[])
				 ON CONFLICT (session_id, id) DO UPDATE SET retired_at = excluded.retired_at, record = excluded.record`,
				[session, rows.map((r) => r.id), parts.map((p) => p.kind), parts.map((p) => p.family), parts.map((p) => p.keyValue), parts.map((p) => p.scopeKind), parts.map((p) => p.ownerId), rows.map((r) => r.createdAt), rows.map((r) => r.retiredAt ?? null), rows.map((r) => JSON.stringify(r))],
			);
		}
		if (this.#cleared.size > 0) {
			await sql.query("DELETE FROM ph_revisions WHERE session_id = $1 AND document_id = ANY($2::bigint[])", [session, [...this.#cleared]]);
		}
		if (this.#revisions.size > 0) {
			const rows = [...this.#revisions].flatMap(([id, revisions]) => revisions.map((revision) => ({ id, ...revision })));
			await sql.query(
				`INSERT INTO ph_revisions (session_id, document_id, seq, kind, version, content)
				 SELECT $1, * FROM unnest($2::bigint[], $3::bigint[], $4::text[], $5::integer[], $6::text[])`,
				[session, rows.map((r) => r.id), rows.map((r) => r.seq), rows.map((r) => r.kind), rows.map((r) => r.version), rows.map((r) => r.content)],
			);
		}
		this.#recordIds.clear();
		this.#conversations = [];
		this.#entries = [];
		this.#tasks.clear();
		this.#submissions.clear();
		this.#documents.clear();
		this.#cleared.clear();
		this.#revisions.clear();
	}
}

/** Resolve a scan's order and position; a cursor continues in the order it was made with. */
function scanStart(requested: unknown, cursor: Cursor | undefined, fallback: "ascending" | "descending") {
	if (requested !== undefined && requested !== "ascending" && requested !== "descending") throw new StorageRequestError(`Invalid scan order: ${String(requested)}`);
	if (cursor === undefined) return { order: (requested ?? fallback) as "ascending" | "descending", after: undefined };
	const { after, order: stored } = cursor as { after?: unknown; order?: unknown };
	if (typeof after !== "number" || !Number.isSafeInteger(after)) throw new StorageRequestError("Invalid storage cursor");
	if (stored !== undefined && stored !== "ascending" && stored !== "descending") throw new StorageRequestError("Invalid storage cursor");
	const order = (stored ?? fallback) as "ascending" | "descending";
	if (requested !== undefined && requested !== order) throw new StorageRequestError(`The cursor continues a ${order} scan; the query asks for ${String(requested)}`);
	return { order, after };
}
const page = <T extends { id: number }>(values: T[], limit: number, order: "ascending" | "descending" = "ascending"): Page<T, Cursor> => {
	const items = values.slice(0, limit);
	if (values.length <= limit) return { items };
	return { items, next: { after: (items.at(-1) as T).id, order } };
};

/** Where `commitWith` marks a commit that carries attached SQL: a document, so the transcript shows nothing of it. */
const AttachedDoc = defineDoc<{ ids: string[] }>({
	kind: "ph.attached",
	version: 1,
	scope: "conversation",
	history: "latest",
	fork: "initial",
	initial: () => ({ ids: [] }),
	checkpointWhen: () => true,
});

/** Anything of Durable that makes a Session commit: a conversation, a Harness, a tool's `api`, a task's runtime. */
export type Committer = {
	commit<U>(change: (tx: Tx) => U | Promise<U>, context: Context, options?: CommitOptions): Promise<U>;
};
/** Has `run` make SQL writes in the transaction of the commit it is given in; `stored` is told once that is in the database. */
export type Also = (run: (sql: PoolClient) => Promise<void>, stored?: () => void) => void;

/**
 * A Session commit of `through` that carries the app's own SQL: what `change` hands to `also` runs in the Postgres
 * transaction the commit is written in, after the commit's records. Both land or neither does. `run` should carry
 * what to write, not read and decide: nothing is locked until the commit is written.
 */
export async function commitWith<T>(storage: PgStorage, through: Committer, change: (tx: Tx, also: Also) => T | Promise<T>, context: Context, options?: CommitOptions): Promise<T> {
	const ids: string[] = [];
	try {
		const value = await through.commit(async (tx) => {
			const result = await change(tx, (run, stored) => void ids.push(storage.attach(run, stored)));
			if (ids.length > 0) (await tx.doc(AttachedDoc, ROOT_CONVERSATION_ID)).ids = [...ids];
			return result;
		}, context, options);
		if (ids.some((id) => storage.detach(id))) throw new Error("A commit was stored without the SQL attached to it");
		return value;
	} finally {
		for (const id of ids) storage.detach(id);
	}
}

type Effect = { readonly client: PoolClient; used: boolean };
/** SQL that goes into the transaction of the commit carrying its marker entry. */
type Attached = { run(sql: PoolClient): Promise<void>; stored?(): void };

export interface PgStorageOptions {
	/** The claim on the session's `ph_sessions` row this storage is opened under: a commit is refused once it is taken again. */
	readonly epoch?: number;
	/** Told of the model of each answer once it is stored. */
	readonly onAnswer?: (provider: string, model: string) => void;
}

/**
 * One Pi Durable session in Postgres tables. Nothing is held in memory: every read is a query, and a commit is one
 * transaction that checks its batches against the stored state and writes them, a statement per table.
 *
 * One writer at a time, enforced twice. A commit locks the session's `ph_meta` row and is refused if another
 * process committed since this storage last did; with `epoch`, the claim on the session's `ph_sessions` row it was
 * opened under, it is also refused once someone claimed the session again, even before they wrote anything. Both
 * reject with `StorageFenced`, and the storage refuses everything from then on: open the session again to continue.
 */
export class PgStorage implements Storage {
	readonly sessionId: string;
	readonly #pool: Pool;
	readonly #options: PgStorageOptions;
	#nextId: number;
	#lastSeq: number;
	#closed = false;
	#dead: Error | undefined;
	/** Commits run one at a time, in call order. */
	#queue: Promise<unknown> = Promise.resolve();
	readonly #effects = new Map<string, Effect>();
	readonly #attached = new Map<string, Attached>();

	private constructor(pool: Pool, sessionId: string, options: PgStorageOptions, nextId: number, nextSeq: number) {
		this.#pool = pool;
		this.sessionId = sessionId;
		this.#options = options;
		this.#nextId = nextId;
		this.#lastSeq = nextSeq - 1;
	}

	/** Open `sessionId`; one nobody wrote yet opens empty. Claim the session first and pass the claim's `epoch`. */
	static async open(pool: Pool, sessionId: string, options: PgStorageOptions = {}): Promise<PgStorage> {
		const meta = await pool.query<{ next_id: string; next_seq: string }>(
			`INSERT INTO ph_meta (session_id) VALUES ($1) ON CONFLICT (session_id) DO UPDATE SET session_id = excluded.session_id
			 RETURNING next_id, next_seq`,
			[sessionId],
		);
		const row = meta.rows[0] as { next_id: string; next_seq: string };
		return new PgStorage(pool, sessionId, options, Number(row.next_id), Number(row.next_seq));
	}

	/** Open `sessionId` to read it: nothing is written, not even for a session that does not exist, which reads as empty. */
	static async view(pool: Pool, sessionId: string): Promise<PgStorage> {
		const meta = await pool.query<{ next_id: string; next_seq: string }>("SELECT next_id, next_seq FROM ph_meta WHERE session_id = $1", [sessionId]);
		const row = meta.rows[0];
		return new PgStorage(pool, sessionId, {}, Number(row?.next_id ?? 2), Number(row?.next_seq ?? 1));
	}

	/** Remove everything stored for `sessionId` in the tables. Its journal, claim and effects are left. */
	static async erase(pool: Pool, sessionId: string): Promise<void> {
		const client = await pool.connect();
		try {
			await client.query("BEGIN");
			for (const table of ["ph_meta", "ph_record_ids", "ph_conversations", "ph_entries", "ph_tasks", "ph_submissions", "ph_documents", "ph_revisions"]) {
				await client.query(`DELETE FROM ${table} WHERE session_id = $1`, [sessionId]);
			}
			await client.query("COMMIT");
		} catch (error) {
			await client.query("ROLLBACK").catch(() => {});
			throw error;
		} finally {
			client.release();
		}
	}

	/** Whether anything was ever committed to `sessionId`'s tables. */
	static async holds(pool: Pool, sessionId: string): Promise<boolean> {
		const meta = await pool.query("SELECT 1 FROM ph_meta WHERE session_id = $1 AND next_seq > 1", [sessionId]);
		return meta.rowCount !== 0;
	}

	/** The seq of the newest commit this storage made or found, 0 for none. */
	get lastSeq(): number {
		return this.#lastSeq;
	}

	#assertOpen(): void {
		if (this.#closed) throw new Error("PgStorage is closed");
		if (this.#dead !== undefined) throw this.#dead;
	}

	commit(batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void, _context: Context): Promise<CommitResult> {
		return this.#commit(batches, receive, undefined);
	}

	/** For imports: store `batches` at the given seqs, which must increase and lie past everything stored. */
	commitAt(batches: readonly (readonly StorageWrite[])[], seqs: readonly number[]): Promise<CommitResult> {
		return this.#commit(batches, () => {}, seqs);
	}

	#commit(batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void, forced: readonly number[] | undefined): Promise<CommitResult> {
		this.#assertOpen();
		const run = this.#queue.then(() => this.#commitNow(batches, receive, forced));
		this.#queue = run.catch(() => {});
		return run;
	}

	/**
	 * A `transact` effect owns the transaction its batch is written in, so a call that carries two of them is written
	 * as two: up to and with the first effect's batch, then the rest.
	 */
	async #commitNow(batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void, forced: readonly number[] | undefined): Promise<CommitResult> {
		if (this.#effects.size > 1) {
			const first = batches.findIndex((writes) => this.#effectOf([writes]) !== undefined);
			const split = first + 1;
			if (first >= 0 && split < batches.length && this.#effectOf(batches.slice(split)) !== undefined) {
				const head = await this.#commitOnce(batches.slice(0, split), receive, forced?.slice(0, split));
				if (head.kind !== "stored") return head;
				const tail = await this.#commitNow(batches.slice(split), (index, seq) => receive(index + split, seq), forced?.slice(split));
				return { ...tail, stored: head.stored + tail.stored } as CommitResult;
			}
		}
		return this.#commitOnce(batches, receive, forced);
	}

	async #commitOnce(batches: readonly (readonly StorageWrite[])[], receive: (index: number, seq: Seq) => void, forced: readonly number[] | undefined): Promise<CommitResult> {
		this.#assertOpen();
		const attached: Attached[] = [];
		const session = this.sessionId;
		const effect = this.#effectOf(batches);
		const client = effect?.client ?? (await this.#pool.connect());
		const seqs: number[] = [];
		let refused: unknown;
		let refusedSet = false;
		let candidate = this.#nextId;
		try {
			if (effect === undefined) await client.query("BEGIN");
			else effect.used = true;
			// The row lock orders this commit against every other writer of the session, and against a new claim.
			const meta = await client.query<{ next_id: string; next_seq: string }>("SELECT next_id, next_seq FROM ph_meta WHERE session_id = $1 FOR UPDATE", [session]);
			// Deleted while this storage held it.
			if (meta.rows[0] === undefined) throw new StorageFenced(session);
			if (this.#options.epoch !== undefined) {
				const held = await client.query("SELECT 1 FROM ph_sessions WHERE session_id = $1 AND epoch = $2 FOR SHARE", [session, this.#options.epoch]);
				if (held.rowCount === 0) throw new StorageFenced(session);
			}
			let next = Number(meta.rows[0].next_seq);
			// Someone else committed since this storage last did: what its Session holds in memory is stale.
			if (next - 1 !== this.#lastSeq) throw new StorageFenced(session);
			const state = await CommitState.read(client, session, batches);
			const pending = new PendingWrites();
			for (const [index, writes] of batches.entries()) {
				let actions: Actions;
				try {
					actions = prepareDocumentActions(writes);
					state.check(writes, actions);
					if ([...actions.values()].some((action) => action.copy !== undefined)) {
						// A copy reads its source as the batches before it left it, so those are written first.
						await pending.flush(client, session);
						await this.#resolveCopies(client, actions);
					}
				} catch (error) {
					if (error instanceof DatabaseFailure) throw error.cause;
					refused = error;
					refusedSet = true;
					break;
				}
				let seq = next;
				if (forced !== undefined) {
					seq = forced[index] as number;
					if (!Number.isSafeInteger(seq) || seq < next) throw new Error(`Commit sequence ${seq} does not strictly increase`);
				}
				next = seq + 1;
				state.apply(writes, actions, seq);
				pending.add(writes, actions, seq, state);
				seqs.push(seq);
				attached.push(...this.#attachedOf(writes));
				for (const write of writes) {
					const id = claimOf(write)?.id;
					if (id !== undefined) candidate = Math.max(candidate, id + 1);
				}
			}
			await pending.flush(client, session);
			for (const each of attached) await each.run(client as PoolClient);
			const spent = batches.slice(0, seqs.length).flat().some((write) => {
				const id = write.type === "document.change" ? write.id : write.type === "document.create" || write.type === "document.copy" ? write.record.id : undefined;
				return id !== undefined && state.document(id)?.kind === "pi.usage";
			});
			if (spent) await recordSpend(client as PoolClient, session);
			if (seqs.length > 0) {
				await client.query("UPDATE ph_meta SET next_id = $2, next_seq = $3 WHERE session_id = $1", [session, Math.max(Number(meta.rows[0].next_id), candidate), next]);
				// What a `JournalFeed` on any server hears; delivered when the transaction commits.
				await client.query("SELECT pg_notify($1, $2)", [JOURNAL_CHANNEL, `${session}:${seqs.at(-1)}`]);
			}
			await client.query("COMMIT");
		} catch (error) {
			await client.query("ROLLBACK").catch(() => {});
			// Fenced: the session belongs to another process, so this storage is over. Anything else left nothing behind.
			if (error instanceof StorageFenced) this.#dead = error;
			throw error;
		} finally {
			if (effect === undefined) client.release();
		}
		this.#nextId = Math.max(this.#nextId, candidate);
		if (seqs.length > 0) this.#lastSeq = seqs.at(-1) as number;
		for (const each of attached) each.stored?.();
		for (const [index, seq] of seqs.entries()) receive(index, seq as Seq);
		if (this.#options.onAnswer !== undefined) {
			for (const write of batches.slice(0, seqs.length).flat()) {
				const by = write.type === "entry" ? answeredBy(write.value.model?.[0]) : undefined;
				if (by !== undefined) this.#options.onAnswer(by.provider, by.model);
			}
		}
		return (refusedSet ? { kind: "refused", stored: seqs.length, refused } : { kind: "stored", stored: seqs.length }) as CommitResult;
	}

	/** Resolve each copy to a base of its source's state before this batch. A refusal throws as itself, a failed query as `DatabaseFailure`. */
	async #resolveCopies(sql: Queryable, actions: Actions): Promise<void> {
		for (const [id, action] of actions) {
			if (action.copy === undefined) continue;
			let stored: StoredDocument | undefined;
			try {
				stored = await this.#materialize(sql, action.copy.id, action.copy.at, true);
				if (stored === undefined) throw new Error(`Fork source document ${action.copy.id} cannot be read`);
				const create = action.create as DocumentCreate;
				const source = stored.record as DocumentRecord & { history?: string; fork?: string; key?: string };
				const made = create as DocumentCreate & { history?: string; fork?: string; key?: string };
				if (source.scope.kind !== "conversation" || made.scope.kind !== "conversation" || source.kind !== made.kind || source.key !== made.key || source.history !== made.history || source.fork !== made.fork) {
					throw new Error(`Fork source document ${action.copy.id} does not match the copied record`);
				}
			} catch (error) {
				if (error instanceof DatabaseFailure) throw error;
				throw new Error(`Document copy ${id} was rejected`, { cause: error });
			}
			action.content = { kind: "base", version: stored.version, value: stored.value } as DocumentContent;
		}
	}

	/**
	 * Have `run` make SQL writes inside the transaction of a Session commit, so they land with it or not at all. Call
	 * this in the commit's callback and append an entry of kind `EFFECT_KIND` with `data.id` set to the id returned:
	 * the storage runs `run` on its own connection when it writes that commit, after the commit's records, and an
	 * error from it fails the commit. Nothing is held open meanwhile, so `run` should carry what to write, not read
	 * and decide. `stored` is called once the commit is in the database, before the Session hears of it, so what it
	 * updates is never behind the Session. `detach` the id if the callback ends without committing.
	 */
	attach(run: (sql: PoolClient) => Promise<void>, stored?: () => void): string {
		const id = randomUUID();
		this.#attached.set(id, { run, ...(stored ? { stored } : {}) });
		return id;
	}

	/**
	 * Forget an `attach` whose commit was not made. One that already ran is not undone: its commit stands. Returns
	 * whether it was still waiting for its commit.
	 */
	detach(id: string): boolean {
		return this.#attached.delete(id);
	}

	/** The attached writes that `writes` carries the markers of, in order. */
	#attachedOf(writes: readonly StorageWrite[]): Attached[] {
		if (this.#attached.size === 0) return [];
		const runs: Attached[] = [];
		const take = (id: string) => {
			const run = this.#attached.get(id);
			if (run === undefined) return;
			this.#attached.delete(id);
			runs.push(run);
		};
		for (const write of writes) {
			if (write.type === "entry" && write.value.kind === EFFECT_KIND) take((write.value.data as { id?: string } | undefined)?.id ?? "");
			// `commitWith`'s marker. A change names its document by number only, so it is known by the IDs in it.
			else if (write.type === "document.create" || write.type === "document.change") {
				const text = JSON.stringify(write.content);
				if (text.length < 4000) for (const id of [...this.#attached.keys()]) if (text.includes(id)) take(id);
			}
		}
		return runs;
	}

	#effectOf(batches: readonly (readonly StorageWrite[])[]): Effect | undefined {
		if (this.#effects.size === 0) return undefined;
		for (const writes of batches) {
			for (const write of writes) {
				if (write.type !== "entry" || write.value.kind !== EFFECT_KIND) continue;
				const effect = this.#effects.get((write.value.data as { id?: string } | undefined)?.id ?? "");
				if (effect !== undefined) return effect;
			}
		}
		return undefined;
	}

	/**
	 * Change the app's own tables and this session in one Postgres transaction: `run` makes the app's writes on the
	 * connection it is given, then `commit` makes a Session commit that appends an entry of kind `EFFECT_KIND` with
	 * `data.id` set to the id it is given; that commit is written on the same connection and commits it. Both land or
	 * neither does. `key` names the effect within the session: one that already landed is not run again
	 * (`{ applied: false }`). An error from `run` rolls back and is the caller's; the session is untouched.
	 */
	async transact<T>(key: string, run: (sql: PoolClient) => Promise<T>, commit: (effectId: string) => Promise<unknown>): Promise<{ applied: true; value: T } | { applied: false }> {
		this.#assertOpen();
		const client = await this.#pool.connect();
		const id = randomUUID();
		const effect: Effect = { client, used: false };
		let finished = false;
		try {
			await client.query("BEGIN");
			const fresh = await client.query("INSERT INTO ph_effects (session_id, key) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING 1", [this.sessionId, key]);
			if (fresh.rowCount === 0) {
				await client.query("ROLLBACK");
				finished = true;
				return { applied: false };
			}
			const value = await run(client);
			this.#effects.set(id, effect);
			await commit(id);
			// The commit that carried the entry committed or rolled back this connection's transaction.
			finished = effect.used;
			if (!effect.used) throw new Error(`The commit of effect ${key} did not append its ${EFFECT_KIND} entry`);
			return { applied: true, value };
		} catch (error) {
			if (!finished) await client.query("ROLLBACK").catch(() => {});
			throw error;
		} finally {
			this.#effects.delete(id);
			client.release();
		}
	}

	async mintId<I extends Id<string>>(): Promise<I> {
		this.#assertOpen();
		if (!Number.isSafeInteger(this.#nextId)) throw new Error("ID space is exhausted");
		return this.#nextId++ as unknown as I;
	}

	async #one<T>(text: string, values: unknown[]): Promise<T | undefined> {
		this.#assertOpen();
		const found = await this.#pool.query<{ record: string }>(text, values);
		return found.rows[0] === undefined ? undefined : parse<T>(found.rows[0].record);
	}

	async #many<T>(text: string, values: unknown[]): Promise<T[]> {
		this.#assertOpen();
		const found = await this.#pool.query<{ record: string }>(text, values);
		return found.rows.map((row) => parse<T>(row.record));
	}

	#scan<T extends { id: number }>(table: string, query: { order?: unknown }, cursor: Cursor | undefined, limit: number, filters: [string, unknown][]): Promise<Page<T, Cursor>> {
		this.#assertOpen();
		const start = scanStart(query.order, cursor, "ascending");
		const ascending = start.order === "ascending";
		const values: unknown[] = [this.sessionId, start.after ?? (ascending ? -1 : MAX)];
		const clauses = ["session_id = $1", ascending ? "id > $2" : "id < $2"];
		for (const [clause, value] of filters) {
			if (value === undefined) continue;
			values.push(value);
			clauses.push(clause.replace("?", `$${values.length}`));
		}
		values.push(limit + 1);
		return this.#many<T>(`SELECT record FROM ${table} WHERE ${clauses.join(" AND ")} ORDER BY id ${ascending ? "ASC" : "DESC"} LIMIT $${values.length}`, values).then((rows) => page(rows, limit, start.order));
	}

	conversation(id: ConversationId, _context: Context): Promise<ConversationRecord | undefined> {
		return this.#one("SELECT record FROM ph_conversations WHERE session_id = $1 AND id = $2", [this.sessionId, id]);
	}

	async scanConversations(query: ConversationQuery, limit: number, cursor: Cursor | undefined, _context: Context): Promise<Page<ConversationRecord, Cursor>> {
		return this.#scan("ph_conversations", query, cursor, limit, [
			["owner_conversation_id = ?", query.ownerConversationId],
			["owner_task_id = ?", query.ownerTaskId],
		]);
	}

	async entry(idOrConversationId: number, idOrContext: unknown, context?: Context): Promise<{ readonly entry: EntryRecord; readonly commitSeq: Seq } | undefined> {
		this.#assertOpen();
		const id = context === undefined ? idOrConversationId : typeof idOrContext === "number" ? idOrContext : undefined;
		if (id === undefined) throw new StorageRequestError("Storage.entry() requires an entry ID");
		let conversation: ConversationRecord | undefined;
		if (context !== undefined) {
			conversation = await this.#conversation(idOrConversationId);
			if (conversation === undefined) throw new StorageRequestError(`Unknown conversation: ${idOrConversationId}`);
		}
		const found = await this.#pool.query<{ record: string; commit_seq: string }>("SELECT record, commit_seq FROM ph_entries WHERE session_id = $1 AND id = $2", [this.sessionId, id]);
		const row = found.rows[0];
		if (row === undefined) return undefined;
		const entry = parse<EntryRecord>(row.record);
		if (conversation !== undefined) {
			let upper = Number.POSITIVE_INFINITY;
			while (conversation.id !== entry.conversationId) {
				if (conversation.parent === undefined) return undefined;
				upper = Math.min(upper, conversation.parent.at);
				conversation = (await this.#conversation(conversation.parent.conversationId)) as ConversationRecord;
			}
			if (entry.id > upper) return undefined;
		}
		return { entry, commitSeq: Number(row.commit_seq) as Seq };
	}

	#conversation(id: number): Promise<ConversationRecord | undefined> {
		return this.#one("SELECT record FROM ph_conversations WHERE session_id = $1 AND id = $2", [this.sessionId, id]);
	}

	async findLatestHeadMarker(conversationId: ConversationId, atOrBeforeEntryId: EntryId | undefined, _context: Context): Promise<(EntryRecord & { readonly head: EntryId }) | undefined> {
		let conversation = await this.#conversation(conversationId);
		if (conversation === undefined) throw new StorageRequestError(`Unknown conversation: ${conversationId}`);
		let upper: number | undefined = atOrBeforeEntryId;
		for (;;) {
			const row = await this.#one<EntryRecord & { readonly head: EntryId }>(
				"SELECT record FROM ph_entries WHERE session_id = $1 AND conversation_id = $2 AND head IS NOT NULL AND id <= $3 ORDER BY id DESC LIMIT 1",
				[this.sessionId, conversation.id, upper ?? MAX],
			);
			if (row !== undefined) return row;
			if (conversation.parent === undefined) return undefined;
			upper = upper === undefined ? conversation.parent.at : Math.min(upper, conversation.parent.at);
			conversation = (await this.#conversation(conversation.parent.conversationId)) as ConversationRecord;
		}
	}

	async scanEntries(query: EntryQuery, limit: number, cursor: Cursor | undefined, _context: Context): Promise<Page<EntryRecord, Cursor>> {
		this.#assertOpen();
		const { order, after } = scanStart(query.order, cursor, "descending");
		let conversation = await this.#conversation(query.conversationId);
		if (conversation === undefined) throw new StorageRequestError(`Unknown conversation: ${query.conversationId}`);
		const segment = (conversationId: number, lower: number | undefined, upper: number | undefined, direction: "ASC" | "DESC", count: number) =>
			this.#many<EntryRecord>(
				`SELECT record FROM ph_entries WHERE session_id = $1 AND conversation_id = $2 AND id >= $3 AND id <= $4 ORDER BY id ${direction} LIMIT $5`,
				[this.sessionId, conversationId, lower ?? -1, upper ?? MAX, count],
			);
		const values: EntryRecord[] = [];
		if (order === "descending") {
			let upper: number | undefined = query.maxEntryId;
			if (after !== undefined) upper = Math.min(upper ?? MAX, after - 1);
			for (;;) {
				values.push(...(await segment(conversation.id, query.minEntryId, upper, "DESC", limit + 1 - values.length)));
				if (values.length > limit || conversation.parent === undefined) break;
				upper = upper === undefined ? conversation.parent.at : Math.min(upper, conversation.parent.at);
				if (query.minEntryId !== undefined && upper < query.minEntryId) break;
				conversation = (await this.#conversation(conversation.parent.conversationId)) as ConversationRecord;
			}
			return page(values, limit, "descending");
		}
		// Oldest first: the fork chain's segments from the root conversation forward, each up to its fork point.
		const segments: { conversationId: number; upper: number | undefined }[] = [];
		let upper: number | undefined = query.maxEntryId;
		for (;;) {
			segments.push({ conversationId: conversation.id, upper });
			if (conversation.parent === undefined) break;
			upper = upper === undefined ? conversation.parent.at : Math.min(upper, conversation.parent.at);
			if (query.minEntryId !== undefined && upper < query.minEntryId) break;
			conversation = (await this.#conversation(conversation.parent.conversationId)) as ConversationRecord;
		}
		let lower: number | undefined = query.minEntryId;
		if (after !== undefined) lower = Math.max(lower ?? after + 1, after + 1);
		for (const part of segments.reverse()) {
			values.push(...(await segment(part.conversationId, lower, part.upper, "ASC", limit + 1 - values.length)));
			if (values.length > limit) break;
		}
		return page(values, limit, "ascending");
	}

	task(id: TaskId, _context: Context): Promise<StoredTask | undefined> {
		return this.#one("SELECT record FROM ph_tasks WHERE session_id = $1 AND id = $2", [this.sessionId, id]);
	}

	async scanTasks(query: TaskQuery, limit: number, cursor: Cursor | undefined, _context: Context): Promise<Page<StoredTask, Cursor>> {
		return this.#scan("ph_tasks", query, cursor, limit, [
			["conversation_id = ?", query.conversationId],
			["kind = ?", query.kind],
			["status = ?", query.status],
			["abort_requested = ?", query.abortRequested],
			["background = ?", query.background],
		]);
	}

	submission(id: SubmissionId, _context: Context): Promise<SubmissionRecord | undefined> {
		return this.#one("SELECT record FROM ph_submissions WHERE session_id = $1 AND id = $2", [this.sessionId, id]);
	}

	async scanSubmissions(query: SubmissionQuery, limit: number, cursor: Cursor | undefined, _context: Context): Promise<Page<SubmissionRecord, Cursor>> {
		return this.#scan("ph_submissions", query, cursor, limit, [
			["conversation_id = ?", query.conversationId],
			["status = ?", query.status],
		]);
	}

	submissionByRequest(conversationId: ConversationId, requestId: string, _context: Context): Promise<SubmissionRecord | undefined> {
		return this.#one("SELECT record FROM ph_submissions WHERE session_id = $1 AND conversation_id = $2 AND request_id = $3 LIMIT 1", [this.sessionId, conversationId, requestId]);
	}

	findDocument(address: DocumentAddress, at: DocumentPoint, _context: Context): Promise<DocumentRecord | undefined> {
		const parts = addressParts(address);
		const values: unknown[] = [this.sessionId, parts.kind, parts.scopeKind, parts.ownerId, parts.family, parts.keyValue];
		if (at !== "current") values.push(at);
		return this.#one(
			`SELECT record FROM ph_documents WHERE session_id = $1 AND kind = $2 AND scope_kind = $3 AND owner_id = $4 AND family = $5 AND key_value = $6
			 AND ${at === "current" ? "retired_at IS NULL" : "created_at <= $7 AND (retired_at IS NULL OR retired_at > $7)"} ORDER BY created_at DESC LIMIT 1`,
			values,
		);
	}

	async document(id: DocumentId, at: DocumentPoint, _context: Context): Promise<StoredDocument | undefined> {
		this.#assertOpen();
		return this.#materialize(this.#pool, id, at, false);
	}

	/** A document's value at `at`: its record, newest base and the deltas after it, read by one statement so they agree. */
	async #materialize(sql: Queryable, id: number, at: DocumentPoint, wrap: boolean): Promise<StoredDocument | undefined> {
		const upper = at === "current" ? MAX : at;
		const found = await sql
			.query<{ part: string; seq: string; kind: string | null; version: number; content: string }>(
				`WITH base AS (
					SELECT seq, version, content FROM ph_revisions
					WHERE session_id = $1 AND document_id = $2 AND kind = 'base' AND seq <= $3 ORDER BY seq DESC LIMIT 1
				)
				SELECT 'a' AS part, 0::bigint AS seq, NULL::text AS kind, 0 AS version, record AS content FROM ph_documents WHERE session_id = $1 AND id = $2
				UNION ALL SELECT 'b', seq, 'base', version, content FROM base
				UNION ALL SELECT 'c', r.seq, r.kind, r.version, r.content FROM ph_revisions r, base
					WHERE r.session_id = $1 AND r.document_id = $2 AND r.seq > base.seq AND r.seq <= $3
				ORDER BY part, seq`,
				[this.sessionId, id, upper],
			)
			.catch((error) => {
				throw wrap ? new DatabaseFailure(error) : error;
			});
		const rows = found.rows;
		if (rows[0]?.part !== "a") return undefined;
		const record = parse<DocumentRecord>(rows[0].content);
		if (at !== "current" && isCurrentOnly(record)) throw new StorageRequestError(`Document ${id} does not retain historical content`);
		if (!isAliveAt(record, at)) return undefined;
		const base = rows[1];
		if (base?.part !== "b") throw new Error(`Document ${id} is missing a required base`);
		let value = parse<JsonValue>(base.content);
		const tail = rows.slice(2);
		for (const revision of tail) {
			if (revision.kind !== "delta" || revision.version !== base.version) throw new Error(`Document ${id} crosses a stored version boundary without a base`);
			value = apply(value as never, parse(revision.content)) as JsonValue;
		}
		return { record, version: base.version, value, deltasSinceBase: tail.length } as unknown as StoredDocument;
	}

	async scanDocuments(query: DocumentQuery, limit: number, cursor: Cursor | undefined, _context: Context): Promise<Page<DocumentRecord, Cursor>> {
		this.#assertOpen();
		const after = (cursor as { after?: unknown } | undefined)?.after;
		if (after !== undefined && (typeof after !== "number" || !Number.isSafeInteger(after))) throw new StorageRequestError("Invalid storage cursor");
		const scope = scopeColumns(query.scope);
		const values: unknown[] = [this.sessionId, scope.scopeKind, scope.ownerId, after ?? -1];
		const clauses = ["session_id = $1", "scope_kind = $2", "owner_id = $3", "id > $4"];
		if (query.kind !== undefined) {
			values.push(query.kind);
			clauses.push(`kind = $${values.length}`);
		}
		if (query.at === "current") clauses.push("retired_at IS NULL");
		else {
			values.push(query.at);
			clauses.push(`created_at <= $${values.length}`, `(retired_at IS NULL OR retired_at > $${values.length})`);
		}
		values.push(limit + 1);
		return page(await this.#many<DocumentRecord>(`SELECT record FROM ph_documents WHERE ${clauses.join(" AND ")} ORDER BY id LIMIT $${values.length}`, values), limit);
	}

	/** Closes this view of the session, after the commit in flight. The pool is the caller's. */
	async close(_context: Context): Promise<void> {
		this.#closed = true;
		await this.#queue;
	}
}

/** A query that failed while a batch was being checked: the call's failure, not the batch's refusal. */
class DatabaseFailure extends Error {
	override readonly cause: unknown;
	constructor(cause: unknown) {
		super("The database failed");
		this.cause = cause;
	}
}
