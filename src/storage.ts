import type { Context } from "@earendil-works/chord/context";
import { MemoryStorage } from "@earendil-works/pi-durable";
import type { CommitResult, Seq, Storage, StorageWrite } from "@earendil-works/pi-durable";
import { randomUUID } from "node:crypto";
import type { Pool, PoolClient } from "pg";
import { BLOBS_SCHEMA } from "./blobs.ts";
import { TABLES_SCHEMA } from "./tables-schema.ts";
import { settleTask } from "./tasks.ts";

/**
 * Another process committed to this session after this one opened it. Nothing of the refused commit is stored, and the
 * storage refuses everything from here on: the session belongs to the other process. Open it again to continue.
 */
export class StorageFenced extends Error {
	readonly sessionId: string;
	constructor(sessionId: string) {
		super(`Session ${sessionId} was taken over by another writer`);
		this.name = "StorageFenced";
		this.sessionId = sessionId;
	}
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS ph_journal (
	session_id text NOT NULL,
	seq bigint NOT NULL,
	writes text NOT NULL,
	at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (session_id, seq)
);
CREATE TABLE IF NOT EXISTS ph_sessions (
	session_id text PRIMARY KEY,
	agent text NOT NULL,
	owner text,
	epoch bigint NOT NULL DEFAULT 0,
	lease_until timestamptz,
	active boolean NOT NULL DEFAULT false,
	wake_at timestamptz
);
CREATE TABLE IF NOT EXISTS ph_calls (
	id bigserial PRIMARY KEY,
	session_id text NOT NULL,
	request_id text NOT NULL,
	kind text NOT NULL,
	input text NOT NULL,
	status text NOT NULL DEFAULT 'pending',
	result text,
	UNIQUE (session_id, request_id)
);
CREATE TABLE IF NOT EXISTS ph_effects (
	session_id text NOT NULL,
	key text NOT NULL,
	at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (session_id, key)
);
CREATE TABLE IF NOT EXISTS ph_schedules (
	id text PRIMARY KEY,
	spec text NOT NULL,
	next_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS ph_schedules_due ON ph_schedules (next_at);
CREATE INDEX IF NOT EXISTS ph_calls_pending ON ph_calls (session_id, id) WHERE status = 'pending';
`;

/** The kind of the entry that ties a Session commit to an effect's transaction (`PgJournalStorage.transact`). */
export const EFFECT_KIND = "ph.effect";
type Effect = { readonly client: PoolClient; committed: boolean };

/**
 * The schema's history. A step is run once, in order, and never changed after it shipped: a change to the tables is
 * a new step. Step 1 is the tables as they were before steps were counted, written so that a database that already
 * has them passes through it untouched.
 */
const MIGRATIONS: readonly string[] = [
	SCHEMA + BLOBS_SCHEMA + TABLES_SCHEMA,
	// When a call was stored: what finished calls are removed by.
	"ALTER TABLE ph_calls ADD COLUMN IF NOT EXISTS at timestamptz NOT NULL DEFAULT now()",
	// What a feed reads after each commit: the entries and document changes since the last one it told of.
	`CREATE INDEX IF NOT EXISTS ph_entries_commit ON ph_entries (session_id, commit_seq);
	 CREATE INDEX IF NOT EXISTS ph_revisions_seq ON ph_revisions (session_id, seq);`,
	// Tasks a session waits for: another agent's work, an approval, or a job done elsewhere.
	`CREATE TABLE IF NOT EXISTS ph_work (
		id text PRIMARY KEY,
		session_id text,
		kind text NOT NULL,
		agent text,
		label text NOT NULL,
		input text NOT NULL,
		waiter bigint,
		key text,
		notify text,
		depth integer NOT NULL,
		status text NOT NULL DEFAULT 'working',
		outcome text,
		at timestamptz NOT NULL DEFAULT now(),
		settled_at timestamptz
	 );
	 CREATE INDEX IF NOT EXISTS ph_work_session ON ph_work (session_id);
	 CREATE INDEX IF NOT EXISTS ph_work_working ON ph_work (kind, at) WHERE status = 'working';`,
	// Whose a task is, and what the app keeps with it.
	"ALTER TABLE ph_work ADD COLUMN IF NOT EXISTS owner text, ADD COLUMN IF NOT EXISTS meta text",
	// The session an agent's task runs in: one made for it, with its id, or an earlier task's that it follows up on.
	`ALTER TABLE ph_work ADD COLUMN IF NOT EXISTS runs_in text;
	 UPDATE ph_work SET runs_in = id WHERE agent IS NOT NULL AND runs_in IS NULL;
	 CREATE INDEX IF NOT EXISTS ph_work_runs_in ON ph_work (runs_in);`,
	// Tasks of which only so many run at once: the others are held until one ends.
	`ALTER TABLE ph_work ADD COLUMN IF NOT EXISTS group_id text, ADD COLUMN IF NOT EXISTS at_once integer, ADD COLUMN IF NOT EXISTS held boolean NOT NULL DEFAULT false;
	 CREATE INDEX IF NOT EXISTS ph_work_group ON ph_work (group_id) WHERE group_id IS NOT NULL;
	 CREATE INDEX IF NOT EXISTS ph_work_held ON ph_work (group_id) WHERE held AND status = 'working';`,
	// The sessions people chat with through the chat endpoint: whose each is, and what its list shows.
	`CREATE TABLE IF NOT EXISTS ph_chats (
		session_id text PRIMARY KEY,
		owner text NOT NULL,
		agent text NOT NULL,
		title text NOT NULL,
		created_at timestamptz NOT NULL DEFAULT now(),
		updated_at timestamptz NOT NULL DEFAULT now()
	 );
	 CREATE INDEX IF NOT EXISTS ph_chats_owner ON ph_chats (owner, updated_at DESC, session_id DESC);`,
	// How much context each model takes, for servers that show it and do not run its agents.
	`CREATE TABLE IF NOT EXISTS ph_models (
		provider text NOT NULL,
		model text NOT NULL,
		context_window bigint NOT NULL,
		PRIMARY KEY (provider, model)
	 );`,
];

/** The tables of pi-harbor up to 0.6, which were named after what it was called before: pi-world. */
const PW_TABLES = ["journal", "sessions", "calls", "effects", "schedules", "blobs", "meta", "record_ids", "conversations", "entries", "tasks", "submissions", "documents", "revisions", "work", "chats", "schema"];
/** Where the names pi-harbor gives things are inside stored JSON. */
const PW_JSON = [["entries", "record"], ["tasks", "record"], ["submissions", "record"], ["documents", "record"], ["revisions", "content"], ["calls", "input"], ["calls", "result"]] as const;

/**
 * Give a database made by pi-harbor up to 0.6 the names it has since: `ph_` for `pw_`, and `ph.` for `pw.` in what is
 * stored, so that work under way goes on. What is left of the old names is a `pw_schema` that the old code refuses:
 * otherwise an old server would make itself new, empty tables beside these.
 */
async function renameFromPw(client: PoolClient): Promise<void> {
	const found = await client.query<{ old: boolean }>("SELECT to_regclass('pw_sessions') IS NOT NULL AND to_regclass('ph_sessions') IS NULL AS old");
	if (found.rows[0]?.old !== true) return;
	for (const table of PW_TABLES) await client.query(`ALTER TABLE IF EXISTS pw_${table} RENAME TO ph_${table}`);
	const indexes = await client.query<{ name: string }>(
		`SELECT c.relname AS name FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname LIKE 'pw\\_%' AND i.indrelid IN (SELECT to_regclass(name) FROM unnest($1::text[]) name)`,
		[PW_TABLES.map((table) => `ph_${table}`)],
	);
	for (const { name } of indexes.rows) await client.query(`ALTER INDEX "${name}" RENAME TO "ph_${name.slice(3)}"`);
	await client.query("ALTER SEQUENCE IF EXISTS pw_calls_id_seq RENAME TO ph_calls_id_seq");
	await client.query("UPDATE ph_calls SET kind = 'ph.' || substr(kind, 4) WHERE kind LIKE 'pw.%'");
	await client.query("DO $$ BEGIN IF to_regclass('ph_documents') IS NOT NULL THEN UPDATE ph_documents SET kind = 'ph.' || substr(kind, 4) WHERE kind LIKE 'pw.%'; END IF; END $$");
	// The start of a JSON string: a quote inside a text is escaped, so nothing anyone wrote is touched.
	for (const [table, column] of PW_JSON) {
		const there = await client.query<{ there: boolean }>("SELECT to_regclass($1) IS NOT NULL AS there", [`ph_${table}`]);
		if (there.rows[0]?.there) await client.query(`UPDATE ph_${table} SET ${column} = regexp_replace(${column}, '(?<!\\\\)"pw([.](effect|input|ask|abort|signal|task|task-settled|script|attached|until)|-approvals)', '"ph\\1', 'g') WHERE ${column} ~ '"pw[.-]'`);
	}
	await client.query("CREATE TABLE pw_schema (singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), version integer NOT NULL)");
	await client.query("INSERT INTO pw_schema (version) VALUES (1000000)");
	await client.query("COMMENT ON TABLE pw_schema IS 'Left so that pi-harbor 0.6 and older refuse this database, whose tables are now ph_*. Drop it once no such server is left.'");
}

/** The schema version this code reads and writes: the number of steps in its history. */
export const SCHEMA_VERSION = MIGRATIONS.length;

/**
 * Bring the tables to this code's schema: create them, or run the steps a database made by older code lacks. Safe to
 * run again, and from several servers at once. A database made by newer code is refused: its tables may have changed
 * in ways this code would misread.
 */
export async function migrate(pool: Pool): Promise<void> {
	const client = await pool.connect();
	try {
		await client.query("BEGIN");
		await client.query("SELECT pg_advisory_xact_lock(7274001)");
		await renameFromPw(client);
		await client.query("CREATE TABLE IF NOT EXISTS ph_schema (singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), version integer NOT NULL)");
		await client.query("INSERT INTO ph_schema (version) VALUES (0) ON CONFLICT DO NOTHING");
		const stored = await client.query<{ version: number }>("SELECT version FROM ph_schema");
		const version = (stored.rows[0] as { version: number }).version;
		if (version > SCHEMA_VERSION) throw new Error(`The database is at pi-harbor schema ${version}; this code knows up to ${SCHEMA_VERSION}. Run a newer pi-harbor.`);
		for (let step = version; step < SCHEMA_VERSION; step++) await client.query(MIGRATIONS[step] as string);
		if (version < SCHEMA_VERSION) await client.query("UPDATE ph_schema SET version = $1", [SCHEMA_VERSION]);
		await client.query("COMMIT");
	} catch (error) {
		await client.query("ROLLBACK").catch(() => {});
		throw error;
	} finally {
		client.release();
	}
}

/** Every table that holds rows of one session, by `session_id`. */
const SESSION_TABLES = ["ph_meta", "ph_record_ids", "ph_conversations", "ph_entries", "ph_tasks", "ph_submissions", "ph_documents", "ph_revisions", "ph_journal", "ph_calls", "ph_effects", "ph_work", "ph_chats"];

/**
 * Remove a session for good: its history, its calls and effects, its claim, the schedules that send to it, and the
 * tasks it started with their sessions. If it is itself a task's session, that task fails as `deleted`. One
 * transaction. A server that holds it is refused at its next commit and lets it go. Returns whether there was one.
 * Its sandbox, if it has one, is the caller's to destroy.
 */
export async function deleteSession(pool: Pool, sessionId: string): Promise<boolean> {
	return (await deleteSessionTree(pool, sessionId)).found;
}

/** `deleteSession`, saying which sessions went: it and those of the tasks it started, and theirs. */
export async function deleteSessionTree(pool: Pool, sessionId: string): Promise<{ found: boolean; sessions: string[] }> {
	for (let tries = 1; ; tries++) {
		try {
			return await deleteTreeOnce(pool, sessionId);
		} catch (error) {
			// Servers renew and drop their sessions' claims meanwhile, several at a time. Nothing was deleted: again.
			if ((error as { code?: string }).code !== DEADLOCK || tries === 5) throw error;
		}
	}
}

async function deleteTreeOnce(pool: Pool, sessionId: string): Promise<{ found: boolean; sessions: string[] }> {
	const client = await pool.connect();
	try {
		await client.query("BEGIN");
		// Locked first, then asked what it started: a locked session starts no more. The same for each session found.
		const sessions: string[] = [];
		for (let next = [sessionId]; next.length > 0; ) {
			// In the order a commit locks them, or the two could wait for each other. A commit in flight either landed
			// before this or finds no session.
			await client.query("SELECT 1 FROM ph_meta WHERE session_id = ANY($1) ORDER BY session_id FOR UPDATE", [next]);
			await client.query("SELECT 1 FROM ph_sessions WHERE session_id = ANY($1) ORDER BY session_id FOR UPDATE", [next]);
			sessions.push(...next);
			const started = await client.query<{ id: string }>("SELECT id FROM ph_work WHERE session_id = ANY($1) AND runs_in = id AND NOT id = ANY($2)", [next, sessions]);
			next = started.rows.map((row) => row.id);
		}
		const claim = await client.query("DELETE FROM ph_sessions WHERE session_id = ANY($1)", [sessions]);
		let found = claim.rowCount !== 0;
		const running = await client.query<{ id: string }>("SELECT id FROM ph_work WHERE runs_in = ANY($1) AND status = 'working'", [sessions]);
		for (const { id } of running.rows) await settleTask(client, id, { status: "failed", reason: "deleted" });
		for (const table of SESSION_TABLES) {
			const removed = await client.query(`DELETE FROM ${table} WHERE session_id = ANY($1)`, [sessions]);
			found ||= removed.rowCount !== 0;
		}
		// The tasks that ran in them, unless they belong to a session that started them.
		await client.query("DELETE FROM ph_work WHERE runs_in = ANY($1) AND session_id IS NULL", [sessions]);
		await client.query("DELETE FROM ph_schedules WHERE spec::jsonb ->> 'sessionId' = ANY($1)", [sessions]);
		await client.query("COMMIT");
		return { found, sessions };
	} catch (error) {
		await client.query("ROLLBACK").catch(() => {});
		throw error;
	} finally {
		client.release();
	}
}

/**
 * Remove what finished longer than `keepMs` ago: calls that were answered, and the keys of effects, which only stop
 * a tool call that is run again after a crash from applying its effect twice. Returns how many rows went.
 */
export async function prune(pool: Pool, keepMs: number): Promise<number> {
	const calls = await pool.query("DELETE FROM ph_calls WHERE status IN ('done', 'failed') AND at < now() - $1 * interval '1 millisecond'", [keepMs]);
	const effects = await pool.query("DELETE FROM ph_effects WHERE at < now() - $1 * interval '1 millisecond'", [keepMs]);
	return (calls.rowCount ?? 0) + (effects.rowCount ?? 0);
}

/**
 * Take a session for one process that runs it by itself, outside a `SessionHost`: an app whose whole Harness is one
 * session. Returns the claim's epoch, to open the storage under. Whoever held the session before is refused at its
 * next commit, so a second copy of the app started by mistake stops the first instead of writing beside it.
 */
export async function claimSession(pool: Pool, sessionId: string, agent: string, owner: string): Promise<number> {
	const claimed = await pool.query<{ epoch: string }>(
		`INSERT INTO ph_sessions (session_id, agent, owner, epoch) VALUES ($1, $2, $3, 1)
		 ON CONFLICT (session_id) DO UPDATE SET owner = $3, epoch = ph_sessions.epoch + 1, lease_until = NULL RETURNING epoch`,
		[sessionId, agent, owner],
	);
	return Number((claimed.rows[0] as { epoch: string }).epoch);
}

const REPLAY_PAGE = 500;
const UNIQUE_VIOLATION = "23505";
const DEADLOCK = "40P01";
/** The channel a commit is announced on, as `<session id>:<newest seq>`: what `JournalFeed` listens to. */
export const JOURNAL_CHANNEL = "ph_journal";
const ROWS = "SELECT $1, u.seq, u.writes FROM unnest($2::bigint[], $3::text[]) AS u(seq, writes)";
const STORED = `SELECT count(*)::int AS stored, pg_notify('${JOURNAL_CHANNEL}', $1::text || ':' || coalesce(max(seq), 0)) FROM ins`;
const INSERT = `
WITH ins AS (INSERT INTO ph_journal (session_id, seq, writes) ${ROWS} RETURNING seq)
${STORED}`;
/**
 * The same, only while the claim stands. The row lock orders it against a new claim: either this commit lands first
 * and the claimant's replay reads it, or the claim does and nothing is inserted.
 */
const INSERT_HELD = `
WITH held AS (SELECT 1 FROM ph_sessions WHERE session_id = $1 AND epoch = $4 FOR SHARE),
ins AS (INSERT INTO ph_journal (session_id, seq, writes) ${ROWS} WHERE EXISTS (SELECT 1 FROM held) RETURNING seq)
${STORED}`;

/**
 * The store pi-harbor had first, kept to read sessions written with it (`importJournal` moves one into `PgStorage`'s
 * tables). New sessions use `PgStorage`.
 *
 * One Pi Durable session in Postgres: an append-only journal of its commits, one row each, keyed by
 * `(session_id, seq)`.
 *
 * Reads are served by Durable's own `MemoryStorage`, rebuilt on open by replaying the journal, so sequences and IDs
 * come out the same in every process. A commit is checked and applied in memory, then written; reads wait for the
 * write, so nothing is visible before it is durable.
 *
 * One writer at a time, enforced twice. The primary key refuses a process that commits at a seq another process
 * already wrote. With `epoch`, the claim on the session's `ph_sessions` row this storage was opened under, a commit is
 * also refused once someone claimed the session again, even before they wrote anything. Both reject with
 * `StorageFenced`.
 */
export class PgJournalStorage implements Storage {
	readonly sessionId: string;
	readonly #pool: Pool;
	readonly #memory: MemoryStorage;
	/** Settles when the commit in flight has been written or has failed. */
	#writing: Promise<void> = Promise.resolve();
	#dead: Error | undefined;
	#lastSeq: number;
	readonly #epoch: number | undefined;
	/** The effects whose app writes wait, each in its own open transaction, for their commit. */
	readonly #effects = new Map<string, Effect>();

	private constructor(pool: Pool, sessionId: string, memory: MemoryStorage, lastSeq: number, epoch?: number) {
		this.#epoch = epoch;
		this.#pool = pool;
		this.sessionId = sessionId;
		this.#memory = memory;
		this.#lastSeq = lastSeq;
	}

	/**
	 * Open `sessionId` at its newest commit. A session nobody wrote yet opens empty. Claim the session first and pass
	 * the claim's `epoch`: the journal is read after the claim, so it holds everything the last owner got in.
	 */
	static async open(pool: Pool, sessionId: string, options: { epoch?: number } = {}): Promise<PgJournalStorage> {
		const memory = new MemoryStorage();
		let last = 0;
		for (;;) {
			const page = await pool.query<{ seq: string; writes: string }>(
				"SELECT seq, writes FROM ph_journal WHERE session_id = $1 AND seq > $2 ORDER BY seq LIMIT $3",
				[sessionId, last, REPLAY_PAGE],
			);
			for (const row of page.rows) {
				const seq = Number(row.seq);
				memory.prepareCommit(JSON.parse(row.writes) as StorageWrite[], seq as Seq).apply();
				last = seq;
			}
			if (page.rows.length < REPLAY_PAGE) break;
		}
		return new PgJournalStorage(pool, sessionId, memory, last, options.epoch);
	}

	/** The seq of the newest commit this storage holds, 0 for none. */
	get lastSeq(): number {
		return this.#lastSeq;
	}

	async commit(
		batches: readonly (readonly StorageWrite[])[],
		receive: (index: number, seq: Seq) => void,
		context: Context,
	): Promise<CommitResult> {
		await this.#settled();
		let written!: () => void;
		this.#writing = new Promise<void>((resolve) => {
			written = resolve;
		});
		try {
			// Serialized before memory sees them: memory keeps its own detached copies.
			const texts = batches.map((writes) => JSON.stringify(writes));
			const seqs: Seq[] = [];
			const result = await this.#memory.commit(batches, (index, seq) => (seqs[index] = seq), context);
			if (seqs.length > 0) {
				let durable = 0;
				try {
					// Runs of plain batches go in one statement each. A batch that carries an effect goes in the effect's own
					// transaction, which holds the app's writes, and commits it: both land or neither.
					while (durable < seqs.length) {
						const effect = this.#effectOf(batches[durable] as readonly StorageWrite[]);
						let end = durable + 1;
						if (effect === undefined) {
							while (end < seqs.length && this.#effectOf(batches[end] as readonly StorageWrite[]) === undefined) end++;
						}
						const values = [this.sessionId, seqs.slice(durable, end), texts.slice(durable, end)];
						const target = effect?.client ?? this.#pool;
						const inserted =
							this.#epoch === undefined
								? await target.query<{ stored: number }>(INSERT, values)
								: await target.query<{ stored: number }>(INSERT_HELD, [...values, this.#epoch]);
						if (inserted.rows[0]?.stored !== end - durable) throw new StorageFenced(this.sessionId);
						if (effect !== undefined) {
							await effect.client.query("COMMIT");
							effect.committed = true;
						}
						durable = end;
					}
				} catch (error) {
					// Memory is ahead of the journal now, so this storage is over either way. What did get in stands.
					this.#dead =
						(error as { code?: string }).code === UNIQUE_VIOLATION
							? new StorageFenced(this.sessionId)
							: (error as Error);
					if (durable > 0) this.#lastSeq = seqs[durable - 1] as number;
					for (let index = 0; index < durable; index++) receive(index, seqs[index] as Seq);
					throw this.#dead;
				}
				this.#lastSeq = seqs[seqs.length - 1] as number;
				for (const [index, seq] of seqs.entries()) receive(index, seq);
			}
			return result;
		} finally {
			written();
		}
	}

	#effectOf(writes: readonly StorageWrite[]): Effect | undefined {
		if (this.#effects.size === 0) return undefined;
		for (const write of writes) {
			if (write.type !== "entry" || write.value.kind !== EFFECT_KIND) continue;
			const effect = this.#effects.get((write.value.data as { id?: string } | undefined)?.id ?? "");
			if (effect !== undefined) return effect;
		}
		return undefined;
	}

	/**
	 * Change the app's own tables and this session in one Postgres transaction: `run` makes the app's writes on the
	 * connection it is given, then `commit` makes a Session commit that appends an entry of kind `EFFECT_KIND` with
	 * `data.id` set to the id it is given, and that commit's journal row goes into the same transaction. Both land or
	 * neither does, also when this server was fenced meanwhile: its app writes are rolled back with its commit.
	 *
	 * `key` names the effect within the session. One that already landed is not run again: the result is
	 * `{ applied: false }`, so a tool that is run again after a crash passes a key of its own call. An error from
	 * `run` rolls back and is the caller's; the session is untouched.
	 */
	async transact<T>(
		key: string,
		run: (sql: PoolClient) => Promise<T>,
		commit: (effectId: string) => Promise<unknown>,
	): Promise<{ applied: true; value: T } | { applied: false }> {
		if (this.#dead !== undefined) throw this.#dead;
		const client = await this.#pool.connect();
		const id = randomUUID();
		const effect: Effect = { client, committed: false };
		try {
			await client.query("BEGIN");
			const fresh = await client.query(
				"INSERT INTO ph_effects (session_id, key) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING 1",
				[this.sessionId, key],
			);
			if (fresh.rowCount === 0) {
				await client.query("ROLLBACK");
				return { applied: false };
			}
			const value = await run(client);
			this.#effects.set(id, effect);
			await commit(id);
			if (!effect.committed) throw new Error(`The commit of effect ${key} did not append its ${EFFECT_KIND} entry`);
			return { applied: true, value };
		} catch (error) {
			if (!effect.committed) await client.query("ROLLBACK").catch(() => {});
			throw error;
		} finally {
			this.#effects.delete(id);
			client.release();
		}
	}

	/** Reads and the next commit wait for the commit in flight, and fail once a write failed. */
	async #settled(): Promise<MemoryStorage> {
		await this.#writing;
		if (this.#dead !== undefined) throw this.#dead;
		return this.#memory;
	}

	async mintId<I>(): Promise<I> {
		return (await this.#settled()).mintId() as Promise<I>;
	}

	conversation: Storage["conversation"] = async (...args) => (await this.#settled()).conversation(...args);
	scanConversations: Storage["scanConversations"] = async (...args) =>
		(await this.#settled()).scanConversations(...args);
	entry: Storage["entry"] = async (...args: unknown[]) =>
		((await this.#settled()).entry as (...args: unknown[]) => ReturnType<Storage["entry"]>)(...args);
	findLatestHeadMarker: Storage["findLatestHeadMarker"] = async (...args) =>
		(await this.#settled()).findLatestHeadMarker(...args);
	scanEntries: Storage["scanEntries"] = async (...args) => (await this.#settled()).scanEntries(...args);
	task: Storage["task"] = async (...args) => (await this.#settled()).task(...args);
	scanTasks: Storage["scanTasks"] = async (...args) => (await this.#settled()).scanTasks(...args);
	submission: Storage["submission"] = async (...args) => (await this.#settled()).submission(...args);
	scanSubmissions: Storage["scanSubmissions"] = async (...args) => (await this.#settled()).scanSubmissions(...args);
	submissionByRequest: Storage["submissionByRequest"] = async (...args) =>
		(await this.#settled()).submissionByRequest(...args);
	findDocument: Storage["findDocument"] = async (...args) => (await this.#settled()).findDocument(...args);
	document: Storage["document"] = async (...args) => (await this.#settled()).document(...args);
	scanDocuments: Storage["scanDocuments"] = async (...args) => (await this.#settled()).scanDocuments(...args);

	/** Closes this view of the session. The pool is the caller's. */
	async close(context: Context): Promise<void> {
		await this.#writing;
		await this.#memory.close(context);
	}
}
