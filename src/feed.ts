import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import type { ConversationRecord, DocumentId, EntryRecord, LiveState } from "@earendil-works/pi-durable";
import type pg from "pg";
import type { Notifier } from "./notify.ts";
import { PgStorage } from "./pg-storage.ts";
import { JOURNAL_CHANNEL } from "./storage.ts";
import { lineOf, type TranscriptLine } from "./transcript.ts";

const context = BACKGROUND_CONTEXT;

/**
 * What a client following a session gets: first the session as it stands, then one event per commit that changed
 * its root conversation. `live` is the conversation's `pi.live` document (the answer being generated in
 * `generation.message`, the running tools in `tools`), whenever it changed. `seq` is the commit's.
 */
export type FeedEvent =
	| { type: "snapshot"; seq: number; transcript: TranscriptLine[]; live: unknown }
	| { type: "commit"; seq: number; entries: TranscriptLine[]; live?: unknown };

export type Listener = (event: FeedEvent) => void;

/**
 * One session as the clients that follow it on this server see it, read from its tables: the root conversation's
 * entries by the commit they came with, and its `pi.live` document. Nothing of the session is kept here but the seq
 * the listeners were told up to.
 */
class Follower {
	readonly sessionId: string;
	readonly listeners = new Set<Listener>();
	readonly #pool: pg.Pool;
	#storage: Promise<PgStorage> | undefined;
	#lastSeq = 0;
	#work: Promise<void> = Promise.resolve();

	constructor(pool: pg.Pool, sessionId: string) {
		this.#pool = pool;
		this.sessionId = sessionId;
	}

	get lastSeq(): number {
		return this.#lastSeq;
	}

	/** Read the commits the listeners were not told yet and tell them, one pass at a time. */
	catchUp(): Promise<void> {
		this.#work = this.#work.then(() => this.#read()).catch(() => {});
		return this.#work;
	}

	async #newest(): Promise<number> {
		const meta = await this.#pool.query<{ seq: string }>("SELECT next_seq - 1 AS seq FROM ph_meta WHERE session_id = $1", [this.sessionId]);
		return Number(meta.rows[0]?.seq ?? 0);
	}

	/** The root conversation's entries of the commits in `(after, upTo]`, oldest first. */
	async #entries(after: number, upTo: number): Promise<{ seq: number; entry: EntryRecord }[]> {
		const found = await this.#pool.query<{ commit_seq: string; record: string }>(
			"SELECT commit_seq, record FROM ph_entries WHERE session_id = $1 AND conversation_id = $2 AND commit_seq > $3 AND commit_seq <= $4 ORDER BY id",
			[this.sessionId, ROOT_CONVERSATION_ID, after, upTo],
		);
		return found.rows.map((row) => ({ seq: Number(row.commit_seq), entry: JSON.parse(row.record) as EntryRecord }));
	}

	/**
	 * One event per commit in `(lastSeq, newest]` that added entries to the root conversation, and the `pi.live`
	 * document as it is now with the last of them if it changed in that range. Several changes of it between two
	 * passes are told once, as their result.
	 */
	async #read(): Promise<void> {
		const newest = await this.#newest();
		if (newest <= this.#lastSeq) return;
		const after = this.#lastSeq;
		const entries = await this.#entries(after, newest);
		const changed = await this.#pool.query(
			`SELECT 1 FROM ph_documents d JOIN ph_revisions r ON r.session_id = d.session_id AND r.document_id = d.id
			 WHERE d.session_id = $1 AND d.kind = 'pi.live' AND d.scope_kind = 'conversation' AND d.owner_id = $2
				AND r.seq > $3 AND r.seq <= $4 LIMIT 1`,
			[this.sessionId, ROOT_CONVERSATION_ID, after, newest],
		);
		const events: Extract<FeedEvent, { type: "commit" }>[] = [];
		for (const { seq, entry } of entries) {
			const last = events.at(-1);
			if (last?.seq === seq) last.entries.push(lineOf(entry));
			else events.push({ type: "commit", seq, entries: [lineOf(entry)] });
		}
		if (changed.rowCount !== 0) {
			if (events.length === 0) events.push({ type: "commit", seq: newest, entries: [] });
			(events.at(-1) as { live?: unknown }).live = await this.#live();
		}
		this.#lastSeq = newest;
		for (const event of events) for (const listener of this.listeners) listener(event);
	}

	async #live(): Promise<unknown> {
		const opening = (this.#storage ??= PgStorage.view(this.#pool, this.sessionId));
		const storage = await opening.catch((error) => {
			// Not kept: the next pass opens it again, or one failed query would end this stream for good.
			if (this.#storage === opening) this.#storage = undefined;
			throw error;
		});
		const record = await storage.findDocument({ kind: "pi.live", scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID } }, "current", context);
		if (record === undefined) return {};
		// Retired between the two reads: there is none now.
		return (await storage.document(record.id as DocumentId, "current", context))?.value ?? {};
	}

	/** The session as stored once the listeners were told everything before it. */
	snapshot(): Promise<FeedEvent> {
		const taken = this.#work.then(() => this.#read()).then(() => this.#snapshot());
		this.#work = taken.then(
			() => {},
			() => {},
		);
		return taken;
	}

	async #snapshot(): Promise<FeedEvent> {
		const transcript = (await this.#entries(0, this.#lastSeq)).map(({ entry }) => lineOf(entry));
		return { type: "snapshot", seq: this.#lastSeq, transcript, live: await this.#live() };
	}
}

/** How many of a conversation's newest entries a `SessionView` keeps. */
const WINDOW = 100;

/** One conversation as `watch` shows it. */
export interface ConversationState {
	readonly id: number;
	/** The task that started it, for a child conversation. */
	readonly ownerTaskId: number | undefined;
	/** Its newest entries (at most 100) as stored, oldest first. */
	readonly entries: readonly EntryRecord[];
	/** Its `pi.live` document: the answer being generated in `generation.message`, the running tools in `tools`. */
	readonly live: LiveState | undefined;
}
/** Every conversation of a session, by id. Immutable: a change makes a new one that shares what did not change. */
export interface SessionView {
	readonly seq: number;
	readonly conversations: ReadonlyMap<number, ConversationState>;
}
export interface SessionWatch {
	/** The session as of the last change told. */
	readonly value: SessionView;
	stop(): void;
}

/** A session's view while someone watches it here, one for all of them. */
class Watcher {
	readonly sessionId: string;
	readonly listeners = new Set<() => void>();
	readonly #pool: pg.Pool;
	#storage: Promise<PgStorage> | undefined;
	#work: Promise<void> = Promise.resolve();
	#waiting = false;
	view: SessionView = { seq: 0, conversations: new Map() };

	constructor(pool: pg.Pool, sessionId: string) {
		this.#pool = pool;
		this.sessionId = sessionId;
	}

	/** Bring the view up to what is stored. Rejects if the database failed; the next call tries again. */
	catchUp(): Promise<void> {
		// One pass that has not started covers everyone who asks meanwhile.
		if (this.#waiting) return this.#work;
		this.#waiting = true;
		this.#work = this.#work
			.catch(() => {})
			.then(() => {
				this.#waiting = false;
				return this.#read();
			});
		this.#work.catch(() => {});
		return this.#work;
	}

	async #read(): Promise<void> {
		const { sessionId } = this;
		const after = this.view.seq;
		const meta = await this.#pool.query<{ seq: string }>("SELECT next_seq - 1 AS seq FROM ph_meta WHERE session_id = $1", [sessionId]);
		const newest = Number(meta.rows[0]?.seq ?? 0);
		if (newest <= after) return;
		const conversations = new Map(this.view.conversations);
		const known = Math.max(0, ...conversations.keys());
		const made = await this.#pool.query<{ record: string }>("SELECT record FROM ph_conversations WHERE session_id = $1 AND id > $2 ORDER BY id", [sessionId, known]);
		for (const row of made.rows) {
			const record = JSON.parse(row.record) as ConversationRecord;
			const ownerTaskId = record.owner?.taskId;
			conversations.set(record.id, { id: record.id, ownerTaskId, entries: [], live: undefined });
		}
		const entries = await this.#pool.query<{ record: string }>(
			after === 0
				? `SELECT e.record FROM ph_conversations c, LATERAL (
						SELECT id, record FROM ph_entries WHERE session_id = c.session_id AND conversation_id = c.id AND commit_seq <= $3 ORDER BY id DESC LIMIT ${WINDOW}
					) e WHERE c.session_id = $1 AND $2::bigint = 0 ORDER BY e.id`
				: "SELECT record FROM ph_entries WHERE session_id = $1 AND commit_seq > $2 AND commit_seq <= $3 ORDER BY id",
			[sessionId, after, newest],
		);
		const added = new Map<number, EntryRecord[]>();
		for (const row of entries.rows) {
			const entry = JSON.parse(row.record) as EntryRecord;
			const list = added.get(entry.conversationId);
			if (list === undefined) added.set(entry.conversationId, [entry]);
			else list.push(entry);
		}
		for (const [id, list] of added) {
			const conversation = conversations.get(id);
			if (conversation !== undefined) conversations.set(id, { ...conversation, entries: [...conversation.entries, ...list].slice(-WINDOW) });
		}
		const changed = await this.#pool.query<{ id: string; owner_id: string }>(
			`SELECT DISTINCT d.id, d.owner_id FROM ph_revisions r JOIN ph_documents d ON d.session_id = r.session_id AND d.id = r.document_id
			 WHERE r.session_id = $1 AND r.seq > $2 AND r.seq <= $3 AND d.kind = 'pi.live' AND d.scope_kind = 'conversation' AND d.retired_at IS NULL`,
			[sessionId, after, newest],
		);
		if (changed.rows.length > 0) {
			const opening = (this.#storage ??= PgStorage.view(this.#pool, sessionId));
			const storage = await opening.catch((error) => {
				if (this.#storage === opening) this.#storage = undefined;
				throw error;
			});
			for (const row of changed.rows) {
				const conversation = conversations.get(Number(row.owner_id));
				if (conversation === undefined) continue;
				const live = (await storage.document(Number(row.id) as DocumentId, "current", context))?.value as LiveState | undefined;
				conversations.set(conversation.id, { ...conversation, live });
			}
		}
		this.view = { seq: newest, conversations };
		for (const listener of [...this.listeners]) listener();
	}
}

export interface FeedOptions {
	readonly pool: pg.Pool;
	readonly notifier: Notifier;
	/** How often followed sessions are checked without a notification, in case one was missed. Default 2 s. */
	readonly sweepMs?: number;
}

/**
 * Live sessions for the clients of one server, whichever server runs them. It hears commit announcements and keeps
 * up with each session someone follows here by reading its tables: the server that holds a session is not asked,
 * so a stream survives the session moving to another server.
 */
export class JournalFeed {
	readonly #options: FeedOptions;
	readonly #followers = new Map<string, Follower>();
	readonly #watchers = new Map<string, Watcher>();
	#sweep: NodeJS.Timeout | undefined;

	constructor(options: FeedOptions) {
		this.#options = options;
		options.notifier.on(JOURNAL_CHANNEL, (payload) => {
			const sessionId = payload.slice(0, payload.lastIndexOf(":"));
			void this.#followers.get(sessionId)?.catchUp();
			this.#watchers.get(sessionId)?.catchUp().catch(() => {});
		});
		options.notifier.onReconnect(() => void this.#catchUpAll());
	}

	start(): void {
		this.#sweep = setInterval(() => void this.#catchUpAll(), this.#options.sweepMs ?? 2000);
	}

	async #catchUpAll(): Promise<void> {
		await Promise.all([...this.#followers.values(), ...this.#watchers.values()].map((each) => each.catchUp().catch(() => {})));
	}

	/**
	 * Follow a session: `listener` gets a snapshot first, then every later change, in order. Returns the function that
	 * stops it. Following a session nobody wrote yet starts from an empty snapshot.
	 */
	async follow(sessionId: string, listener: Listener): Promise<() => void> {
		let follower = this.#followers.get(sessionId);
		if (follower === undefined) {
			follower = new Follower(this.#options.pool, sessionId);
			this.#followers.set(sessionId, follower);
		}
		const followed = follower;
		const queued: FeedEvent[] = [];
		let ready = false;
		const deliver: Listener = (event) => (ready ? listener(event) : queued.push(event));
		// Listening before the snapshot is taken, so no commit falls between them.
		followed.listeners.add(deliver);
		const snapshot = await followed.snapshot();
		listener(snapshot);
		for (const event of queued) if (event.seq > snapshot.seq) listener(event);
		ready = true;
		return () => {
			followed.listeners.delete(deliver);
			if (followed.listeners.size === 0 && this.#followers.get(sessionId) === followed) this.#followers.delete(sessionId);
		};
	}

	/** Every conversation of a session, kept up to date until `stop()`; `listener` is called after each change. */
	async watch(sessionId: string, listener: () => void): Promise<SessionWatch> {
		let watcher = this.#watchers.get(sessionId);
		if (watcher === undefined) this.#watchers.set(sessionId, (watcher = new Watcher(this.#options.pool, sessionId)));
		const watched = watcher;
		// Its own function, so one listener given twice is two watches.
		const tell = () => listener();
		const stop = () => {
			watched.listeners.delete(tell);
			if (watched.listeners.size === 0 && this.#watchers.get(sessionId) === watched) this.#watchers.delete(sessionId);
		};
		watched.listeners.add(tell);
		try {
			await watched.catchUp();
		} catch (error) {
			stop();
			throw error;
		}
		return { get value() { return watched.view; }, stop };
	}

	/** The root conversation's entries as stored now, oldest first, read without claiming the session. */
	async entries(sessionId: string): Promise<EntryRecord[]> {
		const found = await this.#options.pool.query<{ record: string }>("SELECT record FROM ph_entries WHERE session_id = $1 AND conversation_id = $2 ORDER BY id", [sessionId, ROOT_CONVERSATION_ID]);
		return found.rows.map((row) => JSON.parse(row.record) as EntryRecord);
	}

	/** A session as stored now, read without claiming it. */
	async snapshot(sessionId: string): Promise<Extract<FeedEvent, { type: "snapshot" }>> {
		const followed = this.#followers.get(sessionId) ?? new Follower(this.#options.pool, sessionId);
		return (await followed.snapshot()) as Extract<FeedEvent, { type: "snapshot" }>;
	}

	close(): void {
		clearInterval(this.#sweep);
		this.#followers.clear();
		this.#watchers.clear();
	}
}
