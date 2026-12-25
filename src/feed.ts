import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import type { DocumentId, EntryRecord } from "@earendil-works/pi-durable";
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
		const meta = await this.#pool.query<{ seq: string }>("SELECT next_seq - 1 AS seq FROM pw_meta WHERE session_id = $1", [this.sessionId]);
		return Number(meta.rows[0]?.seq ?? 0);
	}

	/** The root conversation's entries of the commits in `(after, upTo]`, oldest first. */
	async #entries(after: number, upTo: number): Promise<{ seq: number; entry: EntryRecord }[]> {
		const found = await this.#pool.query<{ commit_seq: string; record: string }>(
			"SELECT commit_seq, record FROM pw_entries WHERE session_id = $1 AND conversation_id = $2 AND commit_seq > $3 AND commit_seq <= $4 ORDER BY id",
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
			`SELECT 1 FROM pw_documents d JOIN pw_revisions r ON r.session_id = d.session_id AND r.document_id = d.id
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
	#sweep: NodeJS.Timeout | undefined;

	constructor(options: FeedOptions) {
		this.#options = options;
		options.notifier.on(JOURNAL_CHANNEL, (payload) => {
			void this.#followers.get(payload.slice(0, payload.lastIndexOf(":")))?.catchUp();
		});
		options.notifier.onReconnect(() => void this.#catchUpAll());
	}

	start(): void {
		this.#sweep = setInterval(() => void this.#catchUpAll(), this.#options.sweepMs ?? 2000);
	}

	async #catchUpAll(): Promise<void> {
		await Promise.all([...this.#followers.values()].map((follower) => follower.catchUp()));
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

	/** A session as stored now, read without claiming it. */
	async snapshot(sessionId: string): Promise<Extract<FeedEvent, { type: "snapshot" }>> {
		const followed = this.#followers.get(sessionId) ?? new Follower(this.#options.pool, sessionId);
		return (await followed.snapshot()) as Extract<FeedEvent, { type: "snapshot" }>;
	}

	close(): void {
		clearInterval(this.#sweep);
		this.#followers.clear();
	}
}
