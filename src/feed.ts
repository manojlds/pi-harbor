import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { MemoryStorage, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import type { DocumentId, EntryRecord, Seq, StorageWrite } from "@earendil-works/pi-durable";
import type pg from "pg";
import type { Notifier } from "./notify.ts";
import { JOURNAL_CHANNEL } from "./storage.ts";
import { lineOf, type TranscriptLine } from "./transcript.ts";

const context = BACKGROUND_CONTEXT;
const PAGE = 500;

/**
 * What a client following a session gets: first the session as it stands, then one event per commit that changed
 * its root conversation. `live` is the conversation's `pi.live` document (the answer being generated in
 * `generation.message`, the running tools in `tools`), whenever it changed. `seq` is the commit's.
 */
export type FeedEvent =
	| { type: "snapshot"; seq: number; transcript: TranscriptLine[]; live: unknown }
	| { type: "commit"; seq: number; entries: TranscriptLine[]; live?: unknown };

export type Listener = (event: FeedEvent) => void;

/** A copy of one session kept up to date from its journal, for the clients that follow it on this server. */
class Follower {
	readonly sessionId: string;
	readonly listeners = new Set<Listener>();
	readonly #pool: pg.Pool;
	readonly #memory = new MemoryStorage();
	#lastSeq = 0;
	#liveId: DocumentId | undefined;
	#work: Promise<void> = Promise.resolve();

	constructor(pool: pg.Pool, sessionId: string) {
		this.#pool = pool;
		this.sessionId = sessionId;
	}

	get lastSeq(): number {
		return this.#lastSeq;
	}

	/** Read the commits this copy lacks and tell the listeners, one pass at a time. */
	catchUp(): Promise<void> {
		this.#work = this.#work.then(() => this.#read()).catch(() => {});
		return this.#work;
	}

	async #read(): Promise<void> {
		for (;;) {
			const page = await this.#pool.query<{ seq: string; writes: string }>(
				"SELECT seq, writes FROM pw_journal WHERE session_id = $1 AND seq > $2 ORDER BY seq LIMIT $3",
				[this.sessionId, this.#lastSeq, PAGE],
			);
			for (const row of page.rows) {
				const seq = Number(row.seq);
				const writes = JSON.parse(row.writes) as StorageWrite[];
				this.#memory.prepareCommit(writes, seq as Seq).apply();
				this.#lastSeq = seq;
				const event = await this.#eventOf(seq, writes);
				if (event !== undefined) for (const listener of this.listeners) listener(event);
			}
			if (page.rows.length < PAGE) return;
		}
	}

	async #eventOf(seq: number, writes: readonly StorageWrite[]): Promise<FeedEvent | undefined> {
		const entries: EntryRecord[] = [];
		let liveChanged = false;
		for (const write of writes) {
			if (write.type === "entry") {
				if (write.value.conversationId === ROOT_CONVERSATION_ID) entries.push(write.value);
			} else if (write.type === "document.create" || write.type === "document.copy") {
				const { record } = write;
				if (record.kind !== "pi.live" || record.scope.kind !== "conversation") continue;
				if (record.scope.conversationId !== ROOT_CONVERSATION_ID) continue;
				this.#liveId = record.id;
				liveChanged = true;
			} else if (write.type === "document.change" || write.type === "document.retire") {
				if (write.id === this.#liveId) liveChanged = true;
			}
		}
		if (entries.length === 0 && !liveChanged) return undefined;
		const event: FeedEvent = { type: "commit", seq, entries: entries.map(lineOf) };
		if (liveChanged) event.live = await this.#live();
		return event;
	}

	async #live(): Promise<unknown> {
		if (this.#liveId === undefined) return {};
		return (await this.#memory.document(this.#liveId, "current", context))?.value ?? {};
	}

	/** The session as this copy holds it once it caught up: no commit is applied while it is taken. */
	snapshot(): Promise<FeedEvent> {
		const taken = this.#work.then(() => this.#read()).then(() => this.#snapshot());
		this.#work = taken.then(
			() => {},
			() => {},
		);
		return taken;
	}

	async #snapshot(): Promise<FeedEvent> {
		const transcript: TranscriptLine[] = [];
		if (this.#lastSeq > 0) {
			let cursor: Parameters<MemoryStorage["scanEntries"]>[2];
			do {
				const page = await this.#memory.scanEntries(
					{ conversationId: ROOT_CONVERSATION_ID, order: "ascending" },
					PAGE,
					cursor,
					context,
				);
				transcript.push(...page.items.map(lineOf));
				cursor = page.next;
			} while (cursor !== undefined);
		}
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
 * a copy of each session someone follows here, built from the journal alone: the server that holds a session is
 * not asked, so a stream survives the session moving to another server.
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
