import { randomUUID } from "node:crypto";
import pg from "pg";
import { type Blobs, postgresBlobs } from "./blobs.ts";
import { type FeedEvent, JournalFeed, type Listener, type SessionView, type SessionWatch } from "./feed.ts";
import type { JsonValue } from "@earendil-works/chord/json";
import type { EntryRecord } from "@earendil-works/pi-durable";
import { ABORT_KIND, type AgentFactory, type Answer, ASK_KIND, CALLS_CHANNEL, DONE_CHANNEL, INPUT_KIND, SessionHost, WAITING } from "./host.ts";
import { removeSchedule, type Schedule, setSchedule } from "./schedules.ts";
import { Notifier } from "./notify.ts";
import type { Sandboxes } from "./sandbox.ts";
import { deleteSessionTree, migrate, prune } from "./storage.ts";
import { checkRunLimits, getTasks, limitsRuns, listTasks, newTaskId, type RunLimits, settleTask, startTask, type TaskInfo, type TaskOutcome, type TaskQuery, type TaskSpec } from "./tasks.ts";
import type { TranscriptLine } from "./transcript.ts";
import { type SessionUsage, usageOf } from "./usage.ts";
import { checkSpending, type Spending, spentIn } from "./spending.ts";
import type { ReportedCost } from "./reported-cost.ts";
import { type HarborTelemetry, traceOf } from "./telemetry.ts";
import type { TraceContent } from "./trace-content.ts";

export interface HarborOptions {
	/** The Postgres every server of this harbor shares. */
	readonly connectionString: string;
	/**
	 * The most Postgres connections this server opens for its work, besides one that listens. Default 10. All servers
	 * together must stay under what the database allows.
	 */
	readonly maxConnections?: number;
	/** A label for this server in logs and in `SessionInfo.owner`. */
	readonly name: string;
	/** How long a server's claim on a session stands without renewal. A dead server's sessions move after this. Default 10 s. */
	readonly leaseMs?: number;
	/**
	 * This is the only server that runs its agents: what an earlier process of it left claimed is taken at `start()`,
	 * not a lease later. If another one is running after all, it is refused at its next commit.
	 */
	readonly sole?: boolean;
	/** How often this server renews its claims and looks for sessions to take. Default 500 ms. */
	readonly pollMs?: number;
	/** How long a session with nothing to do stays open on a server before it is let go. Default 30 s. */
	readonly idleMs?: number;
	/**
	 * The most sessions this server works on at once; more wait for a place here or on another server, the oldest work
	 * first. A session that waits for its tasks or for people gives its place up when others need it. Default: no limit.
	 */
	readonly maxSessions?: number;
	/** The sandboxes the agents open, so that deleting a session removes its sandbox too. */
	readonly sandboxes?: Sandboxes;
	/**
	 * How long answered calls and the keys of effects are kept: an effect's key stops a tool call that is run again
	 * after a crash from applying it twice, so keep them longer than any run can be interrupted for. Default 30 days.
	 */
	readonly keepMs?: number;
	/** Where immutable files go. Default: the harbor's own Postgres. */
	readonly blobs?: Blobs;
	readonly log?: (event: string, fields: Record<string, unknown>) => void;
	/** How many agents work at once on tasks, per user and in all; chats themselves are always answered. Give all servers the same. For how much one server takes on, see `maxSessions`. */
	readonly atOnce?: RunLimits;
	/**
	 * Where traces go, such as `otelTelemetry()` from `pi-harbor/otel`: the harbor's own spans, and Pi Durable's and Pi
	 * AI's of every session. A run goes on in the trace of what sent its input or started its task, on whichever server.
	 * Spans hold ids and names, never what was said. Give all servers one. Default: nothing is traced.
	 */
	readonly telemetry?: HarborTelemetry;
	/**
	 * Put what is said into the traces too: each model request's new messages (the user's, the results of tools) and the
	 * model's answer with its thinking and tool calls, so that a trace is the whole trajectory. **Whoever can read your
	 * traces can then read your users' conversations.** Default false: ids only.
	 */
	readonly traceContent?: boolean | TraceContent;
	/** What users, and all together, may spend. Holds for the agents this server runs: give all servers the same. For one session, see an agent's `maxCost`. */
	readonly spending?: Spending;
	/**
	 * Where a request's billed price is, for a service that says it and that Pi AI does not read it from, such as a
	 * gateway of your own. It then counts in place of the list price, and is kept apart as `usage().reported`.
	 */
	readonly reportedCost?: ReportedCost;
}

export interface SessionInfo {
	readonly id: string;
	readonly agent: string;
	/** The server that holds it, as `<name>:<start id>`, while its claim stands. */
	readonly owner: string | undefined;
	/** Whether it has work that can run now. */
	readonly active: boolean;
}

/** How much work there is for an agent's servers: what to scale them by. */
export interface AgentLoad {
	readonly agent: string;
	/** Sessions with work to do that no server is on. */
	readonly waiting: number;
	/** How long the oldest input or call of those has waited, in ms. */
	readonly longestMs: number;
	/** Sessions a server is working on. */
	readonly running: number;
}

/** An action that threw on the server that ran it. */
export class ActionFailed extends Error {
	constructor(action: string, message: string) {
		super(`Action ${action} failed: ${message}`);
		this.name = "ActionFailed";
	}
}

/** No result within the time asked for. The call stays stored and still runs; ask again with the same request ID. */
export class CallTimeout extends Error {
	constructor(action: string) {
		super(`Action ${action} did not finish in time`);
		this.name = "CallTimeout";
	}
}

/** Where to write: a pool, or a client with the caller's transaction open. */
export type Sql = Pick<pg.ClientBase, "query">;

/** A session, from any server. Holding one costs nothing: it is its id. */
export interface Session {
	readonly id: string;
	/**
	 * Hand an input to the session's root conversation. Resolves once it is stored; the server that holds the
	 * session (or claims it now) submits it. A repeat with the same `requestId` is admitted once.
	 *
	 * `on` stores it on the caller's own transaction: the input exists once that commits, together with whatever else
	 * the caller wrote, and not at all if it rolls back. `data` is handed to the agent's `onInput` with the input.
	 */
	send(content: string, options?: { requestId?: string; data?: JsonValue; on?: Sql }): Promise<void>;
	/**
	 * Stop what the session is doing: its run, that run's tools and child conversations, and the inputs queued behind
	 * it. Resolves once it is idle; the inputs settle `unanswered` with reason `aborted`. Inputs sent before this are
	 * stopped too, ones sent after it are not. A repeat with the same `requestId` stops once.
	 */
	abort(options?: { requestId?: string; timeoutMs?: number }): Promise<void>;
	/**
	 * Run one of the agent's actions next to the session's Harness, wherever that is, and wait for its result.
	 * A repeat with the same `requestId` gets the first call's result.
	 */
	call<T = unknown>(action: string, input?: unknown, options?: { requestId?: string; timeoutMs?: number }): Promise<T>;
	/**
	 * Hand an input to the session and wait for its answer: how one session's tool asks another session. If the
	 * session is busy, the input waits its turn. A repeat with the same `requestId` asks once and gets that answer,
	 * so a tool that is run again after a crash passes an ID of its own call. The wait is this process's (default
	 * 10 minutes); the ask itself is stored and outlives it.
	 */
	ask(content: string, options?: { requestId?: string; timeoutMs?: number }): Promise<Answer>;
	/** A snapshot of the session, then every change to it, in order. Returns the function that stops it. */
	follow(listener: Listener): Promise<() => void>;
	/**
	 * Every conversation of the session, child ones included, kept up to date while watched: its newest entries whole
	 * and what it is generating. `listener` is called after each change; `value` is the view then. For an app that
	 * shows more than the main transcript, such as the thinking of a helper.
	 */
	watch(listener: () => void): Promise<SessionWatch>;
	/** The root conversation as stored now. */
	transcript(): Promise<TranscriptLine[]>;
	/**
	 * The root conversation's entries as stored now, whole and oldest first: where `transcript()` has a message's text,
	 * `model` here has the message itself, with its thinking, its tool calls and their results. For an app that shows
	 * more of a conversation than its text.
	 */
	entries(): Promise<EntryRecord[]>;
	info(): Promise<SessionInfo | undefined>;
	/**
	 * What the session and every agent under it spent, in tokens and dollars, by agent; and how full each one's context
	 * is. A model request counts once it has ended, also if it failed or was stopped. Undefined if there is no such session.
	 */
	usage(): Promise<SessionUsage | undefined>;
}

/**
 * This server's part in a harbor: Pi Durable sessions in one Postgres, run by whichever servers are up. Define the
 * agents this server can run, `start()`, and use sessions by id; where a session runs is not the caller's concern.
 */
export class Harbor {
	readonly pool: pg.Pool;
	/** Immutable files every server can read. */
	readonly blobs: Blobs;
	/** This process, as sessions name their owner: unique per start. */
	readonly owner: string;
	readonly #options: HarborOptions;
	readonly #agents = new Map<string, AgentFactory>();
	readonly #notifier: Notifier;
	readonly #feed: JournalFeed;
	readonly #waiting = new Map<string, Set<() => void>>();
	readonly #work = new Set<() => void>();
	readonly #onWorkers = new Set<string>();
	readonly #elsewhere = new Set<string>();
	#host: SessionHost | undefined;
	#pruning: NodeJS.Timeout | undefined;

	constructor(options: HarborOptions) {
		if (options.spending !== undefined) checkSpending(options.spending);
		if (options.atOnce !== undefined) checkRunLimits(options.atOnce);
		this.#options = options;
		this.owner = `${options.name}:${randomUUID().slice(0, 8)}`;
		this.pool = new pg.Pool({ connectionString: options.connectionString, max: options.maxConnections ?? 10 });
		// A connection that breaks says so here, and with nobody listening that ends the process. A query it breaks fails
		// by itself, and the pool replaces the connection.
		const lost = (error: Error) => options.log?.("connection_lost", { host: this.owner, error: String(error) });
		this.pool.on("error", lost);
		this.pool.on("connect", (client) => void client.on("error", lost));
		this.blobs = options.blobs ?? postgresBlobs(this.pool);
		this.#notifier = new Notifier(options.connectionString, options.log);
		this.#feed = new JournalFeed({ pool: this.pool, notifier: this.#notifier });
		this.#notifier.on(CALLS_CHANNEL, () => {
			this.#host?.kick();
			for (const listener of this.#work) listener();
		});
		this.#notifier.on(DONE_CHANNEL, (id) => this.#wake(id));
		this.#notifier.onReconnect(() => {
			this.#host?.kick();
			for (const id of this.#waiting.keys()) this.#wake(id);
		});
	}

	/**
	 * One kind of session this server can run: its definition, or a function that makes one per session. Define before
	 * `start()`. A server claims only sessions of its agents.
	 *
	 * Define them in one place and call that in every process. `on: "workers"` marks one whose work is for workers when
	 * there are any: `start({ only })` and `pi-harbor/temporal` go by it, and one server alone still runs them all.
	 */
	defineAgent(name: string, definition: AgentFactory, options: { readonly on?: "server" | "workers" } = {}): this {
		if (this.#host !== undefined) throw new Error("Define agents before start()");
		this.#agents.set(name, definition);
		if (options.on === "workers") this.#onWorkers.add(name);
		else this.#onWorkers.delete(name);
		return this;
	}

	/** The agents defined with `on: "workers"`. */
	get workerAgents(): readonly string[] {
		return [...this.#onWorkers];
	}

	/** Take up no more sessions of these agents here: someone else sees that they run. Returns the function that ends it. */
	leave(agents: readonly string[]): () => void {
		for (const agent of agents) this.#elsewhere.add(agent);
		return () => {
			for (const agent of agents) this.#elsewhere.delete(agent);
			this.#host?.kick();
		};
	}

	/** The agents this server defines. */
	get agents(): readonly string[] {
		return [...this.#agents.keys()];
	}

	/** US dollars spent in the last `days` days (UTC, today included), by one user or by all: what `spending` compares. Counts deleted sessions too. */
	spent(options: { readonly days: number; readonly user?: string }): Promise<number> {
		return spentIn(this.pool, options.days, options.user);
	}

	/**
	 * Make the tables if needed, and start running sessions and hearing changes. `only` says whose, so that servers and
	 * workers can define the same agents: `server` those that are not `on: "workers"`, `workers` those that are, `asked`
	 * none but the sessions it is told to `run()`. Default: all.
	 */
	async start(options: { readonly only?: "server" | "workers" | "asked" } = {}): Promise<void> {
		const { only } = options;
		await migrate(this.pool);
		if (this.#options.sole) await this.pool.query("UPDATE ph_sessions SET lease_until = NULL, owner = NULL WHERE agent = ANY($1) AND owner IS NOT NULL", [[...this.#agents.keys()]]);
		await this.#notifier.start();
		this.#feed.start();
		this.#host = new SessionHost({
			pool: this.pool,
			owner: this.owner,
			agents: this.#agents,
			claims: () => (only === "asked" ? [] : this.agents.filter((agent) => !this.#elsewhere.has(agent) && (only === undefined || (only === "workers") === this.#onWorkers.has(agent)))),
			leaseMs: this.#options.leaseMs,
			pollMs: this.#options.pollMs,
			idleMs: this.#options.idleMs,
			maxSessions: this.#options.maxSessions,
			spending: this.#options.spending,
			reportedCost: this.#options.reportedCost,
			atOnce: this.#options.atOnce,
			telemetry: this.#options.telemetry,
			traceContent: this.#options.traceContent,
			log: this.#options.log,
		});
		this.#host.start();
		// Every server prunes: the deletes are cheap, and whichever is up does it.
		const pruneNow = () =>
			void prune(this.pool, this.#options.keepMs ?? 30 * 24 * 3_600_000).then(
				(removed) => removed > 0 && this.#options.log?.("pruned", { host: this.owner, rows: removed }),
				(error) => this.#options.log?.("prune_failed", { host: this.owner, error: String(error) }),
			);
		pruneNow();
		this.#pruning = setInterval(pruneNow, 3_600_000);
		this.#pruning.unref();
	}

	/**
	 * Give this server's sessions up, so others continue them at once, and close its connections. By itself that is now,
	 * and a tool call under way is cut off. With `drainMs` the server takes no more sessions and gives each one up between
	 * two steps, when its model request or tool calls under way have ended, or after that long all the same.
	 */
	async stop(options: { drainMs?: number } = {}): Promise<void> {
		clearInterval(this.#pruning);
		await this.#host?.stop(options);
		this.#feed.close();
		await this.#notifier.close();
		await this.pool.end();
	}

	/**
	 * Run this one session here until it has nothing left to do, this server stops or `signal` fires, or it is deleted.
	 * For a scheduler of your own, such as `pi-harbor/temporal`: `waiting()` says which sessions to run.
	 */
	run(sessionId: string, options: { readonly signal?: AbortSignal } = {}): Promise<"idle" | "stopped" | "gone"> {
		if (this.#host === undefined) throw new Error("The harbor is not started");
		return this.#host.run(sessionId, options.signal);
	}

	/** Where this harbor's traces go, if anywhere. */
	get telemetry(): HarborTelemetry | undefined {
		return this.#options.telemetry;
	}

	/**
	 * Sessions of these agents that have work and are on no server, but for `except`. `epoch` is another each time a server
	 * takes one up. `trace` is what its work goes on in: that of the oldest call that waits, or of the last it took up.
	 */
	async waiting(agents: readonly string[], options: { readonly limit?: number; readonly except?: readonly { readonly id: string; readonly epoch: number }[] } = {}): Promise<{ id: string; agent: string; epoch: number; trace: string | null }[]> {
		const { limit = 100, except = [] } = options;
		const found = await this.pool.query<{ session_id: string; agent: string; epoch: string; trace: string | null }>(
			`SELECT c.session_id, c.agent, c.epoch,
			        coalesce((SELECT i.trace FROM ph_calls i WHERE i.session_id = c.session_id AND i.status = 'pending' ORDER BY i.id LIMIT 1), c.trace) AS trace
			 FROM ph_sessions c
			 WHERE c.agent = ANY($1) AND ${WAITING} AND NOT EXISTS (SELECT 1 FROM unnest($3::text[], $4::bigint[]) AS x(id, epoch) WHERE x.id = c.session_id AND x.epoch = c.epoch) LIMIT $2`,
			[agents, limit, except.map((each) => each.id), except.map((each) => each.epoch)],
		);
		return found.rows.map((row) => ({ id: row.session_id, agent: row.agent, epoch: Number(row.epoch), trace: row.trace }));
	}

	/** Called when a session may have got work, but not for every one: ask `waiting()` now and then as well. Returns the function that stops it. */
	onWork(listener: () => void): () => void {
		this.#work.add(listener);
		return () => void this.#work.delete(listener);
	}

	readonly sessions = {
		/**
		 * Make a session of `agent`, or get the one with this `id`: making it twice is harmless, so an id derived from
		 * the caller's own record (a task, a thread) needs no lookup first. Without an id it gets a new one.
		 */
		create: async (agent: string, options: { id?: string; /** Whom it works for: what it and the agents under it spend counts for them. */ user?: string; /** The caller's own transaction to make it in. */ on?: Sql } = {}): Promise<Session> => {
			const id = options.id ?? randomUUID();
			const row = await (options.on ?? this.pool).query<{ agent: string }>(
				`INSERT INTO ph_sessions (session_id, agent, user_id) VALUES ($1, $2, $3)
				 ON CONFLICT (session_id) DO UPDATE SET agent = ph_sessions.agent RETURNING agent`,
				[id, agent, options.user ?? null],
			);
			if (row.rows[0]?.agent !== agent) throw new Error(`Session ${id} is a ${row.rows[0]?.agent}, not a ${agent}`);
			return this.sessions.get(id);
		},
		/**
		 * Remove a session for good: its history, calls, claim and schedules, in one transaction, then its sandbox when
		 * the harbor was given `sandboxes`. A server running it is refused at its next commit and lets it go; a model
		 * request in flight is not cancelled. Returns whether there was such a session.
		 */
		delete: async (id: string): Promise<boolean> => {
			const { found, sessions } = await deleteSessionTree(this.pool, id);
			for (const session of sessions) await this.#options.sandboxes?.destroy(session);
			return found;
		},
		/** The sessions of `agent` that have work: a run going on, or an input or call not finished yet. */
		busy: async (agent: string): Promise<string[]> => {
			const found = await this.pool.query<{ session_id: string }>(
				`SELECT session_id FROM ph_sessions s WHERE agent = $1
				 AND (active OR EXISTS (SELECT 1 FROM ph_calls c WHERE c.session_id = s.session_id AND c.status IN ('pending', 'parked'))
				      OR EXISTS (SELECT 1 FROM ph_work w WHERE w.session_id = s.session_id AND w.status = 'working' AND w.waiter IS NOT NULL)) ORDER BY session_id`,
				[agent],
			);
			return found.rows.map((row) => row.session_id);
		},
		/**
		 * How much work waits and runs, by agent: what to add or remove servers by. Agents without any are left out, and
		 * so are tasks that wait for their turn under a limit: more servers would not start them.
		 */
		load: async (): Promise<AgentLoad[]> => {
			const found = await this.pool.query<{ agent: string; waiting: number; longest: number; running: number }>(
				`SELECT agent, count(*) FILTER (WHERE waits)::int AS waiting, count(*) FILTER (WHERE NOT waits)::int AS running,
				        coalesce(extract(epoch FROM now() - min(since) FILTER (WHERE waits)) * 1000, 0)::float8 AS longest
				 FROM (SELECT c.agent, ${WAITING} AS waits, c.owner IS NOT NULL AND c.lease_until >= now() AND c.active AS runs,
				              (SELECT min(i.at) FROM ph_calls i WHERE i.session_id = c.session_id AND i.status = 'pending') AS since
				       FROM ph_sessions c) s
				 WHERE waits OR runs GROUP BY agent ORDER BY agent`,
			);
			return found.rows.map(({ agent, waiting, longest, running }) => ({ agent, waiting, longestMs: Math.max(0, Math.round(longest)), running }));
		},
		get: (id: string): Session => ({
			id,
			send: async (content, options) => {
				const input = options?.data === undefined ? content : { content, data: options.data };
				await this.#store(id, INPUT_KIND, input, options?.requestId ?? randomUUID(), options?.on);
			},
			abort: async (options) => void (await this.#call(id, ABORT_KIND, null, { timeoutMs: 60_000, ...options })),
			call: (action, input, options) => {
				if (action.startsWith("ph.")) throw new Error(`${action} is not an action`);
				return this.#call(id, action, input, options);
			},
			ask: (content, options) => this.#call<Answer>(id, ASK_KIND, content, { timeoutMs: 600_000, ...options }),
			follow: (listener) => this.#feed.follow(id, listener),
			watch: (listener) => this.#feed.watch(id, listener),
			transcript: async () => (await this.#feed.snapshot(id)).transcript,
			entries: () => this.#feed.entries(id),
			info: () => this.#info(id),
			usage: () => usageOf(this.pool, id),
		}),
	};

	/**
	 * Inputs sent on a timetable, by whichever server is up when one is due: each due time is delivered once. With
	 * `sessionId` every run is an input to that one session; without, each run gets a session of its own, named
	 * `<schedule id>:<due time>`. A due time that passed while no server ran is delivered once, late, not once per
	 * missed time.
	 */
	readonly schedules = {
		/** Make or change a schedule. Setting the same one again leaves its next due time alone. */
		set: (id: string, schedule: Schedule): Promise<void> => setSchedule(this.pool, id, schedule),
		remove: (id: string): Promise<void> => removeSchedule(this.pool, id),
	};

	/**
	 * Work that outlives whoever started it: an agent's, in a session of its own, or an outside one (an approval, a
	 * question, a job) that ends when someone says so here. Tools start tasks with `session.tasks` on what an agent's
	 * factory gets. Nothing here checks who asks: the app does, before it calls.
	 */
	readonly tasks = {
		/** Start one that no session waits for. With an `id`, starting it twice is harmless. `on` is the caller's own transaction. */
		start: async (
			task: TaskSpec,
			options: { id?: string; on?: Sql; /** Whose it is, and anything to keep with it: `get` and `list` give them back. */ owner?: string; meta?: JsonValue } = {},
		): Promise<string> => {
			const id = options.id ?? newTaskId();
			await startTask(options.on ?? this.pool, task, { id, owner: options.owner, meta: options.meta, limited: limitsRuns(this.#options.atOnce), trace: traceOf(this.#options.telemetry) });
			if (options.on === undefined) this.#host?.kick();
			return id;
		},
		get: async (id: string): Promise<TaskInfo | undefined> => (await getTasks(this.pool, [id])).get(id),
		/** Newest first; with `under`, everything a session's work started, however deep: what a page about it shows. */
		list: (query: TaskQuery = {}): Promise<TaskInfo[]> => listTasks(this.pool, query),
		/** End an outside task with its result. Returns false if it had ended already. */
		complete: async (id: string, value: JsonValue = null): Promise<boolean> => {
			await this.#outside(id);
			return this.#end(id, { status: "done", text: typeof value === "string" ? value : JSON.stringify(value), value });
		},
		/** End an outside task as failed. Returns false if it had ended already. */
		fail: async (id: string, reason: string): Promise<boolean> => {
			await this.#outside(id);
			return this.#end(id, { status: "failed", reason });
		},
		/** Let a held-back tool call run. `by` is kept with it. Returns false if it was decided already. */
		approve: async (id: string, options: { by?: string } = {}): Promise<boolean> => {
			await this.#outside(id, "approval");
			return this.#end(id, { status: "done", text: "approved", value: { allow: true, ...options } });
		},
		/** Refuse a held-back tool call; the model is told `reason`. Returns false if it was decided already. */
		deny: async (id: string, options: { by?: string; reason?: string } = {}): Promise<boolean> => {
			await this.#outside(id, "approval");
			return this.#end(id, { status: "done", text: "denied", value: { allow: false, ...options } });
		},
		/** Stop one, an agent's with all it started. Whoever waits for it is told. Returns false if it had ended already. */
		cancel: (id: string, reason?: string): Promise<boolean> => this.#end(id, { status: "cancelled", ...(reason === undefined ? {} : { reason }) }),
		/** Wait here for its end (default 10 minutes, then `CallTimeout`; the task goes on). */
		wait: async (id: string, options: { timeoutMs?: number } = {}): Promise<TaskOutcome> => {
			const deadline = Date.now() + (options.timeoutMs ?? 600_000);
			for (;;) {
				const announced = this.#announced(id);
				const task = (await getTasks(this.pool, [id])).get(id);
				const left = deadline - Date.now();
				if (task === undefined || task.outcome !== undefined || left <= 0) {
					await announced.within(0);
					if (task === undefined) throw new Error(`No task ${id}`);
					if (task.outcome !== undefined) return task.outcome;
					throw new CallTimeout(`task ${id}`);
				}
				await announced.within(Math.min(left, 1000));
			}
		},
	};

	async #end(id: string, outcome: TaskOutcome): Promise<boolean> {
		const ended = await settleTask(this.pool, id, outcome);
		if (ended) this.#host?.kick();
		return ended;
	}

	/** Only an agent's own run ends an agent's task, and only `approve` and `deny` an approval. */
	async #outside(id: string, kind?: "approval"): Promise<void> {
		const task = (await getTasks(this.pool, [id])).get(id);
		if (task === undefined) throw new Error(`No task ${id}`);
		if (task.agent !== undefined || (task.kind === "approval") !== (kind === "approval")) throw new Error(`Task ${id} is of kind ${task.kind}`);
	}

	async #store(sessionId: string, kind: string, input: unknown, requestId: string, on?: Sql): Promise<string> {
		const stored = await (on ?? this.pool).query<{ id: string }>(
			`WITH new AS (
				INSERT INTO ph_calls (session_id, request_id, kind, input, trace)
				SELECT $1, $2, $3, $4, $5 WHERE EXISTS (SELECT 1 FROM ph_sessions WHERE session_id = $1)
				ON CONFLICT (session_id, request_id) DO NOTHING RETURNING id)
			 SELECT id, pg_notify('${CALLS_CHANNEL}', $1::text) FROM new
			 UNION ALL SELECT id, NULL FROM ph_calls WHERE session_id = $1 AND request_id = $2`,
			[sessionId, requestId, kind, JSON.stringify(input ?? null), traceOf(this.#options.telemetry)],
		);
		const id = stored.rows[0]?.id;
		if (id === undefined) throw new Error(`No session ${sessionId}`);
		// On the caller's transaction, its commit announces it.
		if (on === undefined) this.#host?.kick();
		return id;
	}

	async #call<T>(
		sessionId: string,
		action: string,
		input: unknown,
		options: { requestId?: string; timeoutMs?: number } = {},
	): Promise<T> {
		const id = await this.#store(sessionId, action, input, options.requestId ?? randomUUID());
		const deadline = Date.now() + (options.timeoutMs ?? 30_000);
		for (;;) {
			// Asked for before waiting, so a result announced in between is not missed.
			const announced = this.#announced(id);
			const row = await this.pool.query<{ status: string; result: string | null }>(
				"SELECT status, result FROM ph_calls WHERE id = $1",
				[id],
			);
			const call = row.rows[0];
			if (call === undefined) throw new Error(`Call ${id} is gone`);
			if (call.status === "done") return JSON.parse(call.result ?? "null") as T;
			if (call.status === "failed") throw new ActionFailed(action, JSON.parse(call.result ?? '""') as string);
			const left = deadline - Date.now();
			if (left <= 0) throw new CallTimeout(action);
			// The announcement, or a look once a second in case it was missed.
			await announced.within(Math.min(left, 1000));
		}
	}

	#announced(id: string) {
		let resolve!: () => void;
		const promise = new Promise<void>((done) => {
			resolve = done;
		});
		let waiting = this.#waiting.get(id);
		if (waiting === undefined) this.#waiting.set(id, (waiting = new Set()));
		waiting.add(resolve);
		return {
			within: async (ms: number) => {
				const timer = setTimeout(resolve, ms);
				await promise;
				clearTimeout(timer);
				const left = this.#waiting.get(id);
				left?.delete(resolve);
				if (left?.size === 0) this.#waiting.delete(id);
			},
		};
	}

	#wake(id: string): void {
		for (const resolve of this.#waiting.get(id) ?? []) resolve();
	}

	async #info(id: string): Promise<SessionInfo | undefined> {
		const row = await this.pool.query<{ agent: string; owner: string | null; live: boolean | null; active: boolean }>(
			"SELECT agent, owner, lease_until > now() AS live, active FROM ph_sessions WHERE session_id = $1",
			[id],
		);
		const session = row.rows[0];
		if (session === undefined) return undefined;
		return {
			id,
			agent: session.agent,
			owner: session.live === true ? (session.owner ?? undefined) : undefined,
			active: session.active,
		};
	}
}

export const createHarbor = (options: HarborOptions): Harbor => new Harbor(options);
export type { Answer, FeedEvent, Schedule, SessionView, SessionWatch };
