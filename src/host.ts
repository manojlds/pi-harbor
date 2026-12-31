import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { AssistantEntry, Harness } from "@earendil-works/pi-durable";
import type { CommitOptions, Conversation, EntryRecord, HarnessOptions, TaskId, Tx, Wake } from "@earendil-works/pi-durable";
import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import type { Pool } from "pg";
import { alarmAt } from "./alarm.ts";
import { Gate } from "./gate.ts";
import { deliverDue } from "./schedules.ts";
import { type Also, type Committer as Commits, commitWith, PgStorage } from "./pg-storage.ts";
import { EFFECT_KIND } from "./storage.ts";
import { type HeldTasks, heldTasks, limitsRuns, type RunLimits, settleTask, startHeld, TaskSettled } from "./tasks.ts";
import { textOf } from "./transcript.ts";
import { ModelSizes } from "./usage.ts";
import { checkMaxCost, limitModels, noteSpender, overLimit, reasonOf, type Spending } from "./spending.ts";
import { failed, type HarborTelemetry, parentOf, routed, spanned } from "./telemetry.ts";
import type { TelemetryContext, TelemetrySpan } from "@earendil-works/pi-telemetry";
import { contentModels, type TraceContent } from "./trace-content.ts";
import { costedModels, noteReported, type ReportedCost } from "./reported-cost.ts";

const context = BACKGROUND_CONTEXT;

/** Announced with a session's id when a call for it was stored. */
export const CALLS_CHANNEL = "ph_calls";
/** Announced with a call's id when its action finished. */
export const DONE_CHANNEL = "ph_done";
/** The kind of call that `send()` stores: an input to the session's root conversation. */
export const INPUT_KIND = "ph.input";
/** Begins the request ID of the input that tells a session how its background task ended. */
export const REPORT = "task:";
/** The kind of call that `ask()` stores: an input whose answer is the call's result. */
export const ASK_KIND = "ph.ask";
/** The kind of call that `abort()` stores: stop what the session is doing. */
export const ABORT_KIND = "ph.abort";
/** The kind of call that starts an agent's task in the task's own session: an input whose outcome is the task's. */
export const TASK_KIND = "ph.task";
/** The kind of call that tells a session's sleeping tool call that a task it waits for ended. */
export const SIGNAL_KIND = "ph.signal";

/** What `send()` stores: the text alone, or with the app's own `data` for `onInput`. */
export type StoredInput = string | { readonly content: string; readonly data: JsonValue };

/** What `ask()` resolves with: the answer's text, or why there is none. */
export type Answer = { status: "done"; text: string } | { status: "unanswered"; reason: string };

/** How the run of a sent input ended, for `onSettled`. */
export type Outcome =
	| { status: "done"; text: string; /** The answer as the transcript has it. */ entry: EntryRecord }
	| { status: "unanswered"; /** Pi Durable's reason, such as `aborted`, `model_error` or `turn_limit`. */ reason: string; detail?: JsonValue };

/** An input as `onInput` sees it, in the commit that admits it. */
export interface AdmittedInput {
	readonly sessionId: string;
	readonly root: Conversation;
	readonly requestId: string;
	readonly content: string;
	/** What was given to `send()` with it. */
	readonly data: JsonValue | undefined;
}

/** What an action gets: the session's Harness on the server that holds it. */
export interface ActionContext {
	readonly sessionId: string;
	readonly harness: Harness;
	readonly root: Conversation;
	/** The caller's request ID. An action that is not safe to repeat keys its effect on it. */
	readonly requestId: string;
}

/**
 * Code that runs next to a session's Harness, on whichever server holds the session; other servers reach it with
 * `session.call()`. It runs at least once: a server that dies after running it and before recording the result
 * leaves the call to the next owner. Input and result are JSON.
 */
export type Action = (context: ActionContext, input: unknown) => unknown | Promise<unknown>;

/** One kind of session: what its Harness is opened with. */
export interface AgentDefinition {
	readonly models: HarnessOptions["models"];
	readonly registry: HarnessOptions["registry"];
	/** The model the session's root conversation is created with. */
	readonly model: { readonly provider: string; readonly modelId: string };
	/** What the session's agent is told, after its extensions' prompt sections. Applied when the session is first opened. */
	readonly instructions?: string;
	/** The most model turns one run may take before it ends unanswered. Applied when the session is first opened. */
	readonly maxTurns?: number;
	/**
	 * US dollars a session of this agent may spend in all, with every agent under it. Once reached, their model requests
	 * are refused and their runs end `unanswered` with reason `spending_limit`; what is under way then still ends, so it
	 * goes over by that much. Raise it and the session goes on. Applied whenever a server takes up the session.
	 */
	readonly maxCost?: number;
	/** Harness settings, such as `progress`: how often a streamed answer is committed, so how finely others see it. */
	readonly settings?: HarnessOptions["settings"];
	readonly env?: HarnessOptions["env"];
	readonly actions?: Readonly<Record<string, Action>>;
	/**
	 * Called on the server holding the session when the run of an input sent with `send()` (or by a schedule) has
	 * ended: answered, or not, with the reason (a failed model request, an abort, a turn limit). For what the app must
	 * do when work stops without the agent saying so. It runs at least once per input: a server that dies before it
	 * returns leaves it to the next owner. An error from it is logged and it is not called again.
	 */
	readonly onSettled?: (context: ActionContext, outcome: Outcome) => void | Promise<void>;
	/**
	 * Called inside the commit that admits an input sent with `send()` (or by a schedule), once per input: change the
	 * session for the run it starts, such as its model, effort and tools with Pi Durable's `configure(tx, root.id, ...)`,
	 * or a document. It may write documents only, not entries or tasks. An error from it is logged, and the input is
	 * settled `unanswered` with reason `refused`.
	 */
	readonly onInput?: (tx: Tx, input: AdmittedInput) => void | Promise<void>;
	/**
	 * Called when this server no longer holds the session: close what the definition opened for it, such as a sandbox
	 * connection. `why` is `"idle"` when the session had nothing to do and was let go, still under this server's
	 * claim, so nobody else is using what it opened (the time to stop a sandbox); `"stopped"` when the server is
	 * stopping; `"lost"` when another server took the session or it was deleted.
	 */
	readonly dispose?: (why: "idle" | "stopped" | "lost") => void | Promise<void>;
}

/** The part of a tool's `api` (or an action's `root`) that `transact` commits through. */
type Committer = {
	readonly conversationId?: number;
	readonly id?: number;
	// biome-ignore lint/suspicious/noExplicitAny: every commit-capable handle of Durable fits
	commit(change: (tx: any) => unknown, context: typeof BACKGROUND_CONTEXT): Promise<unknown>;
};

/** What an agent's factory gets: the session it is making the definition for, on this server. */
export interface HeldSession {
	readonly id: string;
	/** Work this session's tools hand to other agents, to people or to other systems, and wait for without holding a server. */
	readonly tasks: HeldTasks;
	/** The `data` of the task this session was made for, if it was made for one that has some. */
	taskData(): Promise<JsonValue | undefined>;
	/**
	 * Change the app's own tables and this session together: `run` writes to Postgres on the connection it gets, and
	 * its writes land in one transaction with a commit of `through` (a tool's `api`, or an action's `root`); `write`
	 * adds to that commit. Neither lands without the other, also when this server lost the session meanwhile.
	 *
	 * `key` names the effect within the session; one that already landed is not run again (`applied: false`), so a
	 * tool passes a key of its call, such as `api.callId`. An error from `run` is thrown to the caller and nothing
	 * changes. The commit records an entry of kind `ph.effect` with the key.
	 */
	transact<T>(
		through: Committer,
		effect: {
			key: string;
			run: (sql: import("pg").PoolClient) => Promise<T>;
			// biome-ignore lint/suspicious/noExplicitAny: Durable's transaction of that commit
			write?: (tx: any) => unknown;
		},
	): Promise<{ applied: true; value: T } | { applied: false }>;
	/**
	 * A commit of `through` (a tool's `api`, a conversation) that carries the app's own SQL: `change` hands writes to
	 * `also`, and they run in the Postgres transaction the commit is written in. Both land or neither does. Unlike
	 * `transact`, the SQL is decided inside the commit, may not be read from, and is not remembered by a key.
	 */
	commit<T>(through: Commits, change: (tx: Tx, also: Also) => T | Promise<T>, context?: Context, options?: CommitOptions): Promise<T>;
}

/** An agent's definition, or a function that makes it for one session: for tools and an `env` that know their session. */
export type AgentFactory = AgentDefinition | ((session: HeldSession) => AgentDefinition | Promise<AgentDefinition>);

export interface HostOptions {
	readonly pool: Pool;
	/** This process as an owner: unique per start, so a restarted server never mistakes old claims for its own. */
	readonly owner: string;
	/** The agents this server can run. It claims only their sessions. */
	readonly agents: ReadonlyMap<string, AgentFactory>;
	/** How long a claim stands without renewal. A dead server's sessions move after this. Default 10 s. */
	readonly leaseMs?: number;
	/** How often this server renews, claims, and looks for calls. Default 500 ms. */
	readonly pollMs?: number;
	/** How long a session with nothing to do stays open here before it is let go. Default 30 s. */
	readonly idleMs?: number;
	/** The most sessions held here at once. Default: no limit. */
	readonly maxSessions?: number;
	/** Whose sessions it takes up by itself, asked anew each time; others only when `run()` names one. Default: all of `agents`. */
	readonly claims?: () => readonly string[];
	/** At most this many sessions claimed per pass. Default 20. */
	readonly claimBatch?: number;
	readonly log?: (event: string, fields: Record<string, unknown>) => void;
	readonly spending?: Spending;
	readonly reportedCost?: ReportedCost;
	readonly atOnce?: RunLimits;
	readonly telemetry?: HarborTelemetry;
	readonly traceContent?: boolean | TraceContent;
}

type Held = {
	readonly sessionId: string;
	/** Its agent's name. */
	readonly name: string;
	readonly agent: AgentDefinition;
	readonly epoch: number;
	readonly harness: Harness;
	readonly gate: Gate;
	readonly root: Conversation;
	/** Makes the inputs admitted within `work` go on in `parent`'s trace. Without telemetry, only `work`. */
	readonly under: <T>(parent: TelemetryContext | undefined, work: () => Promise<T>) => Promise<T>;
	wake: Wake;
	/** When it last had something to do, on this server's clock. */
	busyAt: number;
	/** The writes of its wake state, in order. */
	writes: Promise<void>;
	/** The last of them failed: the row does not say how the session is. */
	unsaid: boolean;
	/** Fires at its earliest sleep's end. With `onWake`, the Harness arms no timer of its own. */
	alarm?: () => void;
	/** Its calls, run one at a time in the order they were stored. */
	calls: Promise<void>;
	/** The calls queued or running here, by id. */
	readonly queued: Set<string>;
	/** The calls that ended here since the waiting ones were last asked for: an answer read before that still names them. */
	readonly ended: Set<string>;
	/** The asks admitted here whose answer is awaited. */
	asks: number;
	/** The asks admitted here, by call id, with their submission: pending in the table until answered, and not to be queued again. */
	readonly admitted: Map<string, number>;
};

/** `onInput` threw: the input was not admitted and will not be. */
class InputRefused extends Error {}
/** A call ended and that could not be stored: it stays pending. */
class SettleFailed extends Error {}

/** That session `c` has work a server could do now, and none is on it. */
export const WAITING = `(c.owner IS NULL OR c.lease_until < now()) AND (c.active OR c.wake_at <= now()
	OR EXISTS (SELECT 1 FROM ph_calls i WHERE i.session_id = c.session_id AND i.status = 'pending'))`;

type CallRow = { id: string; session_id: string; request_id: string; kind: string; input: string; trace: string | null };

/** Reports join the run under way at its next step, all that came by then, instead of a run each. */
const isReport = (call: { kind: string; request_id: string }) => call.kind === INPUT_KIND && call.request_id.startsWith(REPORT);

/**
 * One server's share of the sessions in a Postgres. Any number of hosts run against one database: each claims the
 * sessions that have work and no live owner, drives them with a Pi Durable Harness, runs the calls stored for
 * them, renews its claims, and lets idle sessions go. A host that dies stops renewing, and another one claims its
 * sessions once the lease ran out.
 */
export class SessionHost {
	readonly owner: string;
	readonly #options: HostOptions;
	readonly #leaseMs: number;
	readonly #pollMs: number;
	readonly #idleMs: number;
	readonly #held = new Map<string, Held>();
	/** The sessions `run()` holds here: called once each is let go. */
	readonly #runs = new Map<string, () => void>();
	/** What `run()` is opening. */
	readonly #opening = new Set<Promise<unknown>>();
	readonly #sizes: ModelSizes;
	#timer: NodeJS.Timeout | undefined;
	#pass: Promise<void> | undefined;
	#again = false;
	#stopped = false;
	/** Takes no more sessions, and lets those it has go between two of their steps. */
	#draining = false;

	constructor(options: HostOptions) {
		this.#options = options;
		this.owner = options.owner;
		this.#sizes = new ModelSizes(options.pool);
		this.#leaseMs = options.leaseMs ?? 10_000;
		this.#pollMs = options.pollMs ?? 500;
		this.#idleMs = options.idleMs ?? 30_000;
	}

	start(): void {
		this.#timer = setInterval(() => this.kick(), this.#pollMs);
		this.kick();
	}

	/** Run a pass now, or another one right after the pass that is running. */
	kick(): void {
		if (this.#stopped) return;
		if (this.#pass !== undefined) {
			this.#again = true;
			return;
		}
		this.#pass = this.#runPass()
			.catch((error) => this.#log("pass_failed", { error: String(error) }))
			.finally(() => {
				this.#pass = undefined;
				if (this.#again) {
					this.#again = false;
					this.kick();
				}
			});
	}

	/**
	 * Close every session held here and give them up, so another server continues them at once. With `drainMs`, each is
	 * given up once the model requests and tool calls it has under way ended, or after that long all the same.
	 */
	async stop(options: { drainMs?: number } = {}): Promise<void> {
		if (options.drainMs !== undefined && options.drainMs > 0 && !this.#stopped) await this.#drain(options.drainMs);
		this.#stopped = true;
		clearInterval(this.#timer);
		await Promise.all([this.#pass, ...this.#opening]);
		await Promise.all([...this.#held.values()].map((held) => this.#release(held, "stopped")));
	}

	/** Meanwhile passes go on, without claiming: the claims stay renewed, and an abort still arrives. */
	async #drain(ms: number): Promise<void> {
		const deadline = Date.now() + ms;
		this.#draining = true;
		for (const held of this.#held.values()) held.gate.close();
		await Promise.all([this.#pass, ...this.#opening]); // they may be opening more
		while (this.#held.size > 0 && Date.now() < deadline) {
			await Promise.all(
				[...this.#held.values()].map(async (held) => {
					if ((await this.#between(held)) && this.#held.get(held.sessionId) === held) await this.#release(held, "stopped");
				}),
			);
			if (this.#held.size > 0) await new Promise((resolve) => setTimeout(resolve, Math.min(50, Math.max(0, deadline - Date.now()))));
		}
		if (this.#held.size > 0) this.#log("drain_timeout", { sessions: this.held() });
	}

	/** Whether nothing of the session is under way: all that could run is held at its gate. */
	async #between(held: Held): Promise<boolean> {
		if (held.queued.size > 0) return false;
		try {
			const { tasks } = await held.harness.inspect(context);
			if (tasks.some(({ record, state }) => (state.kind === "running" || state.kind === "pending") && !held.gate.holds(record.id))) return false;
			return held.asks <= (await this.#asleep(held)).length && held.queued.size === 0;
		} catch {
			return true; // closed or failed: there is nothing to wait for
		}
	}

	/** The sessions this server holds now. */
	held(): string[] {
		return [...this.#held.keys()];
	}

	async #runPass(): Promise<void> {
		await this.#renew();
		// Said again until it is stored: others claim a dead server's sessions by it.
		for (const held of this.#held.values()) if (held.unsaid) this.#onWake(held, held.harness.wake());
		if (!this.#draining) await this.#claim();
		await this.#queueCalls();
		if (this.#draining) return;
		await this.#evictIdle();
		if ((await startHeld(this.#options.pool, this.#options.atOnce, (error) => this.#log("run_limit_failed", { error: String(error) }))) > 0) this.kick();
		if ((await deliverDue(this.#options.pool)) > 0) this.kick();
	}

	/** Extend the claims; a session whose claim is gone (this server was too slow, or someone took it) is dropped. */
	async #renew(): Promise<void> {
		if (this.#held.size === 0) return;
		// A row someone has locked, a commit or a delete, is passed over and renewed on a later pass: waiting for it with
		// others locked is how servers and deletes would come to wait for each other. Nobody can claim it meanwhile either.
		const mine = [...this.#held.keys()];
		await this.#options.pool.query(
			`UPDATE ph_sessions SET lease_until = now() + $2 * interval '1 millisecond'
			 WHERE session_id IN (SELECT session_id FROM ph_sessions WHERE owner = $1 AND session_id = ANY($3) FOR NO KEY UPDATE SKIP LOCKED)`,
			[this.owner, this.#leaseMs, mine],
		);
		const renewed = await this.#options.pool.query<{ session_id: string; epoch: string }>("SELECT session_id, epoch FROM ph_sessions WHERE owner = $1 AND session_id = ANY($2)", [this.owner, mine]);
		const standing = new Map(renewed.rows.map((row) => [row.session_id, Number(row.epoch)]));
		for (const held of [...this.#held.values()]) {
			if (standing.get(held.sessionId) === held.epoch) continue;
			this.#log("lost", { session: held.sessionId });
			void this.#drop(held);
			await held.harness.close(context).catch(() => {});
		}
	}

	/**
	 * Claim sessions of this server's agents that have work (a run, a due sleep, a call) and no live owner, as many as
	 * there is room for: work a server left first, then what waits longest.
	 */
	async #claim(): Promise<void> {
		const room = Math.min(this.#options.claimBatch ?? 20, this.#room());
		const agents = this.#claims();
		if (room <= 0 || agents.length === 0) return;
		const claimed = await this.#options.pool.query<{ session_id: string; agent: string; epoch: string }>(
			`UPDATE ph_sessions s SET owner = $1, epoch = s.epoch + 1, lease_until = now() + $2 * interval '1 millisecond'
			 WHERE s.session_id IN (
				SELECT c.session_id FROM ph_sessions c
				WHERE c.agent = ANY($4) AND ${WAITING}
				ORDER BY c.active DESC, (SELECT min(i.id) FROM ph_calls i WHERE i.session_id = c.session_id AND i.status = 'pending') NULLS FIRST, c.session_id LIMIT $3 FOR UPDATE SKIP LOCKED)
			 RETURNING s.session_id, s.agent, s.epoch`,
			[this.owner, this.#leaseMs, room, agents],
		);
		await Promise.all(claimed.rows.map((row) => this.#open(row.session_id, row.agent, Number(row.epoch))));
	}

	/**
	 * Take up this one session and hold it until it has nothing left to do (`idle`), this server stops or `signal` fires
	 * (`stopped`), or it is deleted (`gone`). If another server has it, this waits. One that waits for others is idle: call
	 * this again when it has work. For whoever decides elsewhere where sessions run.
	 */
	async run(sessionId: string, signal?: AbortSignal): Promise<"idle" | "stopped" | "gone"> {
		if (this.#runs.has(sessionId)) throw new Error(`Session ${sessionId} is being run here`);
		for (;;) {
			if (this.#stopped || this.#draining || signal?.aborted) return "stopped";
			const claim = this.#options.pool.query<{ agent: string; epoch: string }>(
				`UPDATE ph_sessions s SET owner = $1, epoch = s.epoch + 1, lease_until = now() + $2 * interval '1 millisecond'
				 WHERE s.session_id IN (SELECT c.session_id FROM ph_sessions c WHERE c.session_id = $3 AND c.agent = ANY($4) AND ${WAITING} FOR UPDATE)
				 RETURNING s.agent, s.epoch`,
				[this.owner, this.#leaseMs, sessionId, [...this.#options.agents.keys()]],
			);
			const left = new Promise<void>((resolve) => this.#runs.set(sessionId, resolve));
			const opening = claim.then(async ({ rows: [row] }) => row && { failed: await this.#open(sessionId, row.agent, Number(row.epoch)) });
			this.#opening.add(opening);
			try {
				const opened = await opening;
				if (opened !== undefined) {
					if (opened.failed !== undefined) throw opened.failed;
					const release = () => {
						const held = this.#held.get(sessionId);
						if (held !== undefined) void this.#release(held, "stopped");
					};
					if (signal?.aborted) release();
					signal?.addEventListener("abort", release, { once: true });
					this.kick();
					await left;
					signal?.removeEventListener("abort", release);
					continue; // something may have come for it meanwhile
				}
			} finally {
				this.#opening.delete(opening);
				this.#runs.delete(sessionId);
			}
			const found = await this.#options.pool.query<{ agent: string; taken: boolean }>("SELECT agent, owner IS NOT NULL AND lease_until >= now() AS taken FROM ph_sessions WHERE session_id = $1", [sessionId]);
			const [there] = found.rows;
			if (there === undefined) return "gone";
			if (!this.#options.agents.has(there.agent)) throw new Error(`Agent ${there.agent} is not defined here`);
			if (!there.taken) return "idle";
			await new Promise((resolve) => setTimeout(resolve, this.#pollMs));
		}
	}

	/** Returns the error that kept it from opening. */
	async #open(sessionId: string, agentName: string, epoch: number): Promise<unknown> {
		try {
			const factory = this.#options.agents.get(agentName);
			if (factory === undefined) throw new Error(`Agent ${agentName} is not defined here`);
			// Inputs whose run was asleep when the session was let go: waited for here again.
			await this.#options.pool.query("UPDATE ph_calls SET status = 'pending' WHERE session_id = $1 AND status = 'parked'", [sessionId]);
			const storage = await PgStorage.open(this.#options.pool, sessionId, {
				epoch,
				onAnswer: (provider, model) => {
					const window = (typeof agent.models === "function" ? agent.models() : agent.models).getModel(provider, model)?.contextWindow;
					this.#sizes.keep(provider, model, window).catch((error: unknown) => this.#log("model_size_failed", { model: `${provider}/${model}`, error: String(error) }));
				},
			});
			const session: HeldSession = {
				id: sessionId,
				taskData: async () => {
					const found = await this.#options.pool.query<{ data: string | null }>("SELECT input::json ->> 'data' AS data FROM ph_work WHERE runs_in = $1 ORDER BY at, id LIMIT 1", [sessionId]);
					return found.rows[0]?.data == null ? undefined : (JSON.parse(found.rows[0].data) as JsonValue);
				},
				tasks: heldTasks(this.#options.pool, sessionId, limitsRuns(this.#options.atOnce), this.#options.telemetry),
				transact: (through, effect) =>
					storage.transact(effect.key, effect.run, (id) =>
						through.commit(async (tx) => {
							await tx.appendEntry(through.conversationId ?? through.id, { kind: EFFECT_KIND, data: { id, key: effect.key } });
							await effect.write?.(tx);
						}, context),
					),
				commit: (through, change, within, options) => commitWith(storage, through, change, within ?? context, options),
			};
			const gate = new Gate();
			const route = this.#options.telemetry === undefined ? undefined : routed(this.#options.telemetry);
			const agent = typeof factory === "function" ? await factory(session) : factory;
			checkMaxCost(agent.maxCost);
			await noteSpender(this.#options.pool, sessionId, agent.maxCost);
			let held: Held | undefined;
			let early: Wake | undefined;
			const harness = await Harness.open(
				storage,
				{
					// As a function, so that models the app looks up anew each time stay so.
					models: () => {
						const costed = costedModels(typeof agent.models === "function" ? agent.models() : agent.models, this.#options.reportedCost, (model, cost) =>
							noteReported(this.#options.pool, sessionId, model, cost).catch((error: unknown) => this.#log("reported_cost_failed", { sessionId, model, error: String(error) })),
						);
						const limited = limitModels(costed, () => overLimit(this.#options.pool, sessionId, this.#options.spending ?? {}));
						const { traceContent } = this.#options;
						return route === undefined || !traceContent ? limited : contentModels(limited, traceContent === true ? {} : traceContent);
					},
					registry: gate.guard(agent.registry),
					settings: { steeringMode: "all", ...agent.settings },
					env: agent.env,
					...(route === undefined ? {} : { telemetry: route.telemetry }),
					onWake: (wake) => {
						if (held === undefined) early = wake;
						else this.#onWake(held, wake);
					},
					onReport: (report) => {
						if (report.kind !== "storage_failed") return;
						// Fenced or the database failed: this view of the session is over. Whoever holds the claim continues.
						this.#log("storage_failed", { session: sessionId, error: String(report.error) });
						if (held !== undefined) void this.#drop(held);
					},
				},
				context,
			);
			const root = await harness.root(context, { agent: { model: agent.model, instructions: agent.instructions, maxTurns: agent.maxTurns } });
			held = {
				sessionId,
				name: agentName,
				agent,
				epoch,
				harness,
				gate,
				root,
				under: (parent, work) => (route === undefined || parent === undefined ? work() : route.under(parent, work)),
				wake: early ?? harness.wake(),
				busyAt: Date.now(),
				writes: Promise.resolve(),
				unsaid: false,
				calls: Promise.resolve(),
				queued: new Set(),
				ended: new Set(),
				asks: 0,
				admitted: new Map(),
			};
			this.#held.set(sessionId, held);
			if (this.#draining) gate.close();
			this.#onWake(held, harness.wake());
			harness.resume(); // work a dead server left, and due sleeps
			this.#log("claimed", { session: sessionId, epoch, seq: storage.lastSeq });
			return undefined;
		} catch (error) {
			// The claim stays until its lease runs out; then anyone, this server included, tries again.
			this.#log("open_failed", { session: sessionId, error: String(error) });
			return error;
		}
	}

	/** Forget a session here, if `held` is still how this server holds it. */
	#drop(held: Held, why: "idle" | "stopped" | "lost" = "lost"): Promise<void> {
		held.alarm?.();
		if (this.#held.get(held.sessionId) !== held) return Promise.resolve();
		this.#held.delete(held.sessionId);
		if (why === "lost") this.#runs.get(held.sessionId)?.();
		return Promise.resolve()
			.then(() => held.agent.dispose?.(why))
			.catch((error) => this.#log("dispose_failed", { session: held.sessionId, error: String(error) }));
	}

	/** Keep the session's row saying whether it has work and when it next wakes: what other servers claim by. */
	#onWake(held: Held, wake: Wake): void {
		held.wake = wake;
		held.busyAt = Date.now();
		held.alarm?.();
		held.alarm = undefined;
		if (wake.at !== undefined && this.#held.get(held.sessionId) === held) {
			held.alarm = alarmAt(wake.at, () => {
				if (this.#held.get(held.sessionId) !== held) return;
				held.busyAt = Date.now();
				held.harness.resume();
			});
		}
		held.writes = held.writes
			.then(() =>
				this.#options.pool.query(
					`UPDATE ph_sessions SET active = $3, wake_at = to_timestamp($4::double precision / 1000)
					 WHERE session_id = $1 AND epoch = $2`,
					[held.sessionId, held.epoch, wake.active, wake.at ?? null],
				),
			)
			.then(
				() => {
					held.unsaid = false;
				},
				(error) => {
					held.unsaid = true;
					this.#log("wake_write_failed", { session: held.sessionId, error: String(error) });
				},
			);
	}

	/** Queue the calls stored for the sessions held here, oldest first, each session's on its own line. */
	async #queueCalls(): Promise<void> {
		if (this.#held.size === 0) return;
		for (const held of this.#held.values()) held.ended.clear();
		const waiting = await this.#options.pool.query<CallRow>(
			`SELECT id, session_id, request_id, kind, input, trace FROM ph_calls
			 WHERE session_id = ANY($1) AND status = 'pending' ORDER BY id`,
			[[...this.#held.keys()]],
		);
		for (const row of waiting.rows) {
			const held = this.#held.get(row.session_id);
			if (held === undefined || held.queued.has(row.id) || held.admitted.has(row.id) || held.ended.has(row.id)) continue;
			held.queued.add(row.id);
			held.busyAt = Date.now();
			held.calls = held.calls.then(() => this.#run(held, row)).finally(() => {
				held.ended.add(row.id);
				held.queued.delete(row.id);
			});
		}
	}

	/** What a call's spans say of it: ids and names, nothing anyone said. */
	#spanOf(held: Held, call: CallRow) {
		return { "pi.harbor.session.id": held.sessionId, "pi.harbor.agent": held.name, "pi.harbor.call.id": call.id, "pi.harbor.call.kind": call.kind };
	}

	/** The parent of a call's spans: the trace it was stored with, or the root. Undefined if nothing is traced. */
	#traceOf(call: CallRow): TelemetryContext | undefined {
		const { telemetry } = this.#options;
		return telemetry === undefined ? undefined : parentOf(telemetry, call.trace);
	}

	async #run(held: Held, call: CallRow): Promise<void> {
		if (this.#held.get(held.sessionId) !== held) return;
		await spanned(this.#traceOf(call), "pi.harbor.call", this.#spanOf(held, call), (span) => this.#runIn(held, call, span));
	}

	async #runIn(held: Held, call: CallRow, span: TelemetrySpan | undefined): Promise<void> {
		const pool = this.#options.pool;
		try {
			// Marked active first: a server that dies right after starting work leaves a row others claim by.
			held.busyAt = Date.now();
			await pool.query("UPDATE ph_sessions SET active = true, trace = coalesce($3, trace) WHERE session_id = $1 AND epoch = $2", [
				held.sessionId,
				held.epoch,
				call.trace,
			]);
			const input: unknown = JSON.parse(call.input);
			if (call.kind === ABORT_KIND) {
				// One task's run: if it is still queued, it alone goes; what others asked of the session goes on.
				const task = (input as { task?: string } | null)?.task;
				const submission = task === undefined ? undefined : await held.root.commit((tx) => tx.submissionByRequest(held.root.id, task), context);
				const left = submission === undefined ? undefined : await held.harness.abortSubmission(submission.id, context);
				if (task === undefined || left === "already_placed") await held.root.abort(context);
				await this.#cancelStray(held);
				await this.#settle(call.id, "done", null);
				return;
			}
			if (call.kind === INPUT_KIND && held.agent.onSettled === undefined) {
				await held.under(span, () => this.#admit(held, call, input as StoredInput));
				// Removed only once admitted: after a crash in between, the request ID makes the second submit a no-op.
				await pool.query("DELETE FROM ph_calls WHERE id = $1", [call.id]);
				return;
			}
			if (call.kind === SIGNAL_KIND) {
				const { waiter, key, id } = input as { waiter: number; key: string; id: string };
				// Whatever it says is final: the call has it, had it already, or ended without it.
				const result = await held.harness.signal(waiter as TaskId, TaskSettled, key, { id }, context);
				if (result === "invalid") this.#log("signal_invalid", { session: held.sessionId, task: id });
				await pool.query("DELETE FROM ph_calls WHERE id = $1", [call.id]);
				return;
			}
			if (call.kind === INPUT_KIND || call.kind === ASK_KIND || call.kind === TASK_KIND) {
				// Admitted here, settled whenever the run ends: the session's other calls do not wait for it. After a
				// crash the next owner comes by again, finds the same submission by its request ID, and waits in turn.
				const ask = call.kind === ASK_KIND;
				const submission = ask
					? await held.under(span, () => held.root.submit({ type: "input", content: input as string, requestId: call.request_id, whenBusy: "followUp" }, context))
					: await held.under(span, () => this.#admit(held, call, input as StoredInput));
				held.asks++;
				held.admitted.set(call.id, submission.id);
				void submission
					.wait(context)
					.then(async (settled): Promise<Outcome> => {
						if (settled.status !== "done" || settled.type !== "input") {
							if (settled.status === "done") return { status: "unanswered", reason: "not an input" };
							return { status: "unanswered", reason: reasonOf(settled.reason, settled.detail), ...(settled.detail === undefined ? {} : { detail: settled.detail }) };
						}
						const entry = (await held.root.commit((tx) => tx.entry(AssistantEntry, settled.answer), context)) as EntryRecord;
						return { status: "done", text: (entry.model ?? []).map((message) => textOf(message.content)).join(""), entry };
					})
					.then(
						async (answer) => {
							if (ask) return this.#settle(call.id, "done", answer.status === "done" ? { status: "done", text: answer.text } : { status: "unanswered", reason: answer.reason });
							await spanned(this.#traceOf(call), "pi.harbor.settled", { ...this.#spanOf(held, call), "pi.harbor.outcome": answer.status, ...(answer.status === "done" ? {} : { "pi.harbor.reason": answer.reason }) }, async (ending) => {
								if (answer.status !== "done" && answer.reason !== "aborted") ending?.setStatus({ status: "error", error: { name: answer.reason, message: typeof answer.detail === "string" ? answer.detail.slice(0, 500) : answer.reason } });
								await this.#settled(held, call, answer);
							});
						},
						// The Harness closed or failed under the wait: the call stays for the next owner.
						() => {},
					)
					// It stays stored, and the next pass takes it up again: its submission is found, ended, and settled.
					.catch((error) => {
						held.admitted.delete(call.id);
						this.#log("settle_failed", { session: held.sessionId, error: String(error) });
					})
					.finally(() => {
						held.asks--;
						held.busyAt = Date.now();
					});
				return;
			}
			const action = held.agent.actions?.[call.kind];
			if (action === undefined) throw new Error(`Unknown action ${call.kind}`);
			const result = await action(
				{ sessionId: held.sessionId, harness: held.harness, root: held.root, requestId: call.request_id },
				input,
			);
			await this.#settle(call.id, "done", result ?? null);
		} catch (error) {
			if (error instanceof SettleFailed) return;
			// A session lost meanwhile failed for that reason: the call stays pending for whoever holds it now.
			if (this.#held.get(held.sessionId) !== held) return;
			this.#log("call_failed", { session: held.sessionId, kind: call.kind, error: String(error) });
			failed(span, "CallFailed", error);
			if (error instanceof InputRefused) await this.#settled(held, call, { status: "unanswered", reason: "refused", detail: error.message }).catch(() => {});
			if (![INPUT_KIND, ASK_KIND, TASK_KIND, SIGNAL_KIND].includes(call.kind)) await this.#settle(call.id, "failed", String((error as Error).message ?? error)).catch(() => {});
		} finally {
			held.busyAt = Date.now();
			// The row was marked active before it was known whether there is work: say how it is.
			if (this.#held.get(held.sessionId) === held) this.#onWake(held, held.harness.wake());
		}
	}

	/** Admit a sent input, `onInput` first in the same commit. One that was admitted before a crash is found, not repeated. */
	async #admit(held: Held, call: CallRow, input: StoredInput) {
		const { content, data } = typeof input === "string" ? { content: input, data: undefined } : input;
		const { onInput } = held.agent;
		const draft = { type: "input", content, requestId: call.request_id, ...(isReport(call) ? { whenBusy: "steer", onAbort: "keep" } as const : { whenBusy: "followUp" } as const) } as const;
		if (onInput === undefined) return held.root.submit(draft, context);
		const id = await held.root.commit(async (tx) => {
			const before = await tx.submissionByRequest(held.root.id, call.request_id);
			if (before !== undefined) return before.id;
			try {
				await onInput(tx, { sessionId: held.sessionId, root: held.root, requestId: call.request_id, content, data });
			} catch (error) {
				throw new InputRefused(String((error as Error)?.message ?? error));
			}
			return held.root.admit(tx, draft);
		}, context);
		held.harness.resume();
		const submission = await held.harness.submission(id, context);
		if (submission === undefined) throw new Error(`Submission ${id} is gone`);
		return submission;
	}

	/** Tell the app how a sent input ended, then forget the input: a server that dies in between leaves it to the next owner. */
	async #settled(held: Held, call: CallRow, outcome: Outcome): Promise<void> {
		try {
			await held.agent.onSettled?.({ sessionId: held.sessionId, harness: held.harness, root: held.root, requestId: call.request_id }, outcome);
		} catch (error) {
			// Lost or closed under it: not the app's answer. The input stays for whoever holds the session next.
			if (this.#held.get(held.sessionId) !== held) return;
			this.#log("on_settled_failed", { session: held.sessionId, error: String(error) });
		}
		if (call.kind === TASK_KIND) {
			const { reason, detail } = outcome.status === "done" ? {} : outcome;
			await settleTask(
				this.#options.pool,
				call.request_id,
				outcome.status === "done"
					? { status: "done", text: outcome.text }
					: reason === "aborted"
						? { status: "cancelled", reason }
						: { status: "failed", reason: reason ?? "unknown", ...(detail === undefined ? {} : { detail }) },
			);
		}
		await this.#options.pool.query("DELETE FROM ph_calls WHERE id = $1", [call.id]);
	}

	async #settle(id: string, status: "done" | "failed", result: unknown): Promise<void> {
		for (let tries = 1; ; tries++) {
			try {
				await this.#options.pool.query(
					`WITH settled AS (UPDATE ph_calls SET status = $2, result = $3 WHERE id = $1 AND status = 'pending' RETURNING id)
					 SELECT pg_notify('${DONE_CHANNEL}', id::text) FROM settled`,
					[id, status, JSON.stringify(result)],
				);
				return;
			} catch (error) {
				this.#log("settle_failed", { call: id, error: String(error) });
				// Tried again here first: a call left unsettled is run again.
				if (tries === 5) throw new SettleFailed(`Call ${id} could not be settled`, { cause: error });
				await new Promise((resolve) => setTimeout(resolve, 50 * 2 ** tries));
			}
		}
	}

	#claims(): readonly string[] {
		return this.#options.claims?.() ?? [...this.#options.agents.keys()];
	}

	#room(): number {
		return (this.#options.maxSessions ?? Number.POSITIVE_INFINITY) - this.#held.size;
	}

	/**
	 * Let go of sessions that had nothing to do for `idleMs`: their memory is freed, and a sleep's wake time stays. When
	 * there is no room for work that waits, those that only wait themselves go at once.
	 */
	async #evictIdle(): Promise<void> {
		const crowded =
			this.#room() <= 0 &&
			(await this.#options.pool.query(`SELECT 1 FROM ph_sessions c WHERE c.agent = ANY($1) AND ${WAITING} LIMIT 1`, [this.#claims()])).rows.length > 0;
		// Whoever runs one session waits for it to end.
		const after = (held: Held) => (crowded ? 0 : this.#runs.has(held.sessionId) ? Math.min(200, this.#idleMs) : this.#idleMs);
		const idle = (held: Held) => !held.wake.active && held.queued.size === 0 && Date.now() - held.busyAt >= after(held);
		for (const held of [...this.#held.values()]) {
			if (!idle(held)) continue;
			await this.#cancelStray(held);
			// An input whose run sleeps does not keep the session here. One that ended is still being seen to.
			if (held.asks > (await this.#asleep(held)).length) continue;
			if (this.#held.get(held.sessionId) === held && idle(held)) await this.#release(held, "idle");
		}
		if (crowded && this.#room() > 0) this.kick();
	}

	/** The calls admitted here whose run has not ended: while the Harness is not active, those wait for something. */
	async #asleep(held: Held): Promise<string[]> {
		if (held.asks === 0) return [];
		const open = new Set<number>((await held.harness.inspect(context)).submissions.map((submission) => submission.id));
		return [...held.admitted].filter(([, submission]) => open.has(submission)).map(([call]) => call);
	}

	/** Cancel the tasks that tool calls of this session waited for and that no live call waits for any more. */
	async #cancelStray(held: Held): Promise<void> {
		const pool = this.#options.pool;
		// Read before asking who is alive: a call is alive when it starts its task.
		const waited = await pool.query<{ id: string; waiter: string }>("SELECT id, waiter FROM ph_work WHERE session_id = $1 AND status = 'working' AND waiter IS NOT NULL ORDER BY held DESC", [held.sessionId]);
		if (waited.rows.length === 0) return;
		const alive = new Set<number>((await held.harness.inspect(context)).tasks.map((task) => task.record.id));
		for (const row of waited.rows) if (!alive.has(Number(row.waiter))) await settleTask(pool, row.id, { status: "cancelled", reason: "aborted" }, held);
	}

	async #release(held: Held, why: "idle" | "stopped"): Promise<void> {
		const disposed = this.#drop(held, why);
		await held.calls.catch(() => {});
		// Let go, a session is claimed again for a stored call: not for these, whose run sleeps, but for what wakes it.
		const asleep = why === "idle" ? await this.#asleep(held).catch(() => []) : [];
		await held.harness.close(context).catch(() => {});
		await held.writes;
		// Before the claim is given up: until then no other server uses what the definition opened.
		await disposed;
		await this.#options.pool
			// `active` as the Harness last said it: a call marks it true before it knows whether there is work.
			.query(
				`WITH freed AS (
					UPDATE ph_sessions SET owner = NULL, lease_until = NULL, active = $4 WHERE session_id = $1 AND owner = $2 AND epoch = $3
					RETURNING session_id)
				 UPDATE ph_calls SET status = 'parked' WHERE id = ANY($5) AND status = 'pending' AND session_id IN (SELECT session_id FROM freed)`,
				[held.sessionId, this.owner, held.epoch, held.wake.active, asleep],
			)
			.catch(() => {});
		this.#log("released", { session: held.sessionId });
		this.#runs.get(held.sessionId)?.();
	}

	#log(event: string, fields: Record<string, unknown>): void {
		this.#options.log?.(event, { host: this.owner, ...fields });
	}
}
