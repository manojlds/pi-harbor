import { createHash, randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import { defineExtension, defineSignal, defineTool, hook, ToolTask } from "@earendil-works/pi-durable";
import type { SignalKey, SignalState, SignalToken, TaskId } from "@earendil-works/pi-durable";
import { bool, obj, oneOf, opt, str } from "@earendil-works/pi-schema";
import type { ClientBase, Pool } from "pg";
import { ABORT_KIND, CALLS_CHANNEL, DONE_CHANNEL, INPUT_KIND, REPORT, SIGNAL_KIND, TASK_KIND } from "./host.ts";
import { type HarborTelemetry, traceOf } from "./telemetry.ts";

type Sql = Pick<ClientBase, "query">;
type JsonObject = { readonly [key: string]: JsonValue };

/** How deep tasks may start tasks: an agent that keeps handing its work to another one is stopped here. */
const MAX_DEPTH = 10;

/** How a task ended. */
export type TaskOutcome =
	| { readonly status: "done"; /** The answer, or `value` as text. */ readonly text: string; /** What `complete()` was given. */ readonly value?: JsonValue }
	| { readonly status: "failed"; /** Such as `model_error`, `turn_limit`, `refused` or `deleted`. */ readonly reason: string; readonly detail?: JsonValue }
	| { readonly status: "cancelled"; readonly reason?: string };

/** Work an agent of this harbor does, in a session of its own whose id is the task's, or in one that is there. */
export interface AgentTask {
	readonly agent: string;
	readonly content: string;
	/** Handed to the agent's `onInput`. */
	readonly data?: JsonValue;
	/**
	 * Go on in this session of the agent, such as an earlier task's: it knows what was said there. If it is busy, the
	 * task waits its turn. Check that whoever asks may use it: pi-harbor does not.
	 */
	readonly session?: string;
	/** What it is called where people see it. Default: the agent's name. */
	readonly label?: string;
	readonly kind?: never;
}

/** Work done elsewhere (a person, a job, another service), which ends when someone calls `harbor.tasks.complete()` or `fail()`. */
export interface OutsideTask {
	/** The app's own name for this kind of work, such as `question`; `agent` is taken. */
	readonly kind: string;
	/** What whoever does it needs to know. */
	readonly data?: JsonValue;
	readonly label?: string;
	readonly agent?: never;
}
export type TaskSpec = AgentTask | OutsideTask;

/** Tasks that share limits, such as all that one script starts. */
export interface TaskGroup {
	readonly id: string;
	/** How many of them run at once; the others wait their turn, oldest first. */
	readonly atOnce: number;
	/** How many may be started in all. One more is refused with an error. */
	readonly limit: number;
}

export interface TaskInfo {
	readonly id: string;
	/** `agent`, `approval`, or the app's own. */
	readonly kind: string;
	readonly label: string;
	/** The session that started it, if one did. */
	readonly sessionId: string | undefined;
	/** The agent doing it. */
	readonly agent: string | undefined;
	/** The session the agent does it in. */
	readonly runsIn: string | undefined;
	/** For an agent what it was sent (`{ content, data }`), otherwise the `data` it was started with. */
	readonly input: JsonValue;
	readonly status: "working" | TaskOutcome["status"];
	/** Whether it still waits for its turn, in its group or under the harbor's `atOnce`. */
	readonly queued: boolean;
	/** Once it ended. */
	readonly outcome: TaskOutcome | undefined;
	readonly startedAt: Date;
	readonly endedAt: Date | undefined;
	/** Who it was started for, as given to `harbor.tasks.start()`. */
	readonly owner: string | undefined;
	/** What was given to `harbor.tasks.start()` to keep with it. */
	readonly meta: JsonValue | undefined;
}

/** What is delivered to the waiting call: the task's id. Its outcome is read from its row. */
export const TaskSettled = defineSignal({ name: "ph.task-settled", version: 1, schema: obj({ id: str() }) });

/** What a parked call returns to Pi Durable. */
export type Park = { readonly kind: "sleep"; readonly signals: readonly SignalKey<{ id: string }>[]; readonly until?: number };

/** The part of a tool's `api`, or of a `beforeTool` hook's, that waiting uses. */
export interface Waiter {
	readonly taskId: TaskId;
	now(): number;
	memo<T extends JsonValue>(name: string, candidate: T, context: Context): Promise<T>;
	readSignal<T>(token: SignalToken<T>, key: string, context: Context): Promise<SignalState<T> | undefined>;
}

export interface HeldTasks {
	/**
	 * Start tasks and wait for them all without holding anything: while some are working, `park` is what the tool must
	 * return at once. Its `execute` runs again as each one ends, calls this again the same way, and gets `outcomes`
	 * when the last one has. The tool must be `replay: "safe"`.
	 *
	 * Each task has a key, its name within this tool call: a rerun finds the task it started before. Tasks still
	 * working after `timeoutMs` are cancelled, with reason `timeout`, and so are those of a call that is stopped.
	 */
	run<K extends string>(
		api: Waiter,
		tasks: Readonly<Record<K, TaskSpec>>,
		context: Context,
		options?: { readonly timeoutMs?: number; /** Limits these tasks share with others of the same group. The timeout counts the wait for a turn. */ readonly group?: TaskGroup },
	): Promise<{ readonly park: Park; readonly outcomes?: never } | { readonly park?: never; readonly outcomes: Record<K, TaskOutcome> }>;
	/**
	 * Start a task and go on without it. When it ends, its outcome arrives as an input to this session, with
	 * `data: { taskId }`. Stopping this session's run does not stop it. Returns its id.
	 */
	background(api: Pick<Waiter, "taskId">, key: string, task: TaskSpec, /** The tool call's, for the task to go on in its trace. */ context?: Context): Promise<string>;
	/** Cancel tasks this call started with `run`: for a tool's `cancel`, so they stop at once and not only when they are found to be stray. */
	cancel(api: Pick<Waiter, "taskId">, keys: readonly string[], /** Also cancel what still waits for its turn in this group, first, so that none of it starts in the place of these. */ groupId?: string): Promise<void>;
}

/** The same call and key is the same task, however often it is started. */
const taskIdOf = (sessionId: string, waiter: TaskId, key: string): string =>
	`task-${createHash("sha256").update(JSON.stringify([sessionId, waiter, key])).digest("hex").slice(0, 32)}`;

export interface StartOptions {
	readonly id: string;
	readonly sessionId?: string;
	/** Who is told when it ends: the Pi Durable task sleeping on `key`, or the session, as an input. */
	readonly notify?: { readonly waiter: TaskId; readonly key: string } | "input";
	readonly owner?: string;
	readonly meta?: JsonValue;
	readonly group?: TaskGroup;
	/** It takes its turn under the harbor's `RunLimits`. */
	readonly limited?: boolean;
	/** The trace it goes on in, as `traceOf` gives it. */
	readonly trace?: string | null;
}

/**
 * How many agents may work at once on tasks: those a session, a script, `tasks.start()` or an MCP client starts. More
 * wait their turn. One that waits, for agents it started or for people, does not count, or agents waiting for others
 * could take every place those need. Going on after that it counts again, so for a while there can be more than this.
 */
export interface RunLimits {
	/** For each user: the task's `owner`, or whom the session that started it is for. A function says it per user, undefined for no limit. */
	readonly perUser?: number | ((user: string) => number | undefined | Promise<number | undefined>);
	/** For everything in this harbor together. Users take turns: whoever has the fewest at work is next. */
	readonly total?: number;
}
const places = (count: number): number => {
	if (!Number.isInteger(count) || count < 1) throw new Error("atOnce needs whole numbers of 1 or more");
	return count;
};
export const checkRunLimits = ({ perUser, total }: RunLimits): void => {
	if (typeof perUser === "number") places(perUser);
	if (total !== undefined) places(total);
};
export const limitsRuns = (limits: RunLimits | undefined): boolean => limits?.perUser !== undefined || limits?.total !== undefined;

/** Store a task and, for an agent, its session and input, in one statement. One that exists is left as it is. */
export async function startTask(sql: Sql, task: TaskSpec, { id, sessionId, notify, owner, meta, group, limited = false, trace = null }: StartOptions): Promise<void> {
	if (task.agent === undefined && (task.kind === "agent" || task.kind === "")) throw new Error(`A task's kind cannot be "${task.kind}"`);
	const input = task.agent === undefined ? (task.data ?? null) : { content: task.content, ...(task.data === undefined ? {} : { data: task.data }) };
	if (task.agent !== undefined && task.session !== undefined) {
		const found = await sql.query<{ agent: string }>("SELECT agent FROM ph_sessions WHERE session_id = $1", [task.session]);
		if (found.rows[0]?.agent !== task.agent) throw new Error(`No session ${task.session} of ${task.agent}`);
	}
	const waiting = typeof notify === "object" ? notify : undefined;
	const started = await sql.query<{ depth: number }>(
		// A session that is being deleted starts nothing: this waits for the delete, and then finds no session.
		`WITH starter AS (SELECT 1 FROM ph_sessions WHERE session_id = $2 FOR KEY SHARE),
		 parent AS (SELECT coalesce((SELECT max(depth) FROM ph_work WHERE runs_in = $2), 0) + 1 AS depth),
		 new AS (
			INSERT INTO ph_work (id, session_id, kind, agent, label, input, waiter, key, notify, owner, meta, runs_in, group_id, at_once, held, user_id, trace, depth)
			SELECT $1, $2, $3, $4, $5, $6, $7::bigint, $8, $9, $11, $12, $13, $14, $15::integer, $14::text IS NOT NULL OR $16, coalesce($11, (SELECT user_id FROM ph_sessions WHERE session_id = $2)), $17, depth FROM parent WHERE depth <= $10::bigint AND ($2::text IS NULL OR EXISTS (SELECT 1 FROM starter))
			ON CONFLICT (id) DO NOTHING RETURNING id, agent, input, runs_in, held, trace),
		 made AS (INSERT INTO ph_sessions (session_id, agent) SELECT runs_in, agent FROM new WHERE agent IS NOT NULL AND NOT held ON CONFLICT DO NOTHING),
		 sent AS (
			INSERT INTO ph_calls (session_id, request_id, kind, input, trace) SELECT runs_in, id, '${TASK_KIND}', input, trace FROM new WHERE agent IS NOT NULL AND NOT held
			RETURNING session_id)
		 -- Servers look for held tasks whose turn has come when they are called.
		 SELECT depth, (SELECT pg_notify('${CALLS_CHANNEL}', CASE WHEN held THEN '' ELSE runs_in END) FROM new WHERE agent IS NOT NULL) FROM parent`,
		[
			id,
			sessionId ?? null,
			task.agent === undefined ? task.kind : "agent",
			task.agent ?? null,
			task.label ?? task.agent ?? task.kind,
			JSON.stringify(input),
			waiting?.waiter ?? null,
			waiting?.key ?? null,
			notify === undefined ? null : waiting === undefined ? "input" : "signal",
			sessionId === undefined ? Number.MAX_SAFE_INTEGER : MAX_DEPTH,
			owner ?? null,
			meta === undefined ? null : JSON.stringify(meta),
			task.agent === undefined ? null : (task.session ?? id),
			group?.id ?? null,
			group?.atOnce ?? null,
			limited && task.agent !== undefined,
			trace,
		],
	);
	if (sessionId !== undefined && (started.rows[0]?.depth ?? 0) > MAX_DEPTH) throw new Error(`Tasks are nested more than ${MAX_DEPTH} deep`);
}

/** Start a task of a group, unless the group has had all it may: counted and stored under one lock. */
async function startInGroup(pool: Pool, task: AgentTask, options: StartOptions & { readonly group: TaskGroup }): Promise<void> {
	const { id, group } = options;
	const client = await pool.connect();
	try {
		await client.query("BEGIN");
		await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 7274002))", [group.id]);
		const found = await client.query<{ others: number; there: boolean }>("SELECT count(*)::int AS others, coalesce(bool_or(id = $2), false) AS there FROM ph_work WHERE group_id = $1", [group.id, id]);
		const { others, there } = found.rows[0] as { others: number; there: boolean };
		if (!there) {
			if (others >= group.limit) throw new Error(`All ${group.limit} agent runs allowed here are used`);
			await startTask(client, task, options);
		}
		await client.query("COMMIT");
	} catch (error) {
		await client.query("ROLLBACK").catch(() => {});
		throw error;
	} finally {
		client.release();
	}
}

/**
 * Start the held tasks whose turn has come. Every server does this on every pass, so no crash between a task's end and
 * the next one's start leaves a group standing. Returns how many started.
 */
export async function startHeld(pool: Pool, limits: RunLimits = {}, onerror: (error: unknown) => void = () => {}): Promise<number> {
	// Most passes find nothing: look first without a transaction.
	if ((await pool.query("SELECT 1 FROM ph_work WHERE held AND status = 'working' LIMIT 1")).rowCount === 0) return 0;
	const { perUser, total } = limits;
	const limitOf: Record<string, number> = {};
	if (perUser !== undefined) {
		const users = await pool.query<{ user_id: string }>("SELECT DISTINCT user_id FROM ph_work WHERE held AND status = 'working' AND user_id IS NOT NULL");
		await Promise.all(
			users.rows.map(async ({ user_id: user }) => {
				try {
					const limit = typeof perUser === "function" ? await perUser(user) : perUser;
					if (limit !== undefined) limitOf[user] = places(limit);
				} catch (error) {
					// Nothing of this user starts until it can be said how much may.
					limitOf[user] = 0;
					onerror(error);
				}
			}),
		);
	}
	const client = await pool.connect();
	try {
		await client.query("BEGIN");
		// One server at a time, or two would each fill the same free place. The others find what is left on their next pass.
		const lock = await client.query<{ got: boolean }>("SELECT pg_try_advisory_xact_lock($1) AS got", [7274003]);
		let started = 0;
		if (lock.rows[0]?.got) {
			const rows = await client.query(
				`WITH queue AS (
					SELECT id, session_id, group_id, user_id, depth, at, row_number() OVER (PARTITION BY group_id ORDER BY at, id) AS place FROM ph_work WHERE held AND status = 'working'),
				 room AS (
					SELECT group_id, max(at_once) - count(*) FILTER (WHERE NOT held AND status = 'working') AS free FROM ph_work
					WHERE group_id IN (SELECT group_id FROM queue) GROUP BY group_id),
				 -- A session that is being deleted starts nothing, and one that is not cannot be deleted until this is stored.
				 starter AS (SELECT session_id FROM ph_sessions WHERE session_id IN (SELECT session_id FROM queue) FOR KEY SHARE SKIP LOCKED),
				 -- At work: started, and not waiting for a task of its own.
				 busy AS (
					SELECT w.user_id, count(*) AS runs FROM ph_work w
					WHERE $1 AND w.status = 'working' AND w.agent IS NOT NULL AND NOT w.held
					  AND NOT EXISTS (SELECT 1 FROM ph_work c WHERE c.session_id = w.runs_in AND c.status = 'working' AND c.waiter IS NOT NULL)
					GROUP BY w.user_id),
				 -- What its group lets start, then of that what its user may, then of that what fits in all. The deepest first, so
				 -- that what was begun ends before more is.
				 ready AS (
					SELECT q.id, q.user_id, q.at, coalesce(b.runs, 0) + row_number() OVER (PARTITION BY q.user_id ORDER BY q.depth DESC, q.at, q.id) AS nth
					FROM queue q LEFT JOIN room r ON r.group_id = q.group_id LEFT JOIN busy b ON b.user_id IS NOT DISTINCT FROM q.user_id
					WHERE (q.group_id IS NULL OR q.place <= r.free) AND (q.session_id IS NULL OR q.session_id IN (SELECT session_id FROM starter))),
				 allowed AS (
					SELECT id, row_number() OVER (ORDER BY nth, at, id) AS place FROM ready
					WHERE user_id IS NULL OR NOT $2::jsonb ? user_id OR nth <= ($2::jsonb ->> user_id)::integer),
				 new AS (
					UPDATE ph_work SET held = false WHERE status = 'working' AND held
					  AND id IN (SELECT id FROM allowed WHERE $3::integer IS NULL OR place <= $3::integer - (SELECT coalesce(sum(runs), 0) FROM busy))
					RETURNING id, agent, input, runs_in, trace),
				 made AS (INSERT INTO ph_sessions (session_id, agent) SELECT runs_in, agent FROM new ON CONFLICT DO NOTHING),
				 sent AS (INSERT INTO ph_calls (session_id, request_id, kind, input, trace) SELECT runs_in, id, '${TASK_KIND}', input, trace FROM new RETURNING session_id)
				 SELECT pg_notify('${CALLS_CHANNEL}', session_id) FROM sent`,
				[limitsRuns(limits), JSON.stringify(limitOf), total ?? null],
			);
			started = rows.rows.length;
		}
		await client.query("COMMIT");
		return started;
	} catch (error) {
		await client.query("ROLLBACK").catch(() => {});
		throw error;
	} finally {
		client.release();
	}
}

/**
 * End a task that is still working: its outcome, and the word to whoever waits for it, are one statement, so neither
 * is lost without the other. The word is a stored call, which the server holding the waiting session delivers, or
 * which gets that session claimed. Cancelling an agent's task also stops its session. Returns whether it was working.
 *
 * With `heldBy`, only while that claim on the starting session stands.
 */
export async function settleTask(sql: Sql, id: string, outcome: TaskOutcome, heldBy?: { readonly epoch: number }): Promise<boolean> {
	const told =
		outcome.status === "done" ? `finished:\n\n${outcome.text}` : outcome.status === "failed" ? `failed: ${outcome.reason}` : `was cancelled${outcome.reason === undefined ? "" : `: ${outcome.reason}`}`;
	const settled = await sql.query(
		`WITH ended AS (
			UPDATE ph_work w SET status = $2, outcome = $3, settled_at = now()
			WHERE id = $1 AND status = 'working'
			  AND ($5::bigint IS NULL OR EXISTS (SELECT 1 FROM ph_sessions s WHERE s.session_id = w.session_id AND s.epoch = $5))
			RETURNING id, session_id, runs_in, label, waiter, key, notify, held, trace),
		 told AS (
			INSERT INTO ph_calls (session_id, request_id, kind, input, trace)
			SELECT session_id, '${REPORT}' || id,
				CASE notify WHEN 'signal' THEN '${SIGNAL_KIND}' ELSE '${INPUT_KIND}' END,
				CASE notify WHEN 'signal' THEN json_build_object('waiter', waiter, 'key', key, 'id', id)::text
					ELSE json_build_object('content', 'Background task "' || label || '" ' || $4::text, 'data', json_build_object('taskId', id))::text END,
				trace
			FROM ended WHERE notify IS NOT NULL AND EXISTS (SELECT 1 FROM ph_sessions s WHERE s.session_id = ended.session_id)
			ON CONFLICT (session_id, request_id) DO NOTHING RETURNING session_id),
		 stopped AS (
			INSERT INTO ph_calls (session_id, request_id, kind, input, trace)
			SELECT runs_in, 'cancel:' || id, '${ABORT_KIND}', json_build_object('task', id)::text, trace FROM ended WHERE runs_in IS NOT NULL AND NOT held AND $2 = 'cancelled'
			ON CONFLICT (session_id, request_id) DO NOTHING RETURNING session_id)
		 SELECT pg_notify('${DONE_CHANNEL}', id) FROM ended
		 UNION ALL SELECT pg_notify('${CALLS_CHANNEL}', session_id) FROM told
		 UNION ALL SELECT pg_notify('${CALLS_CHANNEL}', session_id) FROM stopped
		 -- Its place is free.
		 UNION ALL SELECT pg_notify('${CALLS_CHANNEL}', '') FROM ended WHERE runs_in IS NOT NULL AND EXISTS (SELECT 1 FROM ph_work WHERE held AND status = 'working')`,
		// Postgres text holds no NUL; JSON escapes it, the plain text does not.
		[id, outcome.status, JSON.stringify(outcome), told.replaceAll("\0", ""), heldBy?.epoch ?? null],
	);
	return settled.rows.length > 0;
}

type Row = { id: string; session_id: string | null; kind: string; agent: string | null; runs_in: string | null; label: string; input: string; status: TaskInfo["status"]; outcome: string | null; at: Date; settled_at: Date | null; owner: string | null; meta: string | null; held: boolean };
const infoOf = (row: Row): TaskInfo => ({
	id: row.id,
	kind: row.kind,
	label: row.label,
	sessionId: row.session_id ?? undefined,
	agent: row.agent ?? undefined,
	runsIn: row.runs_in ?? undefined,
	input: JSON.parse(row.input) as JsonValue,
	status: row.status,
	queued: row.held && row.status === "working",
	outcome: row.outcome === null ? undefined : (JSON.parse(row.outcome) as TaskOutcome),
	startedAt: row.at,
	endedAt: row.settled_at ?? undefined,
	owner: row.owner ?? undefined,
	meta: row.meta === null ? undefined : (JSON.parse(row.meta) as JsonValue),
});
const COLUMNS = "id, session_id, kind, agent, runs_in, label, input, status, outcome, at, settled_at, owner, meta, held";

export async function getTasks(sql: Sql, ids: readonly string[]): Promise<Map<string, TaskInfo>> {
	const rows = await sql.query<Row>(`SELECT ${COLUMNS} FROM ph_work WHERE id = ANY($1)`, [ids]);
	return new Map(rows.rows.map((row) => [row.id, infoOf(row)]));
}

export interface TaskQuery {
	/** Only those this session started, and those their agents started in turn. */
	readonly under?: string;
	readonly status?: TaskInfo["status"];
	readonly kind?: string;
	/** Default 100, newest first. */
	readonly limit?: number;
}

export async function listTasks(sql: Sql, query: TaskQuery): Promise<TaskInfo[]> {
	const rows = await sql.query<Row>(
		`WITH RECURSIVE tree AS (
			SELECT id, runs_in FROM ph_work WHERE session_id = $1
			UNION SELECT w.id, w.runs_in FROM ph_work w JOIN tree t ON w.session_id = t.runs_in)
		 SELECT ${COLUMNS} FROM ph_work
		 WHERE ($1::text IS NULL OR id IN (SELECT id FROM tree)) AND ($2::text IS NULL OR status = $2) AND ($3::text IS NULL OR kind = $3)
		 ORDER BY at DESC, id LIMIT $4`,
		[query.under ?? null, query.status ?? null, query.kind ?? null, query.limit ?? 100],
	);
	return rows.rows.map(infoOf);
}

async function cancelQueued(pool: Pool, groupId: string): Promise<void> {
	const queued = await pool.query<{ id: string }>("SELECT id FROM ph_work WHERE group_id = $1 AND held AND status = 'working' ORDER BY at DESC, id DESC", [groupId]);
	for (const { id } of queued.rows) await settleTask(pool, id, { status: "cancelled", reason: "aborted" });
}

export function heldTasks(sql: Pool, sessionId: string, limited = false, telemetry?: HarborTelemetry): HeldTasks {
	return {
		run: async <K extends string>(api: Waiter, tasks: Readonly<Record<K, TaskSpec>>, context: Context, options: { readonly timeoutMs?: number; readonly group?: TaskGroup } = {}) => {
			const ids = new Map<K, string>();
			const waiting: K[] = [];
			for (const [key, task] of Object.entries(tasks) as [K, TaskSpec][]) {
				const id = taskIdOf(sessionId, api.taskId, key);
				ids.set(key, id);
				const state = await api.readSignal(TaskSettled, key, context);
				if (state === undefined) {
					const start = { id, sessionId, notify: { waiter: api.taskId, key }, limited, trace: traceOf(telemetry, context.telemetry) };
					if (options.group !== undefined && task.agent !== undefined) await startInGroup(sql, task, { ...start, group: options.group });
					else await startTask(sql, task, start);
					waiting.push(key);
				} else if (state.kind === "expired") await settleTask(sql, id, { status: "cancelled", reason: "timeout" });
			}
			if (waiting.length > 0) {
				// One deadline for the call, whatever wakes it before.
				const names = [...ids.keys()].sort().join(",");
				const until = options.timeoutMs === undefined ? undefined : await api.memo(`ph.until:${names}`, api.now() + options.timeoutMs, context);
				return { park: { kind: "sleep" as const, signals: waiting.map((key) => TaskSettled.key(key)), ...(until === undefined ? {} : { until }) } };
			}
			const ended = await getTasks(sql, [...ids.values()]);
			const outcomes = {} as Record<K, TaskOutcome>;
			for (const [key, id] of ids) outcomes[key] = ended.get(id)?.outcome ?? { status: "failed", reason: "gone" };
			return { outcomes };
		},
		background: async (api, key, task, context) => {
			const id = taskIdOf(sessionId, api.taskId, key);
			await startTask(sql, task, { id, sessionId, notify: "input", limited, trace: traceOf(telemetry, context?.telemetry) });
			return id;
		},
		cancel: async (api, keys, groupId) => {
			if (groupId !== undefined) await cancelQueued(sql, groupId);
			for (const key of keys) await settleTask(sql, taskIdOf(sessionId, api.taskId, key), { status: "cancelled", reason: "aborted" });
		},
	};
}

/** The part of a held session that tools made here use. */
type WithTasks = { readonly tasks: HeldTasks };

/** What a tool that hands a task to an agent does: start it, and say so or wait for its answer. */
export async function delegated(session: WithTasks, spec: AgentTask, who: string, background: boolean, timeoutMs: number | undefined, api: Waiter, context: Context): Promise<Park | { output: { type: "text"; text: string }[]; isError?: boolean }> {
	if (background) {
		await session.tasks.background(api, "background", spec, context);
		return { output: [{ type: "text", text: `${who} is working on it in the background. Its answer will arrive as a message, which starts a new turn for you. If only that is left to wait for, end your turn now with a short word to the user: do not ask them anything, start the same work again, or do it yourself.` }] };
	}
	const ran = await session.tasks.run(api, { task: spec }, context, { timeoutMs });
	if (ran.park !== undefined) return ran.park;
	const outcome = ran.outcomes.task;
	if (outcome.status === "done") return { output: [{ type: "text", text: outcome.text }] };
	return { output: [{ type: "text", text: `${who} did not finish: ${outcome.reason ?? outcome.status}` }], isError: true };
}

/**
 * A tool with which the model hands work to another agent of the harbor and gets its answer. The caller's session is
 * let go while it waits. Several calls in one turn run side by side.
 */
export function delegateTool(
	session: WithTasks,
	options: {
		/** The agents it may choose from, each with what the model is told it is for. */
		readonly agents: Readonly<Record<string, string>>;
		/** Default `delegate`. */
		readonly name?: string;
		/**
		 * Whether the agent goes on without the answer, which then arrives as a message: if the model chooses to (`true`),
		 * or always, so that whoever chats with it never waits for the work. Default false.
		 */
		readonly background?: boolean | "always";
		readonly timeoutMs?: number;
	},
) {
	const names = Object.keys(options.agents);
	if (names.length === 0) throw new Error("delegateTool needs at least one agent");
	const list = names.map((name) => `- ${name}: ${options.agents[name]}`).join("\n");
	const always = options.background === "always";
	return defineTool({
		name: options.name ?? "delegate",
		description: `Give a task to another agent${always ? ", which works on it in the background: go on meanwhile, its answer arrives later as a message" : " and get its answer"}. It sees only what you write, so include everything it needs. Agents:\n${list}`,
		parameters: obj({
			agent: oneOf(names),
			task: str(),
			title: opt(str({ description: "What it is about in two to five words, shown to the user" })),
			...(options.background === true ? { background: opt(bool({ description: "Go on without waiting; the answer arrives later as a message" })) } : {}),
		}),
		replay: "safe",
		execute: async (args, api, context) => {
			const { agent, task, title, background } = args as { agent: string; task: string; title?: string; background?: boolean };
			const spec = { agent, content: task, ...(title?.trim() ? { label: title.trim().slice(0, 100) } : {}) };
			return delegated(session, spec, agent, always || background === true, options.timeoutMs, api, context);
		},
		cancel: (_args, api) => session.tasks.cancel(api, ["task"]),
	});
}

/**
 * A tool that asks the person the session works for, and waits for the answer however long it takes. It is a task of
 * kind `question` with `data: { text }`: list it with `harbor.tasks.list()` and answer with `harbor.tasks.complete(id, answer)`.
 */
export function questionTool(session: WithTasks, options: { /** Default `ask_user`. */ readonly name?: string; readonly timeoutMs?: number } = {}) {
	return defineTool({
		name: options.name ?? "ask_user",
		description: "Ask the user a question and wait for the answer. Only for what you cannot go on without and cannot find out or decide yourself: until they answer, nothing else reaches you, not even the answers of agents.",
		parameters: obj({ question: str() }),
		replay: "safe",
		execute: async ({ question }, api, context) => {
			const ran = await session.tasks.run(api, { question: { kind: "question", label: "question", data: { text: question } } }, context, { timeoutMs: options.timeoutMs });
			if (ran.park !== undefined) return ran.park;
			const outcome = ran.outcomes.question;
			if (outcome.status === "done") return { output: [{ type: "text", text: outcome.text }] };
			return { output: [{ type: "text", text: `No answer: ${outcome.reason ?? outcome.status}` }], isError: true };
		},
		cancel: (_args, api) => session.tasks.cancel(api, ["question"]),
	});
}

/** What an `approval` task carries: the call someone is asked to allow. */
export type ApprovalRequest = { readonly tool: string; readonly arguments: JsonObject; readonly reason?: string };

/**
 * An extension that holds back tool calls until someone allows them with `harbor.tasks.approve()`, or refuses with
 * `deny()`. A call waits as a task of kind `approval`, for days if need be, and its session is let go meanwhile. What
 * is approved is the call with exactly those arguments. `needs` says which calls: false to let one through, true or a
 * reason to show to hold it. If it throws, the call is blocked.
 */
export function approvals(
	session: WithTasks,
	options: {
		readonly needs: (call: { readonly name: string; readonly arguments: JsonObject }) => boolean | string | Promise<boolean | string>;
		/** Refuse what nobody answered in this time. Default: wait for ever. */
		readonly timeoutMs?: number;
	},
) {
	return defineExtension({
		name: "ph-approvals",
		hooks: [
			hook(ToolTask, {
				beforeTool: async (call, api, context) => {
					const args = call.arguments as JsonObject;
					const needed = await options.needs({ name: call.name, arguments: args });
					if (needed === false) return undefined;
					const key = `approval:${createHash("sha256").update(JSON.stringify(args)).digest("hex").slice(0, 32)}`;
					const data: ApprovalRequest = { tool: call.name, arguments: args, ...(typeof needed === "string" ? { reason: needed } : {}) };
					const ran = await session.tasks.run(api, { [key]: { kind: "approval", label: call.name, data } }, context, { timeoutMs: options.timeoutMs });
					if (ran.park !== undefined) return { sleep: { signals: ran.park.signals, until: ran.park.until } };
					const outcome = ran.outcomes[key] as TaskOutcome;
					if (outcome.status !== "done") return { block: outcome.reason === "timeout" ? "Nobody approved this in time" : `Not approved: ${outcome.reason ?? outcome.status}` };
					const { allow, reason } = (outcome.value ?? {}) as { allow?: unknown; reason?: unknown };
					if (allow === true) return undefined;
					return { block: typeof reason === "string" ? `Not approved: ${reason}` : "Not approved" };
				},
			}),
		],
	});
}

export const newTaskId = (): string => `task-${randomUUID()}`;
