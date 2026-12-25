import type { AssistantMessage, AssistantMessageEventStream, Model, Models } from "@earendil-works/pi-ai";
import { createAssistantMessageEventStream } from "@earendil-works/pi-ai/utils/event-stream";
import type { ClientBase } from "pg";

type Sql = Pick<ClientBase, "query">;

/** US dollars that may be spent in the last `days` days, today included: 1 is today alone. Days are UTC. */
export interface SpendingLimit {
	readonly usd: number;
	/** 1 to 365. */
	readonly days: number;
}

/**
 * What may be spent. A model request is refused once a limit is reached, so what is under way then still ends, and
 * goes over by that much. Only what has a price counts: a model without one, or on a subscription, costs 0.
 */
export interface Spending {
	/** For each user: whoever a session was made for (`sessions.create(…, { user })`, a chat's user, a task's `owner`), with the agents under it. A function says it per user, undefined for no limit. */
	readonly perUser?: SpendingLimit | ((user: string) => SpendingLimit | undefined | Promise<SpendingLimit | undefined>);
	/** For everything in this harbor together. */
	readonly total?: SpendingLimit;
}

export const SPENDING_LIMIT = "spending_limit";
/** "Out of budget" keeps Pi from trying again: it takes a `500` or `429` in an error, such as a limit of $500, for a server's. */
const REFUSED = "Spending limit reached (out of budget)";
/** Why a run ended, with a refused request told apart from a model that failed. */
export const reasonOf = <T extends string>(reason: T, detail?: unknown): T | typeof SPENDING_LIMIT => (reason === "model_error" && typeof detail === "string" && detail.startsWith(REFUSED) ? SPENDING_LIMIT : reason);

const checked = (limit: SpendingLimit): SpendingLimit => {
	if (!(limit.usd >= 0)) throw new Error("A spending limit needs usd of 0 or more");
	if (!Number.isInteger(limit.days) || limit.days < 1 || limit.days > 365) throw new Error("A spending limit's days must be 1 to 365");
	return limit;
};
export const checkSpending = ({ perUser, total }: Spending): void => {
	if (typeof perUser === "object") checked(perUser);
	if (total !== undefined) checked(total);
};
export const checkMaxCost = (maxCost: number | undefined): void => {
	if (maxCost !== undefined && !(maxCost >= 0)) throw new Error("maxCost must be 0 or more");
};

/** Note how much a session may spend, and for whom it does: a session started by another is that one's user's. */
export async function noteSpender(sql: Sql, sessionId: string, maxCost: number | undefined): Promise<void> {
	await sql.query(
		`UPDATE ph_sessions s SET max_cost = $2, user_id = coalesce(s.user_id,
			(SELECT coalesce(w.owner, p.user_id) FROM ph_work w LEFT JOIN ph_sessions p ON p.session_id = w.session_id WHERE w.runs_in = $1 ORDER BY w.at, w.id LIMIT 1))
		 WHERE session_id = $1`,
		[sessionId, maxCost ?? null],
	);
}

/**
 * Bring the record of what a session spent up to its usage documents, in the commit that changes them: what they say
 * beyond what is recorded was spent today. The record outlives the session.
 */
export async function recordSpend(sql: Sql, sessionId: string): Promise<void> {
	await sql.query(
		`WITH used AS (
			SELECT coalesce(sum((spent.value -> 'cost' ->> 'total')::float8), 0) AS cost
			FROM ph_documents d
			JOIN LATERAL (SELECT content FROM ph_revisions WHERE session_id = d.session_id AND document_id = d.id AND kind = 'base' ORDER BY seq DESC LIMIT 1) r ON true
			CROSS JOIN LATERAL (SELECT value FROM json_each(r.content::json -> 'models') UNION ALL SELECT value FROM json_each(r.content::json -> 'tools')) spent
			WHERE d.session_id = $1 AND d.kind = 'pi.usage'),
		 more AS (SELECT cost - coalesce((SELECT sum(cost) FROM ph_spend WHERE session_id = $1), 0) AS cost FROM used)
		 INSERT INTO ph_spend (session_id, day, user_id, cost)
		 SELECT $1, (now() AT TIME ZONE 'utc')::date, (SELECT user_id FROM ph_sessions WHERE session_id = $1), cost FROM more WHERE cost > 1e-12
		 ON CONFLICT (session_id, day) DO UPDATE SET cost = ph_spend.cost + excluded.cost`,
		[sessionId],
	);
}

/** What was spent in the last `days` days, by one user or by all. */
export async function spentIn(sql: Sql, days: number, user?: string): Promise<number> {
	const found = await sql.query<{ cost: number }>(
		`SELECT coalesce(sum(cost), 0)::float8 AS cost FROM ph_spend WHERE day > (now() AT TIME ZONE 'utc')::date - $1::integer AND ($2::text IS NULL OR user_id = $2)`,
		[days, user ?? null],
	);
	return (found.rows[0] as { cost: number }).cost;
}

const dollars = (usd: number) => `$${usd}`;
/** Why this session may not ask a model now, or undefined if it may. */
export async function overLimit(sql: Sql, sessionId: string, spending: Spending): Promise<string | undefined> {
	// Its own limit, and that of every session above it: what it spends is spent for them.
	const limited = await sql.query<{ agent: string; max_cost: number }>(
		`WITH RECURSIVE up AS (
			SELECT $1::text AS id
			UNION SELECT w.session_id FROM ph_work w JOIN up ON w.runs_in = up.id WHERE w.session_id IS NOT NULL)
		 SELECT s.agent, s.max_cost FROM ph_sessions s JOIN up ON up.id = s.session_id
		 CROSS JOIN LATERAL (
			WITH RECURSIVE down AS (
				SELECT s.session_id AS id
				UNION SELECT w.runs_in FROM ph_work w JOIN down ON w.session_id = down.id WHERE w.runs_in IS NOT NULL)
			SELECT coalesce(sum(p.cost), 0) AS cost FROM ph_spend p JOIN down ON down.id = p.session_id) spent
		 WHERE s.max_cost IS NOT NULL AND spent.cost >= s.max_cost LIMIT 1`,
		[sessionId],
	);
	const [over] = limited.rows;
	if (over !== undefined) return `${REFUSED}: ${over.agent} and the agents under it may spend ${dollars(over.max_cost)}`;
	const { perUser, total } = spending;
	if (total !== undefined && (await spentIn(sql, total.days)) >= total.usd) return `${REFUSED}: ${dollars(total.usd)} in ${total.days} day(s) for everyone`;
	if (perUser === undefined) return undefined;
	const user = (await sql.query<{ user_id: string | null }>("SELECT user_id FROM ph_sessions WHERE session_id = $1", [sessionId])).rows[0]?.user_id ?? undefined;
	if (user === undefined) return undefined;
	const limit = typeof perUser === "function" ? await perUser(user) : perUser;
	if (limit === undefined || (await spentIn(sql, checked(limit).days, user)) < limit.usd) return undefined;
	return `${REFUSED}: ${dollars(limit.usd)} in ${limit.days} day(s) for this user`;
}

const refusal = (model: Model<never>, errorMessage: string): AssistantMessage => ({
	role: "assistant",
	content: [],
	api: model.api,
	provider: model.provider,
	model: model.id,
	usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
	stopReason: "error",
	errorMessage,
	timestamp: Date.now(),
});

/** What `check` says, asked again for a while if it fails: Postgres dropping a connection must not end a run. */
async function persist<T>(check: () => Promise<T>, signal: AbortSignal | undefined): Promise<T> {
	for (let wait = 50; ; wait *= 2) {
		try {
			return await check();
		} catch (error) {
			// 50 ms, 100 ms, ... 12.8 s in all: by then others have claimed the sessions of a server that cannot reach Postgres.
			if (wait > 6_400 || signal?.aborted) throw error;
			await new Promise<void>((resolve) => {
				const go = () => (clearTimeout(timer), signal?.removeEventListener("abort", go), resolve());
				const timer = setTimeout(go, wait);
				signal?.addEventListener("abort", go, { once: true });
			});
		}
	}
}

/**
 * `models` that asks `over` before each request and, if it gives a reason, answers with that as the model's error. Here
 * rather than in a hook before requests: Pi Durable goes on with the request when such a hook throws.
 */
export function limitModels(models: Models, over: () => Promise<string | undefined>): Models {
	/** Each request's options come last. */
	const ask = (options: unknown) => persist(over, (options as { signal?: AbortSignal } | undefined)?.signal);
	type Any = (...args: never[]) => unknown;
	const streaming = (name: "stream" | "streamSimple") => (model: Model<never>, ...rest: unknown[]) => {
		const out = createAssistantMessageEventStream();
		void (async () => {
			try {
				const reason = await ask(rest[1]);
				if (reason !== undefined) return out.push({ type: "error", reason: "error", error: refusal(model, reason) });
				for await (const event of (models[name] as Any)(...([model, ...rest] as never[])) as AssistantMessageEventStream) out.push(event);
			} catch (error) {
				out.push({ type: "error", reason: "error", error: refusal(model, String((error as Error)?.message ?? error)) });
			}
		})();
		return out;
	};
	const replaced: Record<string, unknown> = {
		stream: streaming("stream"),
		streamSimple: streaming("streamSimple"),
	};
	for (const name of ["complete", "completeSimple"] as const) {
		replaced[name] = async (model: Model<never>, ...rest: unknown[]) => {
			const reason = await ask(rest[1]);
			return reason === undefined ? (models[name] as Any)(...([model, ...rest] as never[])) : refusal(model, reason);
		};
	}
	for (const name of ["generateImages", "classify"] as const) {
		replaced[name] = async (...args: never[]) => {
			const reason = await ask(args[2]);
			if (reason !== undefined) throw new Error(reason);
			return (models[name] as Any)(...args);
		};
	}
	return new Proxy(models, {
		get: (target, name) => {
			if (typeof name === "string" && Object.hasOwn(replaced, name)) return replaced[name];
			const value = Reflect.get(target, name, target) as unknown;
			// Classes with private fields must be called as themselves.
			return typeof value === "function" ? value.bind(target) : value;
		},
	});
}
