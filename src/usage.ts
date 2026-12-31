import { ROOT_CONVERSATION_ID, type UsageState } from "@earendil-works/pi-durable";
import type { ClientBase, Pool } from "pg";

type Sql = Pick<ClientBase, "query">;

/** Tokens as the providers counted them. */
export interface TokenCounts {
	/** Of the prompts, without what came from or went to the cache. */
	readonly input: number;
	readonly output: number;
	readonly cacheRead: number;
	readonly cacheWrite: number;
	readonly total: number;
}

/** What was spent, in US dollars. */
export interface Spend {
	/** The best figure there is: for each request what the provider said it billed if it said so, otherwise its list price. What limits count. */
	readonly cost: number;
	/** By the models' list prices alone, whatever was billed; 0 for a model without one. */
	readonly estimated: number;
	/** What the providers said they billed, for the requests they said it of. Null if they said it of none: not known, which is not free. */
	readonly reported: number | null;
	readonly tokens: TokenCounts;
}

/** One agent's part: a session, with the conversations inside it. */
export interface AgentUsage extends Spend {
	readonly sessionId: string;
	/** The session that started it. None for the one asked about. */
	readonly parent?: string;
	readonly agent: string;
	/** What its task is called. */
	readonly label: string;
	/** Of its latest task. None for the session asked about. */
	readonly status?: "queued" | "working" | "done" | "failed" | "cancelled";
	/** `provider/model` of its latest answer. */
	readonly model?: string;
	/** What it may spend with the agents under it: its agent's `maxCost`. */
	readonly maxCost?: number;
	/**
	 * How full its context was after its latest answer: what the next request begins with. None before the first answer,
	 * and after a compaction until the next one. `window` is the most the model takes, if known.
	 */
	readonly context?: { readonly tokens: number; readonly window?: number };
	/** By `provider/model`. */
	readonly models: Readonly<Record<string, Spend>>;
	/** By tool, for tools that report what they spent. */
	readonly tools: Readonly<Record<string, Spend>>;
}

/** What a session and every agent under it spent. */
export interface SessionUsage extends Spend {
	/** The session itself first, then those under it, oldest first. */
	readonly agents: readonly AgentUsage[];
}

const NOTHING: Spend = { cost: 0, estimated: 0, reported: null, tokens: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } };
export const addSpend = (a: Spend, b: Spend): Spend => ({
	cost: a.cost + b.cost,
	estimated: a.estimated + b.estimated,
	reported: a.reported === null && b.reported === null ? null : (a.reported ?? 0) + (b.reported ?? 0),
	tokens: {
		input: a.tokens.input + b.tokens.input,
		output: a.tokens.output + b.tokens.output,
		cacheRead: a.tokens.cacheRead + b.tokens.cacheRead,
		cacheWrite: a.tokens.cacheWrite + b.tokens.cacheWrite,
		total: a.tokens.total + b.tokens.total,
	},
});
const spendOf = ({ input, output, cacheRead, cacheWrite, totalTokens, cost }: UsageState["models"][string]): Spend => ({ cost: cost.total, estimated: cost.input + cost.output + cost.cacheRead + cost.cacheWrite, reported: null, tokens: { input, output, cacheRead, cacheWrite, total: totalTokens } });

type Row = {
	session_id: string;
	agent: string;
	parent: string | null;
	label: string | null;
	status: "working" | "done" | "failed" | "cancelled" | null;
	held: boolean | null;
	ledgers: string[] | null;
	reported: Record<string, number> | null;
	usage: string | null;
	provider: string | null;
	model: string | null;
	context_window: string | null;
	max_cost: number | null;
};

/** Read from the tables, so from any server and whether or not the agents are running. Undefined if there is no such session. */
export async function usageOf(sql: Sql, sessionId: string): Promise<SessionUsage | undefined> {
	const found = await sql.query<Row>(
		`WITH RECURSIVE tree AS (
			SELECT $1::text AS session_id
			UNION SELECT w.runs_in FROM ph_work w JOIN tree t ON w.session_id = t.session_id WHERE w.runs_in IS NOT NULL)
		 SELECT t.session_id, coalesce(s.agent, last.agent) AS agent, first.session_id AS parent, first.label, last.status, last.held,
		        ledger.ledgers, said.reported, answer.usage, answer.provider, answer.model, m.context_window, s.max_cost
		 FROM tree t
		 LEFT JOIN ph_sessions s ON s.session_id = t.session_id
		 LEFT JOIN LATERAL (SELECT w.session_id, w.label, w.at FROM ph_work w WHERE w.runs_in = t.session_id AND t.session_id <> $1 AND w.session_id IN (SELECT session_id FROM tree) ORDER BY w.at, w.id LIMIT 1) first ON true
		 LEFT JOIN LATERAL (SELECT w.agent, w.status, w.held FROM ph_work w WHERE w.runs_in = t.session_id AND t.session_id <> $1 ORDER BY w.at DESC, w.id DESC LIMIT 1) last ON true
		 LEFT JOIN LATERAL (
			SELECT array_agg(r.content) AS ledgers FROM ph_documents d
			JOIN LATERAL (SELECT content FROM ph_revisions WHERE session_id = d.session_id AND document_id = d.id AND kind = 'base' ORDER BY seq DESC LIMIT 1) r ON true
			WHERE d.session_id = t.session_id AND d.kind = 'pi.usage') ledger ON true
		 LEFT JOIN LATERAL (SELECT json_object_agg(r.model, r.cost) AS reported FROM ph_reported r WHERE r.session_id = t.session_id) said ON true
		 LEFT JOIN LATERAL (
			SELECT e.said -> 'usage' ->> 'totalTokens' AS usage, e.said ->> 'provider' AS provider, e.said ->> 'model' AS model FROM (
				SELECT record::json -> 'model' -> 0 AS said FROM ph_entries
				WHERE session_id = t.session_id AND conversation_id = ${ROOT_CONVERSATION_ID}
				  AND id > coalesce((SELECT max(h.id) FROM ph_entries h WHERE h.session_id = t.session_id AND h.conversation_id = ${ROOT_CONVERSATION_ID} AND h.head IS NOT NULL), 0)
				ORDER BY id DESC) e
			WHERE e.said ->> 'role' = 'assistant' AND (e.said -> 'usage' ->> 'totalTokens')::float8 > 0 LIMIT 1) answer ON true
		 LEFT JOIN ph_models m ON m.provider = answer.provider AND m.model = answer.model
		 ORDER BY t.session_id <> $1, first.at, t.session_id`,
		[sessionId],
	);
	if (found.rows[0]?.agent == null) return undefined;
	const agents = found.rows.map((row): AgentUsage => {
		const models: Record<string, Spend> = {};
		const tools: Record<string, Spend> = {};
		let spent = NOTHING;
		for (const text of row.ledgers ?? []) {
			const ledger = JSON.parse(text) as UsageState;
			for (const [from, to] of [[ledger.models, models], [ledger.tools, tools]] as const) {
				for (const [name, usage] of Object.entries(from)) {
					const spend = spendOf(usage);
					// Defined, not assigned: a tool may be called `__proto__`.
					Object.defineProperty(to, name, { value: addSpend(Object.hasOwn(to, name) ? (to[name] as Spend) : NOTHING, spend), enumerable: true, configurable: true, writable: true });
					spent = addSpend(spent, spend);
				}
			}
		}
		// What was said of a model the ledger does not have (its request's commit was lost) still counts as said.
		for (const [name, cost] of Object.entries(row.reported ?? {})) {
			const had = Object.hasOwn(models, name) ? (models[name] as Spend) : NOTHING;
			Object.defineProperty(models, name, { value: { ...had, reported: cost }, enumerable: true, configurable: true, writable: true });
			spent = { ...spent, reported: (spent.reported ?? 0) + cost };
		}
		return {
			sessionId: row.session_id,
			...(row.parent === null ? {} : { parent: row.parent }),
			agent: row.agent,
			label: row.label ?? row.agent,
			...(row.status === null ? {} : { status: row.held && row.status === "working" ? ("queued" as const) : row.status }),
			...(row.model === null ? {} : { model: `${row.provider}/${row.model}` }),
			...(row.max_cost === null ? {} : { maxCost: row.max_cost }),
			...(row.usage === null ? {} : { context: { tokens: Number(row.usage), ...(row.context_window === null ? {} : { window: Number(row.context_window) }) } }),
			...spent,
			models,
			tools,
		};
	});
	return { ...agents.reduce<Spend>(addSpend, NOTHING), agents };
}

/** Keeps how much context each model takes, where servers that do not run its agents find it. */
export class ModelSizes {
	readonly #pool: Pool;
	readonly #known = new Map<string, number>();
	constructor(pool: Pool) {
		this.#pool = pool;
	}
	/** Stored once per process and size. A failure is tried again at the model's next answer. */
	async keep(provider: string, model: string, window: number | undefined): Promise<void> {
		const key = JSON.stringify([provider, model]);
		if (window === undefined || !(window > 0) || this.#known.get(key) === window) return;
		this.#known.set(key, window);
		try {
			await this.#pool.query(
				`INSERT INTO ph_models (provider, model, context_window) VALUES ($1, $2, $3)
				 ON CONFLICT (provider, model) DO UPDATE SET context_window = $3 WHERE ph_models.context_window <> $3`,
				[provider, model, Math.round(window)],
			);
		} catch (error) {
			this.#known.delete(key);
			throw error;
		}
	}
}

/** The model that wrote this message, if one did. */
export const answeredBy = (message: unknown): { provider: string; model: string } | undefined => {
	const said = message as { role?: string; provider?: string; model?: string } | undefined;
	return said?.role === "assistant" && said.provider !== undefined && said.model !== undefined ? { provider: said.provider, model: said.model } : undefined;
};
