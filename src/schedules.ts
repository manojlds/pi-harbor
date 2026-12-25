import { CronExpressionParser } from "cron-parser";
import type { Pool } from "pg";
import { CALLS_CHANNEL, INPUT_KIND } from "./host.ts";

/** An input sent (or an action run) again and again: every `everyMs`, or at the times of a five-field `cron` expression. */
export type Schedule = {
	readonly agent: string;
	/** The session every run goes to. Without it, each run gets a session of its own. */
	readonly sessionId?: string;
	readonly content: string;
	/**
	 * Run this action of the agent with `content`, which is then JSON text, as its input, instead of sending `content` as an input to the
	 * model: for scheduled work that is the app's own code. The action gets the run's request ID
	 * (`schedule:<id>:<due time>`), to key what it does on.
	 */
	readonly action?: string;
} & (
	| { readonly everyMs: number; readonly cron?: never; readonly timezone?: never }
	| { readonly cron: string; readonly timezone?: string; readonly everyMs?: never }
);

/** The first due time after `after`. */
export function nextAfter(schedule: Schedule, after: Date): Date {
	if (schedule.everyMs !== undefined) {
		if (!(schedule.everyMs >= 1)) throw new Error("everyMs must be at least 1");
		return new Date(after.getTime() + schedule.everyMs);
	}
	return CronExpressionParser.parse(schedule.cron, { currentDate: after, tz: schedule.timezone }).next().toDate();
}

export async function setSchedule(pool: Pool, id: string, schedule: Schedule): Promise<void> {
	if (schedule.action !== undefined) JSON.parse(schedule.content);
	const spec = JSON.stringify(schedule);
	// A changed schedule starts over from now; the same one keeps its due time.
	await pool.query(
		`INSERT INTO ph_schedules (id, spec, next_at) VALUES ($1, $2, $3)
		 ON CONFLICT (id) DO UPDATE SET spec = $2, next_at = $3 WHERE ph_schedules.spec <> $2`,
		[id, spec, nextAfter(schedule, new Date())],
	);
}

export async function removeSchedule(pool: Pool, id: string): Promise<void> {
	await pool.query("DELETE FROM ph_schedules WHERE id = $1", [id]);
}

/**
 * Deliver the schedules that are due, as inputs, and move each to its next time: one transaction per pass, the due
 * rows locked, so of the servers that look at once one delivers each. Returns how many it delivered.
 */
export async function deliverDue(pool: Pool, limit = 50): Promise<number> {
	// Most passes find nothing: look first without a transaction.
	const any = await pool.query("SELECT 1 FROM ph_schedules WHERE next_at <= now() LIMIT 1");
	if (any.rowCount === 0) return 0;
	const client = await pool.connect();
	try {
		await client.query("BEGIN");
		const due = await client.query<{ id: string; spec: string; next_at: Date; now: Date }>(
			`SELECT id, spec, next_at, now() AS now FROM ph_schedules WHERE next_at <= now()
			 ORDER BY next_at LIMIT $1 FOR UPDATE SKIP LOCKED`,
			[limit],
		);
		for (const row of due.rows) {
			const schedule = JSON.parse(row.spec) as Schedule;
			const run = row.next_at.toISOString();
			const sessionId = schedule.sessionId ?? `${row.id}:${run}`;
			await client.query("INSERT INTO ph_sessions (session_id, agent) VALUES ($1, $2) ON CONFLICT DO NOTHING", [
				sessionId,
				schedule.agent,
			]);
			await client.query(
				`INSERT INTO ph_calls (session_id, request_id, kind, input) VALUES ($1, $2, $3, $4)
				 ON CONFLICT (session_id, request_id) DO NOTHING`,
				[sessionId, `schedule:${row.id}:${run}`, schedule.action ?? INPUT_KIND, schedule.action === undefined ? JSON.stringify(schedule.content) : schedule.content],
			);
			await client.query("SELECT pg_notify($1, $2)", [CALLS_CHANNEL, sessionId]);
			await client.query("UPDATE ph_schedules SET next_at = $2 WHERE id = $1", [row.id, nextAfter(schedule, row.now)]);
		}
		await client.query("COMMIT");
		return due.rows.length;
	} catch (error) {
		await client.query("ROLLBACK").catch(() => {});
		throw error;
	} finally {
		client.release();
	}
}
