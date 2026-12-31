import { type Client, WorkflowExecutionAlreadyStartedError } from "@temporalio/client";
import type { Harbor } from "../harbor.ts";
import type { RunOptions } from "./workflow.ts";

export interface TemporalDispatchOptions {
	readonly client: Client;
	/** The queue the workers of `pi-harbor/temporal/worker` listen on. */
	readonly taskQueue: string;
	/** The agents whose sessions run on Temporal, and no more on this harbor. Default: those defined with `on: "workers"`. */
	readonly agents?: readonly string[];
	/** A session's workflow is `<idPrefix><session id>`. Default `pi-harbor:`; give each harbor its own if several share a namespace. */
	readonly idPrefix?: string;
	/** What Temporal's UI shows beside a workflow. Default: the agent's name, so nothing people or agents said goes to Temporal. */
	readonly summary?: (session: { readonly id: string; readonly agent: string }) => string;
	/** How long a session may be at work without a pause, after which it goes on in another attempt. Default 24 hours. */
	readonly maxRunMs?: number;
	/** How long a worker may be silent before its sessions go to others. Default 15 s. */
	readonly heartbeatMs?: number;
	/** How often to look for work that was not announced, such as sleeps that end. Default 1 s. */
	readonly pollMs?: number;
	/** Temporal or Postgres could not be reached. The work stays in Postgres, and this tries again. Default: `console.error`. */
	readonly onerror?: (error: unknown) => void;
}

const LONGEST = 5 * 60_000;

/**
 * Give sessions of the agents on workers that have work to Temporal: each gets a workflow, which ends when the session has nothing
 * left to do or waits for others, and the next work gets another. Run it on every server that is always up, such as those
 * that serve chats: a session has one workflow at a time however many of these there are.
 */
export function startTemporalDispatcher(harbor: Harbor, options: TemporalDispatchOptions): { stop(): Promise<void> } {
	const { client, taskQueue, agents = harbor.workerAgents, idPrefix = "pi-harbor:", summary = ({ agent }) => agent, pollMs = 1_000, onerror = console.error } = options;
	if (agents.length === 0) throw new Error("No agent runs on workers: define one with { on: \"workers\" }, or name some as `agents`");
	const run: Omit<RunOptions, "trace"> = { maxRunMs: options.maxRunMs ?? 24 * 3_600_000, heartbeatMs: options.heartbeatMs ?? 15_000 };
	/** Sessions seen to by this, until a worker takes them up: when to look again whether one has a workflow. */
	const given = new Map<string, { readonly id: string; readonly epoch: number; readonly wait: number; readonly at: number }>();
	let stopped = false;
	let passing: Promise<void> | undefined;
	let again = false;

	const give = async (session: { id: string; agent: string; epoch: number; trace: string | null }): Promise<void> => {
		const key = `${session.id}:${session.epoch}`;
		const later = (first: number) => {
			const wait = Math.min(LONGEST, given.has(key) ? (given.get(key) as { wait: number }).wait * 2 : first);
			given.set(key, { id: session.id, epoch: session.epoch, wait, at: Date.now() + wait });
		};
		try {
			await client.workflow.start("harborSession", { workflowId: idPrefix + session.id, taskQueue, args: [session.id, { ...run, trace: session.trace }], staticSummary: summary(session) });
			later(10_000);
		} catch (error) {
			// Another server was first, or its last workflow is just ending.
			if (!(error instanceof WorkflowExecutionAlreadyStartedError)) onerror(error);
			later(250);
		}
	};
	const pass = async (): Promise<void> => {
		const now = Date.now();
		const due = [...given.values()].filter((each) => each.at <= now);
		const sessions = await harbor.waiting(agents, { except: [...given.values()].filter((each) => each.at > now) });
		// Taken up since, or gone.
		for (const { id, epoch } of due) if (sessions.length < 100 && !sessions.some((each) => each.id === id && each.epoch === epoch)) given.delete(`${id}:${epoch}`);
		await Promise.all(sessions.map(give));
		if (sessions.length === 100) again = true;
	};
	const look = (): void => {
		if (stopped) return;
		if (passing !== undefined) {
			again = true;
			return;
		}
		passing = pass()
			.catch(onerror)
			.finally(() => {
				passing = undefined;
				if (again) {
					again = false;
					look();
				}
			});
	};
	const back = harbor.leave(agents);
	const off = harbor.onWork(look);
	const timer = setInterval(look, pollMs);
	look();
	return {
		/** Before `harbor.stop()`. Workflows already started go on. A harbor that stays up runs these agents itself again, if it defines them. */
		stop: async () => {
			stopped = true;
			off();
			clearInterval(timer);
			await passing;
			back();
		},
	};
}
