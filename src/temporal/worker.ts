import { fileURLToPath } from "node:url";
import { ApplicationFailure, Context } from "@temporalio/activity";
import { type NativeConnection, Worker, type WorkerOptions } from "@temporalio/worker";
import type { Harbor } from "../harbor.ts";

export interface HarborActivities {
	runHarborSession(session: string): Promise<void>;
	abortHarborSession(session: string): Promise<void>;
}

export interface TemporalWorkerOptions {
	readonly connection: NativeConnection;
	/** The queue `startTemporalDispatcher` gives sessions to. */
	readonly taskQueue: string;
	/** Default `default`. */
	readonly namespace?: string;
	/** How many sessions this worker runs at once. Default 100. */
	readonly maxSessions?: number;
	/** On shutdown, how long model requests and tool calls under way may take to end. Default 1 minute. Give the process longer before it is killed. */
	readonly drainMs?: number;
	/** Anything else of Temporal's worker, also `workflowBundle` to bundle ahead of time. */
	readonly worker?: Partial<WorkerOptions>;
}

/**
 * A Temporal worker that runs sessions of the agents `harbor` defines, for which it needs nothing but the harbor your
 * servers make too. It starts the harbor, which then takes up no
 * session by itself. `run()` it; on SIGINT or SIGTERM, or `shutdown()`, it hands its sessions over between two of their
 * steps and stops the harbor.
 */
export async function createTemporalWorker(harbor: Harbor, options: TemporalWorkerOptions): Promise<Worker> {
	const { connection, taskQueue, namespace = "default", maxSessions = 100, drainMs = 60_000 } = options;
	/** `work` with heartbeats, by which Temporal knows this worker lives, and says when to stop. */
	const beating = async <T>(work: (context: Context) => Promise<T>): Promise<T> => {
		const context = Context.current();
		context.heartbeat();
		const timer = setInterval(() => context.heartbeat(), Math.min(5_000, (context.info.heartbeatTimeoutMs ?? 15_000) / 3));
		try {
			return await work(context);
		} finally {
			clearInterval(timer);
		}
	};
	const activities: HarborActivities = {
		runHarborSession: (session) =>
			beating(async ({ cancellationSignal, cancelled }) => {
				const ended = await harbor.run(session, { signal: cancellationSignal });
				if (cancellationSignal.aborted) await cancelled; // throws why
				if (ended === "stopped") throw ApplicationFailure.create({ message: "This worker is stopping: another one goes on with the session", type: "WorkerStopping", nextRetryDelay: 100 });
			}),
		abortHarborSession: (session) =>
			beating(async ({ info }) => {
				if ((await harbor.sessions.get(session).info()) === undefined) return;
				// A step of its own, so that a second attempt does not stop what was asked of the session since.
				let done = false;
				const aborted = harbor.sessions.get(session).abort({ timeoutMs: 600_000, requestId: `temporal:${info.workflowExecution?.runId}` }).finally(() => { done = true; });
				aborted.catch(() => {});
				while (!done) {
					if ((await harbor.run(session)) === "stopped") throw ApplicationFailure.create({ message: "This worker is stopping", type: "WorkerStopping", nextRetryDelay: 100 });
					await new Promise((resolve) => setTimeout(resolve, 50));
				}
				await aborted;
			}),
	};
	const here = fileURLToPath(import.meta.url);
	const worker = await Worker.create({
		workflowsPath: here.replace(/worker(\.[jt]s)$/, "workflow$1"),
		maxConcurrentActivityTaskExecutions: maxSessions,
		// How soon a cancel arrives.
		maxHeartbeatThrottleInterval: "2s",
		// A cached workflow's next step is offered to its worker first, for 10 s also when that is dead. These take no time to replay.
		maxCachedWorkflows: 0,
		...options.worker,
		connection,
		namespace,
		taskQueue,
		activities: { ...options.worker?.activities, ...activities },
		// Sessions are let go by the drain below; this is only for when that does not end.
		shutdownGraceTime: drainMs + 10_000,
	} as WorkerOptions);
	await harbor.start({ only: "asked" });

	// Temporal's signal handlers call this too.
	const shutdown = worker.shutdown.bind(worker);
	let drained: Promise<void> | undefined;
	worker.shutdown = () => {
		shutdown();
		drained ??= harbor.stop({ drainMs });
		drained.catch(() => {});
	};
	const run = worker.run.bind(worker);
	worker.run = async () => {
		try {
			await run();
		} finally {
			await (drained ??= harbor.stop({ drainMs }));
		}
	};
	return worker;
}
