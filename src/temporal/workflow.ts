import { CancellationScope, isCancellation, proxyActivities } from "@temporalio/workflow";
import type { HarborActivities } from "./worker.ts";

/** The one workflow of pi-harbor's: it runs a session until that has nothing left to do. Loaded by the worker, bundled. */

export interface RunOptions {
	readonly maxRunMs: number;
	readonly heartbeatMs: number;
	/** The trace the session's work goes on in, as the harbor stored it: an id, nothing anyone said. */
	readonly trace?: string | null;
}

export async function harborSession(session: string, { maxRunMs, heartbeatMs, trace = null }: RunOptions): Promise<void> {
	const { runHarborSession, abortHarborSession } = proxyActivities<HarborActivities>({
		startToCloseTimeout: maxRunMs,
		heartbeatTimeout: heartbeatMs,
		// Until it is done, on whichever worker: the session itself stops at what cannot succeed.
		retry: { initialInterval: "1s", maximumInterval: "1m" },
		cancellationType: "WAIT_CANCELLATION_COMPLETED",
	});
	try {
		await runHarborSession(session, trace);
	} catch (error) {
		// Only let go, it would have work again and get another workflow.
		if (isCancellation(error)) await CancellationScope.nonCancellable(() => abortHarborSession(session, trace));
		throw error;
	}
}
