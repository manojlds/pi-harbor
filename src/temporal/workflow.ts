import { CancellationScope, isCancellation, proxyActivities } from "@temporalio/workflow";
import type { HarborActivities } from "./worker.ts";

/** The one workflow of pi-harbor's: it runs a session until that has nothing left to do. Loaded by the worker, bundled. */

export interface RunOptions {
	readonly maxRunMs: number;
	readonly heartbeatMs: number;
}

export async function harborSession(session: string, { maxRunMs, heartbeatMs }: RunOptions): Promise<void> {
	const { runHarborSession, abortHarborSession } = proxyActivities<HarborActivities>({
		startToCloseTimeout: maxRunMs,
		heartbeatTimeout: heartbeatMs,
		// Until it is done, on whichever worker: the session itself stops at what cannot succeed.
		retry: { initialInterval: "1s", maximumInterval: "1m" },
		cancellationType: "WAIT_CANCELLATION_COMPLETED",
	});
	try {
		await runHarborSession(session);
	} catch (error) {
		// Only let go, it would have work again and get another workflow.
		if (isCancellation(error)) await CancellationScope.nonCancellable(() => abortHarborSession(session));
		throw error;
	}
}
