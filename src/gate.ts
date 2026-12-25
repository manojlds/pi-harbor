import type { Context } from "@earendil-works/chord/context";
import { createRegistry, defineExtension, GenerationTask, hook, type RegistryReader, type RegistrySnapshot, ToolTask } from "@earendil-works/pi-durable";

/**
 * Stops a session between two steps. Once `close()`d, model requests and tool calls that have not begun are held just
 * before they do, while those under way go on to their end. Closing the Harness then cuts nothing off: a held step is
 * stored as not begun, and whoever opens the session next begins it.
 */
export class Gate {
	#closed = false;
	readonly #held = new Set<number>();

	close(): void {
		this.#closed = true;
	}

	/** Whether this task is held here, or is a script whose call is. */
	holds(taskId: number): boolean {
		return this.#held.has(taskId);
	}

	async #pass(taskIds: readonly number[], context: Context): Promise<undefined> {
		if (!this.#closed) return undefined;
		for (const id of taskIds) this.#held.add(id);
		const signal = context.abortSignal;
		await new Promise<void>((resolve) => {
			if (signal === undefined || signal.aborted) resolve();
			else signal.addEventListener("abort", () => resolve(), { once: true });
		});
		throw new Error("The server is stopping");
	}

	/** `registry` as it is, and this gate behind all its hooks. The app's own registry is left alone. */
	guard(registry: RegistryReader): RegistryReader {
		const extension = defineExtension({
			name: "pi-harbor.gate",
			hooks: [
				hook(GenerationTask, { beforeRequest: (_request, api, context) => this.#pass([api.taskId], context) }),
				hook(ToolTask, { beforeTool: (call, api, context) => this.#pass(call.parent === undefined ? [api.taskId] : [api.taskId, call.parent.taskId], context) }),
			],
		});
		let last: { readonly of: RegistrySnapshot; readonly guarded: RegistrySnapshot } | undefined;
		return {
			snapshot: () => {
				const of = registry.snapshot();
				if (last?.of !== of) {
					const guarded = createRegistry();
					for (const installed of of.installed()) guarded.install(installed);
					guarded.install(extension);
					last = { of, guarded: guarded.snapshot() };
				}
				return last.guarded;
			},
			subscribe: (listener) => registry.subscribe(listener),
		};
	}
}
