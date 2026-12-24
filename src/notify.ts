import pg from "pg";

type Handler = (payload: string) => void;

/**
 * One Postgres connection that listens for a server: `LISTEN` on the channels asked for, and again after the
 * connection was lost. What was announced while it was down is not heard, so each user gives `onReconnect` a way
 * to look for itself.
 */
export class Notifier {
	readonly #connectionString: string;
	readonly #handlers = new Map<string, Set<Handler>>();
	readonly #reconnected = new Set<() => void>();
	readonly #log: ((event: string, fields: Record<string, unknown>) => void) | undefined;
	#client: pg.Client | undefined;
	#closed = false;

	constructor(connectionString: string, log?: (event: string, fields: Record<string, unknown>) => void) {
		this.#connectionString = connectionString;
		this.#log = log;
	}

	/** Register before `start()`. */
	on(channel: string, handler: Handler): void {
		if (!/^[a-z_]+$/.test(channel)) throw new Error(`Not a channel name: ${channel}`);
		let handlers = this.#handlers.get(channel);
		if (handlers === undefined) this.#handlers.set(channel, (handlers = new Set()));
		handlers.add(handler);
	}

	onReconnect(handler: () => void): void {
		this.#reconnected.add(handler);
	}

	async start(): Promise<void> {
		const client = new pg.Client({ connectionString: this.#connectionString });
		const lost = (error?: unknown) => {
			if (this.#client !== client || this.#closed) return;
			this.#client = undefined;
			this.#log?.("listener_lost", { error: String(error ?? "ended") });
			void this.#reconnect();
		};
		client.on("error", lost);
		client.on("end", () => lost());
		client.on("notification", (message) => {
			for (const handler of this.#handlers.get(message.channel) ?? []) handler(message.payload ?? "");
		});
		await client.connect();
		await client.query([...this.#handlers.keys()].map((channel) => `LISTEN ${channel}`).join("; "));
		this.#client = client;
	}

	async #reconnect(): Promise<void> {
		for (let wait = 100; !this.#closed; wait = Math.min(wait * 2, 5000)) {
			try {
				await this.start();
				for (const handler of this.#reconnected) handler();
				return;
			} catch {
				await new Promise((resolve) => setTimeout(resolve, wait));
			}
		}
	}

	async close(): Promise<void> {
		this.#closed = true;
		await this.#client?.end().catch(() => {});
	}
}
