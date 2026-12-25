import { applyPatch, type ChatAgentUsage, type ChatInfo, type ChatMessage, type ChatPatch, type ChatState, type ChatTask, type ChatUsage, type QueuedMessage } from "./chat-state.ts";

export type { ChatAgentUsage, ChatInfo, ChatMessage, ChatState, ChatTask, ChatUsage, QueuedMessage };

export interface ChatClientOptions {
	/** Where the endpoint is, such as `/chats`. */
	readonly url: string;
	/** Sent with every request, such as a bearer token: a function is asked each time. Cookies are sent as the browser does. */
	readonly headers?: Readonly<Record<string, string>> | (() => Readonly<Record<string, string>> | Promise<Readonly<Record<string, string>>>);
	/** Default: the global one. */
	readonly fetch?: (url: string, init?: RequestInit) => Promise<Response>;
}

/** The endpoint refused: `status` 401 is not signed in, 404 no such chat of this user. */
export class ChatError extends Error {
	readonly status: number;
	constructor(status: number, message: string) {
		super(message);
		this.name = "ChatError";
		this.status = status;
	}
}

const wait = (ms: number, signal?: AbortSignal) =>
	new Promise<void>((resolve) => {
		const timer = setTimeout(resolve, ms);
		signal?.addEventListener("abort", () => (clearTimeout(timer), resolve()), { once: true });
	});

/** A client of `createChatEndpoint` for browsers and anything else with `fetch`. It has no dependencies. */
export function createChatClient(options: ChatClientOptions) {
	const base = options.url.replace(/\/+$/, "");
	const send = options.fetch ?? ((url: string, init?: RequestInit) => fetch(url, init));
	const ask = async (method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<Response> => {
		const headers = { ...(typeof options.headers === "function" ? await options.headers() : options.headers), ...(method === "GET" ? {} : { "content-type": "application/json" }) };
		const response = await send(base + path, { method, headers, ...(method === "GET" ? {} : { body: JSON.stringify(body ?? {}) }), ...(signal === undefined ? {} : { signal }) });
		if (response.ok) return response;
		const said = (await response.json().catch(() => undefined)) as { error?: string } | undefined;
		throw new ChatError(response.status, said?.error ?? `HTTP ${response.status}`);
	};
	/** Tried again when the network or the server failed: only for requests that are harmless twice. */
	const sure = async <T>(method: string, path: string, body?: unknown): Promise<T> => {
		for (let tries = 1; ; tries++) {
			try {
				return (await (await ask(method, path, body)).json()) as T;
			} catch (error) {
				if ((error instanceof ChatError && error.status < 500) || tries === 4) throw error;
				await wait(250 * 2 ** tries);
			}
		}
	};
	const at = (id: string, rest = "") => `/${encodeURIComponent(id)}${rest}`;
	const query = (values: Record<string, unknown>) => {
		const set = Object.entries(values).filter(([, value]) => value !== undefined);
		return set.length === 0 ? "" : `?${new URLSearchParams(set.map(([name, value]) => [name, String(value)]))}`;
	};

	return {
		/** The user's chats, the latest used first. Pass `next` as `before` for the page after. */
		list: (page: { limit?: number; before?: string } = {}) => sure<{ chats: ChatInfo[]; next?: string }>("GET", query(page)),
		/** Begin a chat, with a first message if given. */
		create: (first: { content?: string; agent?: string } = {}) => sure<ChatInfo & { requestId?: string }>("POST", "", { id: crypto.randomUUID(), requestId: crypto.randomUUID(), ...first }),
		get: (id: string) => sure<ChatState>("GET", at(id)),
		/** Messages before the message `before`, oldest first. `next` is the `before` of the page before them. */
		olderMessages: (id: string, before: number, limit?: number) => sure<{ messages: ChatMessage[]; next?: number }>("GET", at(id, `/messages${query({ before, limit })}`)),
		/** Resolves once it is stored: from then on it is answered whatever happens to this client or the server. */
		send: (id: string, content: string, requestId: string = crypto.randomUUID()) => sure<{ requestId: string }>("POST", at(id, "/messages"), { content, requestId }),
		/** Stop the answer being worked on, and what was sent after it. Background tasks go on: see `cancel`. */
		stop: async (id: string): Promise<void> => void (await sure("POST", at(id, "/stop"))),
		rename: (id: string, title: string) => sure<ChatInfo>("PATCH", at(id), { title }),
		/** Delete the chat with all its work. */
		remove: async (id: string): Promise<void> => {
			await sure("DELETE", at(id)).catch((error: unknown) => {
				if (!(error instanceof ChatError && error.status === 404)) throw error;
			});
		},
		/** Answer a task whose `ask` is a question. A 409 says that it has ended. */
		answer: async (id: string, taskId: string, answer: string): Promise<void> => void (await ask("POST", at(id, `/tasks/${encodeURIComponent(taskId)}`), { answer })),
		/** Allow or refuse a task whose `ask` is a tool call. */
		decide: async (id: string, taskId: string, allow: boolean, reason?: string): Promise<void> => void (await ask("POST", at(id, `/tasks/${encodeURIComponent(taskId)}`), { allow, reason })),
		/** Stop an agent's background task. */
		cancel: async (id: string, taskId: string): Promise<void> => void (await ask("POST", at(id, `/tasks/${encodeURIComponent(taskId)}`), { cancel: true })),
		/**
		 * Follow a chat: `onState` gets it whole at once and after every change. It connects again by itself when the
		 * connection drops. It ends when the returned function is called, or with `onEnd`: the chat is gone (404) or the
		 * user is no longer signed in (401, 403).
		 */
		follow: (id: string, onState: (state: ChatState) => void, onEnd: (error: ChatError) => void = () => {}): (() => void) => {
			const stopped = new AbortController();
			const { signal } = stopped;
			void (async () => {
				let failures = 0;
				while (!signal.aborted) {
					// Beats come every 15 s: without one, the connection is dead though nothing said so.
					const attempt = new AbortController();
					const giveUp = () => attempt.abort();
					signal.addEventListener("abort", giveUp, { once: true });
					let quiet = setTimeout(giveUp, 40_000);
					try {
						const response = await ask("GET", at(id, "/events"), undefined, attempt.signal);
						const reader = (response.body as ReadableStream<Uint8Array>).pipeThrough(new TextDecoderStream() as unknown as ReadableWritablePair<string, Uint8Array>).getReader();
						let state: ChatState | undefined;
						let text = "";
						for (;;) {
							const { done, value } = await reader.read();
							if (done || signal.aborted) break;
							clearTimeout(quiet);
							quiet = setTimeout(giveUp, 40_000);
							failures = 0;
							const events = (text + value).split("\n\n");
							text = events.pop() as string;
							for (const event of events) {
								const name = /^event: (.*)$/m.exec(event)?.[1];
								const data = /^data: (.*)$/m.exec(event)?.[1];
								if (name === "gone") throw new ChatError(404, "the chat was deleted");
								if (data === undefined) continue;
								if (name === "state") state = JSON.parse(data) as ChatState;
								else if (name === "patch" && state !== undefined) state = applyPatch(state, JSON.parse(data) as ChatPatch);
								else continue;
								if (!signal.aborted) onState(state);
							}
						}
					} catch (error) {
						if (signal.aborted) return;
						if (error instanceof ChatError && [401, 403, 404].includes(error.status)) return onEnd(error);
					} finally {
						clearTimeout(quiet);
						signal.removeEventListener("abort", giveUp);
						attempt.abort();
					}
					await wait(Math.min(10_000, 250 * 2 ** failures++) * (0.5 + Math.random() / 2), signal);
				}
			})();
			return () => stopped.abort();
		},
	};
}
export type ChatClient = ReturnType<typeof createChatClient>;
