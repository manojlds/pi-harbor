/** What a chat looks like to its user, and how changes to it travel. Shared by the endpoint and its browser client: no imports. */

export interface ChatMessage {
	/** Ascending within the chat. */
	readonly id: number;
	/** `task`: a background task told the agent how it ended, which nobody typed. */
	readonly role: "user" | "assistant" | "task";
	readonly text: string;
	/** On a user's message: the `requestId` it was sent with. */
	readonly requestId?: string;
	/** On a `task` message: the task. */
	readonly taskId?: string;
	/** On an assistant's message: the tools it called with it. */
	readonly tools?: readonly string[];
	/** The answer was cut short: stopped, or the model failed. */
	readonly incomplete?: "stopped" | "failed";
}

/** A message that was sent and that the agent has not taken up yet. */
export interface QueuedMessage {
	readonly requestId: string;
	readonly text: string;
}

export interface ChatTask {
	readonly id: string;
	/** `agent`, `question`, `approval`, or the app's own. */
	readonly kind: string;
	readonly label: string;
	readonly status: "working" | "done" | "failed" | "cancelled";
	/** It waits for its turn. */
	readonly queued: boolean;
	readonly startedAt: string;
	readonly endedAt?: string;
	/** What this user is asked: the question, or the tool call to allow. Only while it waits, and if they may answer. */
	readonly ask?: { readonly question: string } | { readonly tool: string; readonly arguments: unknown; readonly reason?: string };
}

export interface ChatState {
	readonly id: string;
	readonly title: string;
	readonly agent: string;
	/** Oldest first, the newest 100. Older ones: `olderMessages()`. */
	readonly messages: readonly ChatMessage[];
	readonly queued: readonly QueuedMessage[];
	/** The answer being written, so far. */
	readonly writing: string;
	/** The tools running for it now. */
	readonly running: readonly string[];
	/** Whether the agent is on a message. Its background tasks do not count. */
	readonly busy: boolean;
	/** Why the last message got no answer, such as `aborted`, `model_error` or `turn_limit`. */
	readonly failure?: string;
	/** What the agent and the agents under it started, newest first, at most 50. */
	readonly tasks: readonly ChatTask[];
}

export interface ChatInfo {
	readonly id: string;
	readonly title: string;
	readonly agent: string;
	readonly createdAt: string;
	readonly updatedAt: string;
}

/** The parts that changed. New and changed messages by id; `append` goes on what is being written. */
export type ChatPatch = { readonly messages?: readonly ChatMessage[]; readonly append?: string } & { readonly [K in Exclude<keyof ChatState, "messages" | "id">]?: ChatState[K] | null };

const same = (a: unknown, b: unknown) => a === b || JSON.stringify(a) === JSON.stringify(b);

/** What turns `from` into `to`, or undefined if nothing does. */
export function patchOf(from: ChatState, to: ChatState): ChatPatch | undefined {
	const patch: Record<string, unknown> = {};
	const known = new Map(from.messages.map((message) => [message.id, message]));
	const messages = to.messages.filter((message) => !same(known.get(message.id), message));
	if (messages.length > 0) patch.messages = messages;
	if (to.writing !== from.writing) {
		if (from.writing !== "" && to.writing.startsWith(from.writing)) patch.append = to.writing.slice(from.writing.length);
		else patch.writing = to.writing;
	}
	for (const key of ["title", "agent", "queued", "running", "busy", "failure", "tasks"] as const) if (!same(from[key], to[key])) patch[key] = to[key] ?? null;
	return Object.keys(patch).length === 0 ? undefined : (patch as ChatPatch);
}

export function applyPatch(state: ChatState, { messages, append, ...rest }: ChatPatch): ChatState {
	const next: Record<string, unknown> = { ...state, ...rest };
	if (next.failure === null) delete next.failure;
	if (append !== undefined) next.writing = state.writing + append;
	if (messages !== undefined) {
		const byId = new Map(state.messages.map((message) => [message.id, message]));
		for (const message of messages) byId.set(message.id, message);
		next.messages = [...byId.values()].sort((a, b) => a.id - b.id);
	}
	return next as unknown as ChatState;
}
