import { randomUUID } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import { type DocumentId, type EntryRecord, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { type ChatAgentUsage, type ChatInfo, type ChatMessage, type ChatPatch, type ChatState, type ChatTask, type ChatUsage, patchOf, type QueuedMessage } from "./chat-state.ts";
import type { SessionWatch } from "./feed.ts";
import type { Harbor } from "./harbor.ts";
import { INPUT_KIND, REPORT, type StoredInput } from "./host.ts";
import { PgStorage } from "./pg-storage.ts";
import type { ApprovalRequest, TaskInfo } from "./tasks.ts";
import { textOf } from "./transcript.ts";
import type { AgentUsage } from "./usage.ts";
import { reasonOf, SPENDING_LIMIT } from "./spending.ts";

export type { ChatAgentUsage, ChatInfo, ChatMessage, ChatPatch, ChatState, ChatTask, ChatUsage, QueuedMessage };

/** Who a request is from, as your sign-in says. */
export interface ChatUser {
	/** Unique and lasting: chats belong to it. */
	readonly id: string;
	/** Handed to the agent's `onInput` with each message, as `data.user`: what it may know of who it works for. Default: the id. */
	readonly data?: JsonValue;
}

export interface ChatOptions {
	/**
	 * The sign-in hook, asked for every request: who sent it, checked by you (a session cookie, a bearer token). Nothing
	 * (`undefined`) answers 401. A `Response` is sent as it is, such as your own 401 or 403.
	 */
	readonly user: (request: Request) => ChatUser | Response | undefined | Promise<ChatUser | Response | undefined>;
	/** The agents users may chat with: the name they see, and the agent's in the harbor. The first is the default. They need not run on this server. */
	readonly agents: Readonly<Record<string, string>>;
	/** The path the endpoint is served under. Default `/chats`. */
	readonly path?: string;
	/**
	 * Which of the things a chat's work waits for its user may answer. Default: questions, and approvals of tool calls:
	 * the user allows what the agent does for them. Refuse those that someone else must allow.
	 */
	readonly mayAnswer?: (task: TaskInfo, user: ChatUser) => boolean;
	/** A message as its user sees it. Change it, or leave it out by returning `undefined`. `entry` is what is stored. */
	readonly show?: (message: ChatMessage, entry: EntryRecord) => ChatMessage | undefined;
	/** Show users what their chat spent, by agent, in tokens and dollars, and how full each agent's context is: `state.usage`. Default false. */
	readonly usage?: boolean;
	/** The longest message taken, in characters. Default 32,000. */
	readonly maxMessageChars?: number;
	/** How often an open stream looks for what is not announced, such as its tasks. Default 1.5 s. */
	readonly refreshMs?: number;
	/** How long one stream lasts. Its client then connects again, and so is asked who it is again. Default 10 minutes. */
	readonly maxStreamMs?: number;
	readonly onerror?: (error: unknown) => void;
}

export interface ChatEndpoint {
	/** Web-standard: serve it from any framework. */
	fetch(request: Request): Promise<Response>;
	/** The same for Node's `http`: `createServer(chat.node)`. */
	node(request: IncomingMessage, response: ServerResponse): Promise<void>;
	/** End the open streams, before the server stops. */
	close(): void;
}

const MESSAGES = 100;
const TASKS = 50;
const AGENTS = 50;
const ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
/** What a chat's session is called: an id a client made up never names another session. */
const PREFIX = "chat-";

/** Answered as it says. */
class Refused extends Error {
	readonly status: number;
	constructor(status: number, message: string) {
		super(message);
		this.status = status;
	}
}
const missing = () => new Refused(404, "not found");
const HEADERS = { "cache-control": "no-store", "x-content-type-options": "nosniff" };
const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { ...HEADERS, "content-type": "application/json" } });

type ChatRow = { session_id: string; agent: string; title: string; created_at: Date; updated_at: Date };
const infoOf = (row: ChatRow): ChatInfo => ({
	id: row.session_id.slice(PREFIX.length),
	title: row.title,
	agent: row.agent,
	createdAt: row.created_at.toISOString(),
	updatedAt: row.updated_at.toISOString(),
});
const titleOf = (text: string) => {
	const line = text.trim().replace(/\s+/g, " ");
	return line.length > 80 ? `${[...line].slice(0, 79).join("")}…` : line || "New chat";
};

/**
 * Agents of a harbor as a chat over HTTP: a user's chats, sending, the answer as it is written, stopping, the work in
 * the background, and answers to what it asks. Any server of the harbor can serve any chat, and a stream goes on
 * whichever server runs the agent. Who the user is, your `user` hook says; a chat is its user's alone.
 */
export function createChatEndpoint(harbor: Harbor, options: ChatOptions): ChatEndpoint {
	const { pool } = harbor;
	const path = `/${(options.path ?? "/chats").replace(/^\/+|\/+$/g, "")}`;
	const names = Object.keys(options.agents);
	if (names.length === 0) throw new Error("A chat endpoint needs at least one agent");
	const mayAnswer = options.mayAnswer ?? ((task: TaskInfo) => task.kind === "question" || task.kind === "approval");
	const maxChars = options.maxMessageChars ?? 32_000;
	const refreshMs = options.refreshMs ?? 1500;
	const streams = new Set<() => void>();

	/** The chat if it is this user's. To anyone else it does not exist. */
	const find = async (id: string, user: ChatUser): Promise<ChatRow> => {
		const found = await pool.query<ChatRow>("SELECT session_id, agent, title, created_at, updated_at FROM ph_chats WHERE session_id = $1 AND owner = $2", [PREFIX + id, user.id]);
		if (found.rows[0] === undefined) throw missing();
		return found.rows[0];
	};

	/** Entries as messages. A user's and a task's are told apart by the submission that placed them. */
	const messagesOf = async (sessionId: string, entries: readonly EntryRecord[]): Promise<ChatMessage[]> => {
		if (entries.length === 0) return [];
		const placed = await pool.query<{ request_id: string; entry: string }>(
			`SELECT request_id, record::json ->> 'entry' AS entry FROM ph_submissions
			 WHERE session_id = $1 AND conversation_id = $2 AND request_id IS NOT NULL AND record::json ->> 'entry' = ANY($3)`,
			[sessionId, ROOT_CONVERSATION_ID, entries.filter((entry) => entry.kind === "pi.user").map((entry) => String(entry.id))],
		);
		const requests = new Map(placed.rows.map((row) => [Number(row.entry), row.request_id]));
		return entries.flatMap((entry) => {
			const message = messageOf(entry, requests.get(entry.id));
			const shown = message === undefined || options.show === undefined ? message : options.show(message, entry);
			return shown === undefined ? [] : [shown];
		});
	};
	const messageOf = (entry: EntryRecord, requestId: string | undefined): ChatMessage | undefined => {
		const model = entry.model?.[0] as { content?: unknown; stopReason?: string; errorMessage?: string } | undefined;
		const text = textOf(model?.content);
		if (entry.kind === "pi.user") {
			if (requestId?.startsWith(REPORT)) return { id: entry.id, role: "task", text, taskId: requestId.slice(REPORT.length) };
			return { id: entry.id, role: "user", text, ...(requestId === undefined ? {} : { requestId }) };
		}
		if (entry.kind !== "pi.assistant") return undefined;
		const tools = (Array.isArray(model?.content) ? (model.content as { type?: string; name?: string }[]) : []).flatMap((part) => (part.type === "toolCall" && part.name !== undefined ? [part.name] : []));
		const incomplete = model?.stopReason === "aborted" ? ("stopped" as const) : model?.stopReason === "error" ? (reasonOf("model_error", model.errorMessage) === SPENDING_LIMIT ? SPENDING_LIMIT : ("failed" as const)) : undefined;
		if (text === "" && tools.length === 0 && incomplete === undefined) return undefined;
		return { id: entry.id, role: "assistant", text, ...(tools.length === 0 ? {} : { tools }), ...(incomplete === undefined ? {} : { incomplete }) };
	};

	/**
	 * What was sent and is not among the entries up to `last`: stored for a server to take, taken and waiting its turn,
	 * or placed since those were read. One statement finds a message in one of them, so it is never in none.
	 */
	const queuedIn = async (sessionId: string, last: number): Promise<QueuedMessage[]> => {
		for (let tries = 1; ; tries++) {
			const waiting = await pool.query<{ request_id: string; input: string | null; entry: string | null; id: string | null }>(
				`SELECT c.request_id, c.input, NULL AS entry, NULL AS id FROM ph_calls c WHERE c.session_id = $1 AND c.kind = $2 AND c.status IN ('pending', 'parked') AND c.request_id NOT LIKE '${REPORT}%'
				   AND NOT EXISTS (SELECT 1 FROM ph_submissions s WHERE s.session_id = c.session_id AND s.conversation_id = $3 AND s.request_id = c.request_id)
				 UNION ALL
				 SELECT s.request_id, NULL, NULL, s.id::text FROM ph_submissions s WHERE s.session_id = $1 AND s.conversation_id = $3 AND s.status = 'queued' AND s.request_id NOT LIKE '${REPORT}%'
				 UNION ALL
				 SELECT s.request_id, NULL, e.record, s.id::text FROM ph_entries e JOIN ph_submissions s ON s.session_id = e.session_id AND s.conversation_id = e.conversation_id AND s.record::json ->> 'entry' = e.id::text
				 WHERE e.session_id = $1 AND e.conversation_id = $3 AND e.id > $4 AND s.request_id NOT LIKE '${REPORT}%'`,
				[sessionId, INPUT_KIND, ROOT_CONVERSATION_ID, last],
			);
			const found: (QueuedMessage & { at: number })[] = [];
			const taken = waiting.rows.some((row) => row.id !== null && row.entry === null) ? await inboxOf(sessionId) : new Map<number, string>();
			let moved = false;
			for (const { request_id: requestId, input, entry, id } of waiting.rows) {
				const at = id === null ? Number.POSITIVE_INFINITY : Number(id);
				if (input !== null) {
					const stored = JSON.parse(input) as StoredInput;
					found.push({ requestId, at, text: typeof stored === "string" ? stored : stored.content });
				} else if (entry !== null) found.push({ requestId, at, text: textOf((JSON.parse(entry) as EntryRecord).model?.[0]?.content) });
				else {
					const text = taken.get(at);
					if (text === undefined) moved = true; // placed or withdrawn since: look again
					else found.push({ requestId, at, text });
				}
			}
			if (moved && tries < 5) continue;
			return found.sort((a, b) => (a.at === b.at ? 0 : a.at - b.at)).map(({ requestId, text }) => ({ requestId, text }));
		}
	};
	/** The texts of the messages the agent took and has not placed, by submission. */
	const inboxOf = async (sessionId: string): Promise<Map<number, string>> => {
		const storage = await PgStorage.view(pool, sessionId);
		const inbox = await storage.findDocument({ kind: "pi.inbox", scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID } }, "current", BACKGROUND_CONTEXT);
		const value = inbox === undefined ? undefined : (await storage.document(inbox.id as DocumentId, "current", BACKGROUND_CONTEXT))?.value;
		return new Map(((value as { items?: { id: number; content?: unknown }[] } | undefined)?.items ?? []).map((item) => [item.id, textOf(item.content)]));
	};

	const taskOf = (task: TaskInfo, user: ChatUser): ChatTask => {
		let ask: ChatTask["ask"];
		if (task.agent === undefined && task.status === "working" && mayAnswer(task, user)) {
			if (task.kind === "approval") {
				const { tool, arguments: args, reason } = task.input as unknown as ApprovalRequest;
				ask = { tool, arguments: args, ...(reason === undefined ? {} : { reason }) };
			} else ask = { question: String((task.input as { text?: unknown } | null)?.text ?? task.label) };
		}
		return {
			id: task.id,
			kind: task.kind,
			label: task.label,
			status: task.status,
			queued: task.queued,
			startedAt: task.startedAt.toISOString(),
			...(task.endedAt === undefined ? {} : { endedAt: task.endedAt.toISOString() }),
			...(ask === undefined ? {} : { ask }),
		};
	};

	const usageIn = async (sessionId: string): Promise<ChatUsage | undefined> => {
		const used = await harbor.sessions.get(sessionId).usage();
		if (used === undefined) return undefined;
		const idOf = (id: string) => (id === sessionId ? id.slice(PREFIX.length) : id);
		const [own, ...under] = used.agents as [AgentUsage, ...AgentUsage[]];
		const shown = [own, ...under.slice(-(AGENTS - 1))].map(({ sessionId: id, parent, label, status, model, context, maxCost, cost, estimated, reported, tokens }): ChatAgentUsage => ({
			id: idOf(id),
			...(parent === undefined ? {} : { parent: idOf(parent) }),
			label,
			...(status === undefined ? {} : { status }),
			...(model === undefined ? {} : { model }),
			...(context === undefined ? {} : { context }),
			...(maxCost === undefined ? {} : { maxCost }),
			cost,
			estimated,
			reported,
			tokens,
		}));
		return { cost: used.cost, estimated: used.estimated, reported: used.reported, tokens: used.tokens, agents: shown, more: used.agents.length - shown.length };
	};

	/** The chat as it is now. What is asked for in here is only what the watched session does not say. */
	const stateOf = async (row: ChatRow, user: ChatUser, watch: SessionWatch, known?: { entries: readonly EntryRecord[]; messages: readonly ChatMessage[]; usage: ChatUsage | undefined; usedAt: number }) => {
		const root = watch.value.conversations.get(ROOT_CONVERSATION_ID);
		const entries = root?.entries ?? [];
		// Not at every piece of an answer: only answers that ended change it.
		const reuse = known !== undefined && known.entries === entries && Date.now() - known.usedAt < refreshMs;
		const usedAt = reuse ? known.usedAt : Date.now();
		const [messages, queued, all, title, usage] = await Promise.all([
			known !== undefined && known.entries === entries ? known.messages : messagesOf(row.session_id, entries.slice(-MESSAGES)),
			queuedIn(row.session_id, entries.at(-1)?.id ?? 0),
			harbor.tasks.list({ under: row.session_id, limit: TASKS }),
			pool.query<{ title: string }>("SELECT title FROM ph_chats WHERE session_id = $1", [row.session_id]),
			options.usage !== true ? undefined : reuse ? known.usage : usageIn(row.session_id),
		]);
		if (title.rows[0] === undefined) throw missing();
		const live = root?.live;
		const failure = live?.run === undefined ? live?.runFailure && reasonOf(live.runFailure.reason, live.runFailure.detail) : undefined;
		const state: ChatState = {
			id: row.session_id.slice(PREFIX.length),
			title: title.rows[0].title,
			agent: row.agent,
			messages,
			queued,
			writing: textOf(live?.generation?.message?.content),
			running: (live?.tools ?? []).filter((tool) => tool.status !== "done").map((tool) => tool.name),
			busy: live?.run !== undefined || queued.length > 0,
			...(failure === undefined ? {} : { failure }),
			tasks: all.map((task) => taskOf(task, user)),
			...(usage === undefined ? {} : { usage }),
		};
		return { state, known: { entries, messages, usage, usedAt } };
	};

	const now = async (row: ChatRow, user: ChatUser): Promise<ChatState> => {
		const watch = await harbor.sessions.get(row.session_id).watch(() => {});
		try {
			return (await stateOf(row, user, watch)).state;
		} finally {
			watch.stop();
		}
	};

	/** Server-sent events: `state` first, then a `patch` for every change. `gone` once the chat was deleted. */
	const stream = async (row: ChatRow, user: ChatUser, request: Request): Promise<Response> => {
		const text = new TextEncoder();
		let end = () => {};
		const body = new ReadableStream<Uint8Array>(
			{
				start: async (controller) => {
					let ended = false;
					let running = false;
					let again = false;
					let sent: ChatState | undefined;
					let known: Parameters<typeof stateOf>[3];
					let watch: SessionWatch | undefined;
					const timers: NodeJS.Timeout[] = [];
					end = () => {
						if (ended) return;
						ended = true;
						for (const timer of timers) clearInterval(timer);
						streams.delete(end);
						request.signal.removeEventListener("abort", end);
						watch?.stop();
						try {
							controller.close();
						} catch {
							// its reader is gone
						}
					};
					const write = (chunk: string) => {
						if (ended) return;
						controller.enqueue(text.encode(chunk));
						// Nobody reads fast enough: it connects again, and gets the chat as it is then.
						if ((controller.desiredSize ?? 1) <= 0) end();
					};
					const tell = async (): Promise<void> => {
						if (running) {
							again = true;
							return;
						}
						running = true;
						try {
							do {
								again = false;
								if (ended || watch === undefined) return;
								const next = await stateOf(row, user, watch, known);
								known = next.known;
								if (sent === undefined) write(`event: state\ndata: ${JSON.stringify(next.state)}\n\n`);
								else {
									const patch = patchOf(sent, next.state);
									if (patch !== undefined) write(`event: patch\ndata: ${JSON.stringify(patch)}\n\n`);
								}
								sent = next.state;
							} while (again);
						} catch (error) {
							if (ended) return;
							if (error instanceof Refused) write("event: gone\ndata: {}\n\n");
							else options.onerror?.(error);
							end();
						} finally {
							running = false;
						}
					};
					streams.add(end);
					request.signal.addEventListener("abort", end, { once: true });
					if (request.signal.aborted) return end();
					try {
						const opened = await harbor.sessions.get(row.session_id).watch(() => void tell());
						if (ended) return opened.stop();
						watch = opened;
					} catch (error) {
						options.onerror?.(error);
						return end();
					}
					timers.push(setInterval(() => void tell(), refreshMs));
					timers.push(setInterval(() => write(": beat\n\n"), 15_000));
					timers.push(setTimeout(() => end(), options.maxStreamMs ?? 600_000));
					await tell();
				},
				cancel: () => end(),
			},
			new CountQueuingStrategy({ highWaterMark: 256 }),
		);
		return new Response(body, { headers: { ...HEADERS, "content-type": "text/event-stream", "x-accel-buffering": "no" } });
	};

	const bodyOf = async (request: Request): Promise<Record<string, unknown>> => {
		// Every request that changes something is JSON, which another site's page cannot send with this user's cookies:
		// its browser asks first, and is not allowed.
		if (request.headers.get("content-type")?.split(";")[0]?.trim().toLowerCase() !== "application/json") throw new Refused(415, "send application/json");
		const limit = maxChars * 4 + 10_000;
		const chunks: Uint8Array[] = [];
		let size = 0;
		for await (const chunk of (request.body ?? []) as AsyncIterable<Uint8Array>) {
			size += chunk.length;
			if (size > limit) throw new Refused(413, "too long");
			chunks.push(chunk);
		}
		try {
			const body: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
			if (typeof body === "object" && body !== null && !Array.isArray(body)) return body as Record<string, unknown>;
		} catch {
			// said below
		}
		throw new Refused(400, "not a JSON object");
	};
	const contentOf = (body: Record<string, unknown>): string => {
		if (typeof body.content !== "string" || body.content.trim() === "") throw new Refused(400, "content is required");
		if (body.content.length > maxChars) throw new Refused(413, `at most ${maxChars} characters`);
		if (body.content.includes("\0")) throw new Refused(400, "content has a NUL character");
		return body.content;
	};
	const requestIdOf = (body: Record<string, unknown>): string => {
		if (body.requestId === undefined) return randomUUID();
		if (typeof body.requestId !== "string" || !ID.test(body.requestId)) throw new Refused(400, "requestId must be a UUID");
		return body.requestId;
	};
	const dataOf = (user: ChatUser): JsonValue => ({ user: user.data ?? user.id });

	const create = async (body: Record<string, unknown>, user: ChatUser): Promise<Response> => {
		const agent = body.agent ?? names[0];
		if (typeof agent !== "string" || !Object.hasOwn(options.agents, agent)) throw new Refused(400, "no such agent");
		if (body.id !== undefined && (typeof body.id !== "string" || !ID.test(body.id))) throw new Refused(400, "id must be a UUID");
		const content = body.content === undefined ? undefined : contentOf(body);
		const requestId = requestIdOf(body);
		const id = (body.id as string | undefined) ?? randomUUID();
		const sessionId = PREFIX + id;
		const client = await pool.connect();
		try {
			await client.query("BEGIN");
			const made = await client.query("INSERT INTO ph_chats (session_id, owner, agent, title) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING", [sessionId, user.id, agent, titleOf(content ?? "")]);
			if (made.rowCount === 0) {
				// Made by an earlier try of this request, or not this user's.
				const mine = await client.query("SELECT 1 FROM ph_chats WHERE session_id = $1 AND owner = $2", [sessionId, user.id]);
				if (mine.rowCount === 0) throw new Refused(409, "that id is taken");
			} else await harbor.sessions.create(options.agents[agent] as string, { id: sessionId, user: user.id, on: client });
			if (content !== undefined) await harbor.sessions.get(sessionId).send(content, { requestId, data: dataOf(user), on: client });
			await client.query("COMMIT");
		} catch (error) {
			await client.query("ROLLBACK").catch(() => {});
			throw error;
		} finally {
			client.release();
		}
		return json({ ...infoOf(await find(id, user)), ...(content === undefined ? {} : { requestId }) }, 201);
	};

	const list = async (url: URL, user: ChatUser): Promise<Response> => {
		const limit = Math.min(100, Math.max(1, Number(url.searchParams.get("limit")) || 50));
		// `<updated_at>_<id>` of the last one of the page before, to the microsecond as Postgres has it.
		const before = /^(\d{4}-[\d-]{5}T[\d:.]{8,15}Z)_([0-9a-f-]{36})$/.exec(url.searchParams.get("before") ?? "");
		if (before === null && url.searchParams.has("before")) throw new Refused(400, "before is not a cursor");
		const found = await pool.query<ChatRow & { cursor: string }>(
			`SELECT session_id, agent, title, created_at, updated_at, to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') || '_' || substr(session_id, ${PREFIX.length + 1}) AS cursor
			 FROM ph_chats WHERE owner = $1 AND ($2::timestamptz IS NULL OR (updated_at, session_id) < ($2::timestamptz, $3))
			 ORDER BY updated_at DESC, session_id DESC LIMIT $4`,
			[user.id, before?.[1] ?? null, before === null ? null : PREFIX + before[2], limit + 1],
		);
		const page = found.rows.slice(0, limit);
		return json({ chats: page.map(infoOf), ...(found.rows.length > limit ? { next: page.at(-1)?.cursor } : {}) });
	};

	const older = async (row: ChatRow, url: URL): Promise<Response> => {
		const before = Number(url.searchParams.get("before") ?? Number.MAX_SAFE_INTEGER);
		const limit = Math.min(200, Math.max(1, Number(url.searchParams.get("limit")) || MESSAGES));
		if (!Number.isSafeInteger(before)) throw new Refused(400, "before must be a message's id");
		const found = await pool.query<{ record: string }>(
			"SELECT record FROM ph_entries WHERE session_id = $1 AND conversation_id = $2 AND id < $3 AND record::json ->> 'kind' IN ('pi.user', 'pi.assistant') ORDER BY id DESC LIMIT $4",
			[row.session_id, ROOT_CONVERSATION_ID, before, limit + 1],
		);
		const entries = found.rows.slice(0, limit).map((each) => JSON.parse(each.record) as EntryRecord).reverse();
		// The entry's id: the message of it may have been left out.
		return json({ messages: await messagesOf(row.session_id, entries), ...(found.rows.length > limit ? { next: entries[0]?.id } : {}) });
	};

	/** End what the chat's work waits for, as its user says; or cancel any of its tasks. */
	const decide = async (row: ChatRow, taskId: string, body: Record<string, unknown>, user: ChatUser): Promise<Response> => {
		const task = (await harbor.tasks.list({ under: row.session_id, limit: 10_000 })).find((each) => each.id === taskId);
		if (task === undefined) throw missing();
		let ended: boolean;
		if (body.cancel === true) {
			// Not what waits for an answer: cancelling that would decide it.
			if (task.agent === undefined) throw new Refused(403, "only an agent's task can be cancelled");
			ended = await harbor.tasks.cancel(taskId, "cancelled by the user");
		} else {
			if (task.agent !== undefined || !mayAnswer(task, user)) throw new Refused(403, "not yours to answer");
			if (task.kind === "approval") {
				if (typeof body.allow !== "boolean") throw new Refused(400, "allow must be true or false");
				const reason = typeof body.reason === "string" ? { reason: body.reason.slice(0, 2000) } : {};
				ended = body.allow ? await harbor.tasks.approve(taskId, { by: user.id }) : await harbor.tasks.deny(taskId, { by: user.id, ...reason });
			} else {
				if (typeof body.answer !== "string" || body.answer.length > maxChars) throw new Refused(400, "answer is required");
				ended = await harbor.tasks.complete(taskId, body.answer);
			}
		}
		// Someone was faster, or it was cancelled.
		if (!ended) throw new Refused(409, "it has ended already");
		return json({});
	};

	const route = async (request: Request): Promise<Response> => {
		const url = new URL(request.url);
		if (url.pathname !== path && !url.pathname.startsWith(`${path}/`)) throw missing();
		const user = await options.user(request);
		if (user instanceof Response) return user;
		// An empty id would make everyone without one the same user.
		if (user === undefined || typeof user.id !== "string" || user.id === "") throw new Refused(401, "sign in first");
		const [id, what, taskId, ...rest] = url.pathname.slice(path.length).split("/").filter((part) => part !== "");
		// Ids here are never encoded; what is, is none.
		if (taskId?.includes("%")) throw missing();
		const { method } = request;
		const at = `${method} ${[id && ":id", what, taskId && ":task"].filter(Boolean).join("/")}`;
		if (rest.length > 0) throw missing();
		if (at === "GET ") return list(url, user);
		if (at === "POST ") return create(await bodyOf(request), user);
		if (id === undefined || !ID.test(id)) throw missing();
		const row = await find(id, user);
		const session = harbor.sessions.get(row.session_id);
		switch (at) {
			case "GET :id":
				return json(await now(row, user));
			case "GET :id/events":
				return stream(row, user, request);
			case "GET :id/messages":
				return older(row, url);
			case "POST :id/messages": {
				const body = await bodyOf(request);
				const content = contentOf(body);
				const requestId = requestIdOf(body);
				await session.send(content, { requestId, data: dataOf(user) });
				await pool.query("UPDATE ph_chats SET updated_at = now(), title = CASE WHEN title = $2 THEN $3 ELSE title END WHERE session_id = $1", [row.session_id, titleOf(""), titleOf(content)]);
				return json({ requestId }, 202);
			}
			case "POST :id/stop":
				await bodyOf(request);
				await session.abort();
				return json({});
			case "PATCH :id": {
				const { title } = await bodyOf(request);
				if (typeof title !== "string" || title.trim() === "" || title.includes("\0")) throw new Refused(400, "title is required");
				await pool.query("UPDATE ph_chats SET title = $2 WHERE session_id = $1", [row.session_id, titleOf(title)]);
				return json(infoOf(await find(id, user)));
			}
			case "DELETE :id":
				await bodyOf(request);
				await harbor.sessions.delete(row.session_id);
				return json({});
			case "POST :id/tasks/:task":
				return decide(row, taskId as string, await bodyOf(request), user);
			default:
				throw new Refused(405, "no such request");
		}
	};

	const endpoint: ChatEndpoint = {
		fetch: async (request) => {
			try {
				return await route(request);
			} catch (error) {
				if (error instanceof Refused) return json({ error: error.message }, error.status);
				options.onerror?.(error);
				return json({ error: "something went wrong" }, 500);
			}
		},
		node: async (incoming, outgoing) => {
			const gone = new AbortController();
			outgoing.on("close", () => gone.abort());
			try {
				const headers = new Headers();
				for (const [name, value] of Object.entries(incoming.headers)) for (const each of Array.isArray(value) ? value : value === undefined ? [] : [value]) headers.append(name, each);
				const bodyless = incoming.method === "GET" || incoming.method === "HEAD";
				// Only its path is used, so the host the client claims does not matter.
				const request = new Request(new URL(incoming.url ?? "/", "http://localhost"), {
					method: incoming.method,
					headers,
					signal: gone.signal,
					...(bodyless ? {} : { body: incoming as unknown as ReadableStream, duplex: "half" }),
				} as RequestInit);
				const response = await endpoint.fetch(request);
				outgoing.writeHead(response.status, Object.fromEntries(response.headers));
				for await (const chunk of (response.body ?? []) as AsyncIterable<Uint8Array>) {
					if (gone.signal.aborted) break;
					if (!outgoing.write(chunk)) await new Promise<void>((resolve) => {
						outgoing.once("drain", resolve);
						gone.signal.addEventListener("abort", () => resolve(), { once: true });
					});
				}
				outgoing.end();
			} catch (error) {
				if (!gone.signal.aborted) options.onerror?.(error);
				if (!outgoing.headersSent) outgoing.writeHead(500);
				outgoing.end();
			}
		},
		close: () => {
			for (const end of [...streams]) end();
		},
	};
	return endpoint;
}
