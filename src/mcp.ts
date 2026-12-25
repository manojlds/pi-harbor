import { randomUUID } from "node:crypto";
import type { JsonValue } from "@earendil-works/chord/json";
import {
	type AuthInfo,
	type CallToolResult,
	type ClientCapabilities,
	createMcpHandler,
	fromJsonSchema,
	type InputRequests,
	type InputResponses,
	McpServer,
	type ServerContext,
} from "@modelcontextprotocol/server";
import { type CreateTaskParams, declaresTasksExtension, type DetailedTask, type TaskAccess, TasksExtension, type TaskStore } from "@modelcontextprotocol/server/ext/tasks";
import type { Harbor } from "./harbor.ts";
import type { ApprovalRequest, TaskInfo, TaskOutcome } from "./tasks.ts";

/** An agent of the harbor, as a tool. */
export interface McpAgent {
	/** The agent's name in the harbor. It need not run on this server. */
	readonly agent: string;
	/** What the calling model is told it is for. */
	readonly description: string;
	/** Handed to the agent's `onInput`: how it learns who it works for. */
	readonly data?: (user: string | undefined) => JsonValue;
}

export interface McpOptions {
	readonly name: string;
	readonly version: string;
	/** The tools, by name. */
	readonly agents: Readonly<Record<string, McpAgent>>;
	/**
	 * Who a verified caller is. A task belongs to the user who started it; to anyone else it does not exist. Default:
	 * the token's client with its subject (`extra.sub`). If one client serves several users and the token's verifier
	 * sets no `sub`, give this, or they see each other's tasks.
	 */
	readonly user?: (auth: AuthInfo) => string;
	/** Serve requests that come without `authInfo`. Whoever has a task's id can then use it. Default false: they get 401. */
	readonly allowAnonymous?: boolean;
	/**
	 * Which of the things a task waits for (see `harbor.tasks.list`) its MCP caller may answer. Default: tasks of kind
	 * `question`, and nothing else. Allow `approval` only if the person at the client may approve what the agent does;
	 * it is asked through the client's own form, never offered to the calling model as a tool.
	 */
	readonly mayAnswer?: (task: TaskInfo, user: string | undefined) => boolean;
	/** For a client without the Tasks extension: how long a tool call waits for the answer before it says to check later. Default 40 s. */
	readonly waitMs?: number;
	/** How often a client is told to ask for a task's state. Default 2 s. */
	readonly pollIntervalMs?: number;
	readonly onerror?: (error: Error) => void;
}

export interface McpEndpoint {
	/** Serve one HTTP request. Verify its token first and pass what it says as `authInfo`. */
	fetch(request: Request, options?: { authInfo?: AuthInfo; parsedBody?: unknown }): Promise<Response>;
	close(): Promise<void>;
}

/** What is kept with a task started over MCP: that it was, and what its client can show. */
type Meta = { readonly mcp: { readonly server: string; readonly capabilities: ClientCapabilities | null } };

const text = (value: string, isError = false): CallToolResult => ({ content: [{ type: "text", text: value }], ...(isError ? { isError } : {}) });
/** An agent that did not answer is a tool that failed, not a protocol error. The conversation is named so the caller can go on in it. */
const resultOf = (task: TaskInfo, outcome: Exclude<TaskOutcome, { status: "cancelled" }>): CallToolResult => {
	const { content, ...rest } = outcome.status === "done" ? text(outcome.text) : text(`The agent did not finish: ${outcome.reason}`, true);
	return { ...rest, content: [...content, { type: "text", text: `To follow up, call this tool again with conversation_id "${task.runsIn}".` }] };
};

/** What a person is shown for something a task waits for. */
function messageOf(task: TaskInfo): string {
	if (task.kind === "approval") {
		const { tool, arguments: args, reason } = task.input as unknown as ApprovalRequest;
		return `Allow ${tool}${reason === undefined ? "" : ` (${reason})`}? ${JSON.stringify(args)}`;
	}
	const input = task.input as { text?: unknown } | null;
	return typeof input === "object" && typeof input?.text === "string" ? input.text : `${task.label}: ${JSON.stringify(task.input)}`;
}

/**
 * Agents of a harbor as an MCP server. Each agent is a tool. A client with the Tasks extension gets a task at once,
 * polls it, answers its questions and may cancel it; any other client gets the answer if it comes soon, and otherwise
 * an id for the `check_task` tool. All state is the harbor's: a task can be started through one server and followed
 * through another, and outlives them all.
 */
export function createMcpEndpoint(harbor: Harbor, options: McpOptions): McpEndpoint {
	const userOf = (auth: AuthInfo | undefined): string | undefined => (auth === undefined ? undefined : (options.user?.(auth) ?? JSON.stringify([auth.clientId, auth.extra?.sub ?? null])));
	const mayAnswer = options.mayAnswer ?? ((task) => task.kind === "question");
	const waitMs = options.waitMs ?? 40_000;

	/** A task started over this endpoint by this user. Any other is as if it did not exist. */
	const find = async (id: string, user: string | undefined): Promise<TaskInfo | undefined> => {
		const task = await harbor.tasks.get(id);
		return task !== undefined && (task.meta as Meta | undefined)?.mcp?.server === options.name && task.owner === user ? task : undefined;
	};
	const start = async (tool: string, content: string, conversation: string | undefined, user: string | undefined, capabilities: ClientCapabilities | undefined): Promise<string> => {
		const { agent, data } = options.agents[tool] as McpAgent;
		if (conversation !== undefined) {
			// A conversation has the id of the task that began it, so whose that is says whose the conversation is.
			const first = await find(conversation, user);
			if (first === undefined || first.agent !== agent || first.runsIn !== conversation) throw new Error(`No conversation ${conversation} with ${tool}`);
		}
		const meta: Meta = { mcp: { server: options.name, capabilities: capabilities ?? null } };
		return harbor.tasks.start({ agent, content, session: conversation, ...(data === undefined ? {} : { data: data(user) }) }, { id: `task-${randomUUID()}`, owner: user, meta: meta as unknown as JsonValue });
	};
	/** What the task, or an agent under it, waits for that is not an agent, oldest first. */
	const waitsOf = async (task: TaskInfo): Promise<TaskInfo[]> => (await harbor.tasks.list({ under: task.runsIn, status: "working", limit: 1000 })).filter((each) => each.agent === undefined).reverse();
	const answer = (wait: TaskInfo, given: string | undefined): Promise<boolean> => (given === undefined ? harbor.tasks.fail(wait.id, "declined") : harbor.tasks.complete(wait.id, given));

	const store: TaskStore = {
		create: async ({ principal, context, clientCapabilities }: CreateTaskParams) => {
			const { tool, content, conversation } = context as { tool: string; content: string; conversation?: string };
			const id = await start(tool, content, conversation, principal, clientCapabilities);
			return (await store.get(id, { principal })) as DetailedTask;
		},
		get: async (id: string, access?: TaskAccess): Promise<DetailedTask | undefined> => {
			// What it waits for first: a task that ends in between is then seen as ended.
			const before = await find(id, access?.principal);
			if (before === undefined) return undefined;
			const waits = before.status === "working" ? await waitsOf(before) : [];
			const task = waits.length === 0 ? before : ((await find(id, access?.principal)) ?? before);
			const base = {
				taskId: id,
				createdAt: task.startedAt.toISOString(),
				lastUpdatedAt: (task.endedAt ?? waits.at(-1)?.startedAt ?? task.startedAt).toISOString(),
				ttlMs: null,
				pollIntervalMs: options.pollIntervalMs ?? 2000,
			};
			const { outcome } = task;
			if (outcome?.status === "cancelled") return { ...base, status: "cancelled", ...(outcome.reason === undefined ? {} : { statusMessage: outcome.reason }) };
			if (outcome !== undefined) return { ...base, status: "completed", result: { ...resultOf(task, outcome), resultType: "complete" } } as DetailedTask;
			const elicitation = (task.meta as Meta).mcp.capabilities?.elicitation;
			// `elicitation: {}` means forms.
			const forms = elicitation !== undefined && (elicitation.form !== undefined || elicitation.url === undefined);
			const inputRequests: InputRequests = {};
			for (const wait of forms ? waits : []) {
				if (!mayAnswer(wait, access?.principal)) continue;
				inputRequests[wait.id] = {
					method: "elicitation/create",
					params: {
						mode: "form",
						message: messageOf(wait),
						requestedSchema:
							wait.kind === "approval"
								? { type: "object", properties: { allow: { type: "boolean", title: "Allow" } }, required: ["allow"] }
								: { type: "object", properties: { answer: { type: "string", title: "Answer" } }, required: ["answer"] },
					},
				};
			}
			if (Object.keys(inputRequests).length > 0) return { ...base, status: "input_required", inputRequests } as DetailedTask;
			return { ...base, status: "working", ...(waits[0] === undefined ? {} : { statusMessage: `Waiting for ${waits[0].kind}: ${waits[0].label}` }) };
		},
		update: async (id: string, responses: InputResponses, access?: TaskAccess): Promise<boolean> => {
			const task = await find(id, access?.principal);
			if (task === undefined) return false;
			const waits = new Map((await waitsOf(task)).map((wait) => [wait.id, wait]));
			for (const [key, response] of Object.entries(responses)) {
				const wait = waits.get(key);
				// Answered already, or not this caller's to answer: passed over, as the extension asks.
				if (wait === undefined || !mayAnswer(wait, access?.principal)) continue;
				const { action, content } = response as { action?: string; content?: { answer?: unknown; allow?: unknown } };
				if (wait.kind === "approval") {
					if (action === "accept" && content?.allow === true) await harbor.tasks.approve(key, { by: access?.principal });
					else await harbor.tasks.deny(key, { by: access?.principal });
				} else await answer(wait, action === "accept" && typeof content?.answer === "string" ? content.answer : undefined);
			}
			return true;
		},
		cancel: async (id: string, access?: TaskAccess): Promise<boolean> => {
			if ((await find(id, access?.principal)) === undefined) return false;
			await harbor.tasks.cancel(id);
			return true;
		},
	};

	/** For clients without the extension: the answer, or where the task stands once `waitMs` is over or it needs someone. */
	const report = async (id: string, user: string | undefined, signal: AbortSignal | undefined): Promise<CallToolResult> => {
		const deadline = Date.now() + waitMs;
		for (;;) {
			const task = await find(id, user);
			if (task === undefined) return text(`No task ${id}`, true);
			if (task.outcome?.status === "cancelled") return text(`Task ${id} was cancelled${task.outcome.reason === undefined ? "" : `: ${task.outcome.reason}`}`, true);
			if (task.outcome !== undefined) return resultOf(task, task.outcome);
			const waits = await waitsOf(task);
			const later = `Call check_task with task_id "${id}" for its answer.`;
			// An approval is never the calling model's to give.
			const questions = waits.filter((wait) => wait.kind !== "approval" && mayAnswer(wait, user));
			if (questions.length > 0) {
				const asked = questions.map((wait) => `- question_id "${wait.id}": ${messageOf(wait)}`).join("\n");
				return text(`The agent asks:\n${asked}\nAsk the user, answer with answer_question, then call check_task with task_id "${id}".`);
			}
			if (Date.now() >= deadline || signal?.aborted) {
				return text(waits[0] === undefined ? `Still working. ${later}` : `Still working: it waits for ${waits[0].kind === "approval" ? `someone to approve ${waits[0].label}, which cannot be done here` : waits[0].label}. ${later}`);
			}
			await harbor.tasks.wait(id, { timeoutMs: Math.min(1000, Math.max(1, deadline - Date.now())) }).catch(() => {});
		}
	};

	const input = <T>(properties: Record<string, { type: "string"; description: string }>, optional: string[] = []) =>
		fromJsonSchema<T>({ type: "object", properties, required: Object.keys(properties).filter((name) => !optional.includes(name)), additionalProperties: false });
	const taskId = { task_id: { type: "string", description: "The task's id" } } as const;

	const factory = (): McpServer => {
		const tasks = new TasksExtension(store, { principal: (ctx) => userOf(ctx.http?.authInfo), defaultTtlMs: null });
		const server = new McpServer({ name: options.name, version: options.version }, { extensions: [tasks] });
		const caller = (ctx: ServerContext) => userOf(ctx.http?.authInfo);
		for (const [name, { description }] of Object.entries(options.agents)) {
			server.registerTool(
				name,
				{
					description,
					inputSchema: input<{ task: string; conversation_id?: string }>(
						{
							task: { type: "string", description: "What to do. The agent sees only this and its conversation, so include everything it needs." },
							conversation_id: { type: "string", description: "To follow up: the conversation_id an earlier answer came with. The agent remembers that conversation. Leave out to begin a new one." },
						},
						["conversation_id"],
					),
				},
				async ({ task, conversation_id }, ctx) => {
					// Said as a tool's failure, so the model can correct it.
					if (conversation_id !== undefined && (await find(conversation_id, caller(ctx))) === undefined) return text(`No conversation ${conversation_id}`, true);
					if (declaresTasksExtension(ctx)) return tasks.create(ctx, { ttlMs: null, context: { tool: name, content: task, conversation: conversation_id } });
					return report(await start(name, task, conversation_id, caller(ctx), undefined), caller(ctx), ctx.mcpReq.signal);
				},
			);
		}
		server.registerTool("check_task", { description: "Get the answer of a task that was still working, or where it stands.", inputSchema: input<{ task_id: string }>(taskId), annotations: { readOnlyHint: true } }, ({ task_id }, ctx) =>
			report(task_id, caller(ctx), ctx.mcpReq.signal),
		);
		server.registerTool(
			"answer_question",
			{
				description: "Answer a question an agent asked. Ask the user first; do not make the answer up.",
				inputSchema: input<{ task_id: string; question_id: string; answer: string }>({ ...taskId, question_id: { type: "string", description: "The question's id" }, answer: { type: "string", description: "The user's answer" } }),
			},
			async ({ task_id, question_id, answer: given }, ctx) => {
				const task = await find(task_id, caller(ctx));
				const wait = task === undefined ? undefined : (await waitsOf(task)).find((each) => each.id === question_id);
				if (wait === undefined || wait.kind === "approval" || !mayAnswer(wait, caller(ctx))) return text("No such question is open", true);
				return (await answer(wait, given)) ? text(`Answered. Call check_task with task_id "${task_id}".`) : text("It was answered already", true);
			},
		);
		server.registerTool("cancel_task", { description: "Stop a task.", inputSchema: input<{ task_id: string }>(taskId) }, async ({ task_id }, ctx) =>
			(await store.cancel(task_id, { principal: caller(ctx) })) ? text("Stopped") : text(`No task ${task_id}`, true),
		);
		return server;
	};
	for (const name of ["check_task", "answer_question", "cancel_task"]) if (name in options.agents) throw new Error(`"${name}" is the name of a tool of the endpoint itself`);

	const handler = createMcpHandler(factory, { onerror: options.onerror });
	return {
		fetch: async (request, given = {}) => {
			if (given.authInfo === undefined && options.allowAnonymous !== true) {
				return Response.json({ error: "unauthorized" }, { status: 401, headers: { "www-authenticate": "Bearer" } });
			}
			return handler.fetch(request, given);
		},
		close: () => handler.close(),
	};
}
