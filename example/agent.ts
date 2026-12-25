import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineDoc, defineExtension, defineTool } from "@earendil-works/pi-durable";
import { num, obj, str } from "@earendil-works/pi-schema";
import type { AgentDefinition, Harbor } from "../src/index.ts";

/**
 * The demo agent, after `../pi-rivet/src/agent.ts`: a scripted model (no paid calls) and one slow tool
 * whose progress is committed tick by tick, so it shows which server did what.
 */

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

type Text = { type: string; text?: string };
export const textOf = (content: unknown): string =>
	typeof content === "string"
		? content
		: Array.isArray(content)
			? (content as Text[]).map((part) => part.text ?? "").join("")
			: "";

/** The long answer `say <n>` gets: n numbered words. */
export const sayText = (words: number): string => Array.from({ length: words }, (_, index) => `word${index + 1}`).join(" ");

export const MODEL = { provider: "faux", modelId: "scripted" } as const;

/** It answers from the transcript alone, so another server gives the same answer as the one that died. */
export function scriptedModels(here: string, tokensPerSecond?: number) {
	const faux = fauxProvider({
		provider: MODEL.provider,
		api: "faux-scripted",
		models: [{ id: MODEL.modelId }],
		// Unset, an answer arrives whole; set, it streams at this pace.
		tokensPerSecond,
	});
	const step: Parameters<typeof faux.setResponses>[0][number] = (transcript) => {
		// One process serves many sessions from one in-memory queue, so each answer puts a step back.
		faux.appendResponses([step]);
		const last = transcript.messages.at(-1);
		if (last?.role === "toolResult") return fauxAssistantMessage(`[${here}] tool said: ${textOf(last.content)}`);
		const input = textOf(last?.content).trim();
		const [command, first] = input.split(/\s+/);
		if (command === "wait") {
			return fauxAssistantMessage(fauxToolCall("wait", { ticks: Number(first) }), { stopReason: "toolUse" });
		}
		if (command === "ask") {
			const [, peer, ...task] = input.split(/\s+/);
			return fauxAssistantMessage(fauxToolCall("ask", { session: peer ?? "", task: task.join(" ") }), { stopReason: "toolUse" });
		}
		if (command === "say") return fauxAssistantMessage(sayText(Number(first)));
		return fauxAssistantMessage(`[${here}] echo: ${input}`);
	};
	faux.setResponses(Array.from({ length: 1000 }, () => step));
	const models = createModels();
	models.setProvider(faux.provider);
	return models;
}

/** How far each `wait` call got, by call ID. */
const Progress = defineDoc<{ ticks: Record<string, number> }>({
	kind: "app.progress",
	version: 1,
	scope: "conversation",
	history: "latest",
	fork: "initial",
	initial: () => ({ ticks: {} }),
	checkpointWhen: () => false,
});

export function demoRegistry(here: string, tickMs: number, session: { id: string; harbor: Harbor; agent: string }) {
	const ask = defineTool({
		name: "ask",
		description: "Ask another session, wherever it runs, and wait for its answer",
		parameters: obj({ session: str(), task: str() }),
		replay: "safe",
		execute: async (args, api) => {
			const peer = await session.harbor.sessions.create(session.agent, { id: args.session });
			// Keyed on this call, so a rerun after a crash finds the first ask instead of asking twice.
			const answer = await peer.ask(args.task, { requestId: `ask:${session.id}:${api.taskId}` });
			const text = answer.status === "done" ? answer.text : `unanswered: ${answer.reason}`;
			return { output: [{ type: "text", text }] };
		},
	});
	const wait = defineTool({
		name: "wait",
		description: "Work for n ticks",
		parameters: obj({ ticks: num() }),
		replay: "safe",
		execute: async (args, api, ctx) => {
			// The tick reached is committed with the tick's entry, so a rerun on another server continues after it.
			const done = (await api.snapshot(Progress, api.conversationId, ctx))?.ticks[api.callId] ?? 0;
			const ran: number[] = [];
			for (let tick = done + 1; tick <= args.ticks; tick++) {
				await sleep(tickMs);
				ran.push(tick);
				await api.commit(async (tx) => {
					await tx.appendEntry(api.conversationId, { kind: "app.tick", data: { tick, by: here } });
					(await tx.doc(Progress, api.conversationId)).ticks[api.callId] = tick;
				}, ctx);
			}
			const range = `${ran[0] ?? "-"}..${ran.at(-1) ?? "-"}`;
			return { output: [{ type: "text", text: `waited ${args.ticks} ticks; this attempt ran ${range}` }] };
		},
	});
	const registry = createRegistry();
	registry.install(defineExtension({ name: "spike", tools: [wait, ask] }));
	return registry;
}

/** The demo agent as a server defines it. `here` names the server in what it writes, so tests see who did what. */
export const demoAgent =
	(harbor: Harbor, here: string, options: { tickMs: number; tokensPerSecond?: number; progressMs?: number; agent?: string }) =>
	(session: { id: string }): AgentDefinition => ({
		models: scriptedModels(here, options.tokensPerSecond),
		registry: demoRegistry(here, options.tickMs, { id: session.id, harbor, agent: options.agent ?? "demo" }),
		model: MODEL,
		settings:
			options.progressMs === undefined
				? undefined
				: { progress: { partialIntervalMs: options.progressMs, persistWithinMs: options.progressMs } },
		actions: {
			/** Append a note to the transcript, and say how many there are and which server wrote this one. */
			note: async ({ root }, input) => {
				const { text } = input as { text: string };
				await root.commit((tx) => tx.appendEntry(root.id, { kind: "app.note", data: { text, by: here } }), BACKGROUND_CONTEXT);
				const page = await root.entries({ order: "ascending" }, 1000, undefined, BACKGROUND_CONTEXT);
				return { notes: page.items.filter((entry) => entry.kind === "app.note").length, by: here };
			},
			fail: () => {
				throw new Error("as asked");
			},
		},
	});
