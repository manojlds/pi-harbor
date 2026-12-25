import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineExtension, defineTool } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { approvals, delegateTool, type Harbor } from "../src/index.ts";
import { type WorkflowOptions, workflows } from "../src/workflows.ts";
import { textOf } from "../src/transcript.ts";

/**
 * Agents for the task tests, `lead` and `worker`, alike but for `onSettled`, with a scripted model. An input is commands
 * separated by `;`, each a tool call of one turn: `delegate <agent> <task, with , for ;>`, `background <agent> <task>`,
 * `danger <text>`, `question <text>`, `hang`. `recall` lists all inputs so far.
 * `script <code>` runs a workflow script, in which PREFIX is the agents' prefix. Anything else is echoed.
 */
function models(prefix: string) {
	const faux = fauxProvider({ provider: "faux", api: "faux-tasks", models: [{ id: "m" }] });
	const step: Parameters<typeof faux.setResponses>[0][number] = (request) => {
		faux.appendResponses([step]);
		const results: string[] = [];
		for (const message of [...request.messages].reverse()) {
			if (message.role !== "toolResult") break;
			results.unshift(textOf(message.content));
		}
		if (results.length > 0) return fauxAssistantMessage(`got: ${results.join(" + ")}`);
		const input = textOf(request.messages.at(-1)?.content);
		if (input.startsWith("script ")) return fauxAssistantMessage([fauxToolCall("codemode", { code: input.slice(7).replaceAll("PREFIX", prefix) })], { stopReason: "toolUse" });
		if (input === "recall") return fauxAssistantMessage(`you said: ${request.messages.filter((message) => message.role === "user").map((message) => textOf(message.content)).join(" | ")}`);
		const calls = input.split(";").flatMap((command) => {
			const [name, ...rest] = command.trim().split(/\s+/);
			if (name === "delegate" || name === "background") {
				return [fauxToolCall("delegate", { agent: `${prefix}${rest[0]}`, task: rest.slice(1).join(" ").replaceAll(",", ";"), ...(name === "background" ? { background: true } : {}) })];
			}
			if (name === "danger" || name === "question" || name === "hang" || name === "slow") return [fauxToolCall(name, { text: rest.join(" ") })];
			return [];
		});
		return calls.length > 0 ? fauxAssistantMessage(calls, { stopReason: "toolUse" }) : fauxAssistantMessage(`echo: ${input}`);
	};
	faux.setResponses(Array.from({ length: 50 }, () => step));
	const created = createModels();
	created.setProvider(faux.provider);
	return created;
}

/** `prefix` keeps the servers of one test file from running the sessions of another. */
export function defineTaskAgents(harbor: Harbor, prefix: string, onSettled: (sessionId: string) => void = () => {}, flow: Partial<WorkflowOptions> = {}): void {
	for (const agent of ["lead", "worker"]) {
		harbor.defineAgent(`${prefix}${agent}`, (session) => {
			const parameters = obj({ text: str() });
			const danger = defineTool({
				name: "danger",
				description: "Does something that needs approval",
				parameters,
				execute: async (args) => {
					await harbor.pool.query("INSERT INTO test_danger VALUES ($1, $2)", [session.id, args.text]);
					return { output: [{ type: "text", text: `did ${args.text}` }] };
				},
			});
			const question = defineTool({
				name: "question",
				description: "Asks a person",
				parameters,
				replay: "safe",
				execute: async (args, api, context) => {
					const ran = await session.tasks.run(api, { ask: { kind: "question", data: { text: args.text } } }, context, args.text === "quick" ? { timeoutMs: 400 } : {});
					if (ran.park !== undefined) return ran.park;
					const { ask } = ran.outcomes;
					return { output: [{ type: "text", text: ask.status === "done" ? ask.text : `${ask.status}: ${ask.reason}` }] };
				},
			});
			const hang = defineTool({
				name: "hang",
				description: "Works until stopped",
				parameters,
				execute: async (_args, _api, context) => {
					await new Promise((_, reject) => context.abortSignal?.addEventListener("abort", () => reject(new Error("stopped")), { once: true }));
					return { output: [] };
				},
			});
			const slow = defineTool({
				name: "slow",
				description: "Takes as many ms as text says, and keeps a row of each time it got to its end",
				parameters,
				execute: async (args) => {
					await new Promise((resolve) => setTimeout(resolve, Number.parseInt(args.text, 10)));
					await harbor.pool.query("INSERT INTO test_danger VALUES ($1, $2)", [session.id, args.text]);
					return { output: [{ type: "text", text: `slept ${args.text}` }] };
				},
			});
			const delegate = delegateTool(session, { agents: { [`${prefix}lead`]: "leads", [`${prefix}worker`]: "works" }, background: true });
			const registry = createRegistry();
			registry.install(defineExtension({ name: "tasks-test", tools: [danger, question, hang, slow, delegate] }));
			registry.install(approvals(session, { needs: ({ name }) => (name === "danger" ? "it is dangerous" : false) }));
			registry.install(workflows(session, { agents: { [`${prefix}worker`]: "works" }, maxRuns: 12, atOnce: 3, ...flow }));
			return {
				models: models(prefix),
				registry,
				model: { provider: "faux", modelId: "m" },
				...(agent === "lead" ? { onSettled: ({ sessionId }) => onSettled(sessionId) } : {}),
			};
		});
	}
}
