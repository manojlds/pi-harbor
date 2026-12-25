import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineExtension } from "@earendil-works/pi-durable";
import { delegateTool, type Harbor } from "../src/index.ts";
import { textOf } from "../src/transcript.ts";

/** A chat agent that hands `work <task>` to `<prefix>lead`, always in the background, and echoes anything else. */
export function defineChatAgent(harbor: Harbor, prefix: string): void {
	harbor.defineAgent(`${prefix}chat`, (session) => {
		const faux = fauxProvider({ provider: "faux", api: "faux-chat", models: [{ id: "m" }] });
		const step: Parameters<typeof faux.setResponses>[0][number] = (request) => {
			faux.appendResponses([step]);
			const last = request.messages.at(-1);
			const text = textOf(last?.content);
			if (last?.role === "toolResult") return fauxAssistantMessage(`started: ${text}`);
			return text.startsWith("work ") ? fauxAssistantMessage([fauxToolCall("delegate", { agent: `${prefix}lead`, task: text.slice(5) })], { stopReason: "toolUse" }) : fauxAssistantMessage(`echo: ${text}`);
		};
		faux.setResponses(Array.from({ length: 50 }, () => step));
		const models = createModels();
		models.setProvider(faux.provider);
		const registry = createRegistry();
		registry.install(defineExtension({ name: "chat", tools: [delegateTool(session, { agents: { [`${prefix}lead`]: "does the work" }, background: "always" })] }));
		return { models, registry, model: { provider: "faux", modelId: "m" } };
	});
}
