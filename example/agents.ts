import { createRegistry, defineExtension, defineTool } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { approvals, createAgentTool, delegateTool, dynamicAgent, type Harbor, questionTool } from "../src/index.ts";
import { realModels, scriptedModels } from "./models.ts";
import { wikipedia } from "./wikipedia.ts";

/**
 * All agents, defined once. Every process calls this: the chat server, the workers, `pi-harbor dev`, the tests.
 * `on: "workers"` marks those whose work goes to workers when there are any.
 */
export function defineAgents(harbor: Harbor, options: { prefix?: string; model?: string; tokensPerSecond?: number; maxCost?: number } = {}): void {
	const { prefix = "", model, tokensPerSecond, maxCost = 0.25 } = options;
	const name = (agent: string) => prefix + agent;
	const use = (role: "assistant" | "researcher" | "checker" | "specialist") => ({
		models: model === undefined ? scriptedModels(role, tokensPerSecond, name) : realModels(),
		model: model === undefined ? { provider: "scripted", modelId: role === "assistant" ? "large" : "small" } : { provider: "opencode-go", modelId: model },
	});

	/** Agents the assistant makes up: it writes their instructions and picks from these tools. */
	const specialist = dynamicAgent({ name: name("specialist"), ...use("specialist"), maxTurns: 10, tools: [wikipedia] });

	const publish = defineTool({
		name: "publish",
		description: "Publishes a text for everyone to read",
		parameters: obj({ text: str() }),
		execute: async ({ text }) => ({ output: [{ type: "text", text: `Published ${text.length} characters.` }] }),
	});

	// The one people chat with. It runs on the server and never waits for the others.
	harbor.defineAgent(name("assistant"), (session) => {
		const registry = createRegistry();
		registry.install(
			defineExtension({
				name: "assistant",
				tools: [
					delegateTool(session, { agents: { [name("researcher")]: "Researches one topic and reports. Start one for each topic." }, background: "always" }),
					createAgentTool(session, specialist, { background: "always" }),
					questionTool(session),
					publish,
				],
			}),
		);
		registry.install(approvals(session, { needs: (call) => call.name === "publish" && "everyone can read it" }));
		return {
			...use("assistant"),
			registry,
			maxTurns: 20,
			maxCost,
			instructions: "You are a helpful assistant in a chat. Answer briefly. Give each separate topic that needs research to a researcher, and make up an agent for other work that takes a while; their answers arrive as messages.",
		};
	});

	// The ones that work for it, on workers.
	harbor.defineAgent(
		name("researcher"),
		(session) => {
			const registry = createRegistry();
			registry.install(defineExtension({ name: "researcher", tools: [wikipedia, delegateTool(session, { agents: { [name("checker")]: "Checks a statement and says what is wrong with it" } })] }));
			return { ...use("researcher"), registry, maxTurns: 10, instructions: "You look a topic up and report on it in at most five sentences, with your sources. Have the checker check your most important statement first, once." };
		},
		{ on: "workers" },
	);
	harbor.defineAgent(
		name("checker"),
		() => {
			const registry = createRegistry();
			registry.install(defineExtension({ name: "checker", tools: [wikipedia] }));
			return { ...use("checker"), registry, maxTurns: 5, instructions: "You check a statement and answer in one or two sentences." };
		},
		{ on: "workers" },
	);
	harbor.defineAgent(specialist.name, specialist.definition, { on: "workers" });
}

/** For `pi-harbor dev example/agents.ts`, which runs them all in one process. */
export default (harbor: Harbor) => defineAgents(harbor, { model: process.env.CHAT_MODEL });
export const examples = ["Research Rotterdam, Singapore", "Make Poet to write four lines about harbors", "Ask me which harbor I like most", "Publish Hello everyone"];
