import { calculateCost, createModels, type Models } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxText, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { opencodeGoProvider } from "@earendil-works/pi-ai/providers/opencode-go";
import { createRegistry, defineExtension, defineTool } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { approvals, delegateTool, type Harbor, questionTool } from "../src/index.ts";
import { textOf } from "../src/transcript.ts";

/**
 * The agents of the example: an assistant that hands research to researchers, who have a checker each.
 *
 * `pnpm run dev` opens the page. They run on a scripted model with made-up prices, unless `CHAT_MODEL` names one of
 * OpenCode Go, such as `hy4-flash` (needs `OPENCODE_API_KEY`), which costs money. The script knows `research <a>, <b>, ...`, `ask <question>`, `publish <text>` and `write <words>`.
 */
export function defineChatAgents(harbor: Harbor, options: { prefix?: string; model?: string; tokensPerSecond?: number; maxCost?: number } = {}): void {
	const { prefix = "", model, tokensPerSecond = 60, maxCost } = options;
	const name = (agent: string) => prefix + agent;
	type Role = "assistant" | "researcher" | "checker";
	const use = (role: Role, scripted: string) => ({
		models: model === undefined ? scriptedModels(role, name, tokensPerSecond) : realModels(),
		model: model === undefined ? { provider: "scripted", modelId: scripted } : { provider: "opencode-go", modelId: model },
	});
	const publish = defineTool({
		name: "publish",
		description: "Publishes a text for everyone to read",
		parameters: obj({ text: str() }),
		execute: async ({ text }) => ({ output: [{ type: "text", text: `Published ${text.length} characters.` }] }),
	});

	harbor.defineAgent(name("assistant"), (session) => {
		const registry = createRegistry();
		const agents = { [name("researcher")]: "Researches one topic and reports. Start one for each topic." };
		registry.install(defineExtension({ name: "assistant", tools: [delegateTool(session, { agents, background: "always" }), questionTool(session), publish] }));
		registry.install(approvals(session, { needs: (call) => call.name === "publish" && "everyone can read it" }));
		return { ...use("assistant", "large"), registry, maxTurns: 20, ...(maxCost === undefined ? {} : { maxCost }), instructions: "You are a helpful assistant in a chat. Answer briefly. Give each separate topic that needs research to a researcher; their reports arrive as messages." };
	});
	harbor.defineAgent(name("researcher"), (session) => {
		const registry = createRegistry();
		registry.install(defineExtension({ name: "researcher", tools: [delegateTool(session, { agents: { [name("checker")]: "Checks a statement and says what is wrong with it" } })] }));
		return { ...use("researcher", "small"), registry, maxTurns: 10, instructions: "You report what you know about a topic in at most five sentences. Have the checker check your most important statement first, once." };
	});
	harbor.defineAgent(name("checker"), () => ({ ...use("checker", "small"), registry: createRegistry(), maxTurns: 3, instructions: "You check a statement and answer in one or two sentences." }));
}

/** `CHAT_MAX_COST`: US dollars one conversation may cost, with the agents under it. Default 0.25. */
export default (harbor: Harbor) => defineChatAgents(harbor, { model: process.env.CHAT_MODEL, maxCost: Number(process.env.CHAT_MAX_COST ?? 0.25) });
export const examples = ["Research Rotterdam, Singapore", "Ask me which harbor I like most", "Publish Hello everyone", "Write 400 words about harbors"];

const realModels = (): Models => {
	const models = createModels();
	models.setProvider(opencodeGoProvider());
	return models;
};

const WORDS = "the harbor keeps every session in one database so that any server can take it over and go on where another one stopped".split(" ");
const words = (count: number) => Array.from({ length: count }, (_, index) => WORDS[index % WORDS.length]).join(" ");

function scriptedModels(role: "assistant" | "researcher" | "checker", name: (agent: string) => string, tokensPerSecond: number): Models {
	const faux = fauxProvider({
		provider: "scripted",
		api: "scripted-chat",
		tokensPerSecond,
		models: [
			{ id: "large", contextWindow: 8_000, cost: { input: 3, output: 15, cacheRead: 0.3, cacheWrite: 3.75 } },
			{ id: "small", contextWindow: 2_000, cost: { input: 0.8, output: 4, cacheRead: 0.08, cacheWrite: 1 } },
		],
	});
	const step: Parameters<typeof faux.setResponses>[0][number] = (request) => {
		faux.appendResponses([step]);
		const last = request.messages.at(-1);
		const text = textOf(last?.content);
		const call = (...calls: ReturnType<typeof fauxToolCall>[]) => fauxAssistantMessage(calls, { stopReason: "toolUse" });
		if (last?.role === "toolResult") return fauxAssistantMessage(role === "assistant" ? (text.includes("in the background") ? "The researchers are at work. You can go on asking." : text) : `Report: ${words(60)}. The checker says: ${text.slice(0, 80)}`);
		if (role === "checker") return fauxAssistantMessage(`This holds: ${words(20)}.`);
		if (role === "researcher") return call(fauxToolCall("delegate", { agent: name("checker"), title: "fact check", task: `Is this right about ${text}? ${words(40)}` }));
		const [command, rest] = [/^\w+/.exec(text)?.[0].toLowerCase(), text.replace(/^\w+\s*/, "")];
		if (text.startsWith("Background task ")) return fauxAssistantMessage(`A report came in. ${words(30)}.`);
		if (command === "research" && rest !== "") return fauxAssistantMessage([fauxText("I'll have that researched."), ...rest.split(/\s*,\s*/).map((topic) => fauxToolCall("delegate", { agent: name("researcher"), task: topic, title: topic }))], { stopReason: "toolUse" });
		if (command === "ask") return call(fauxToolCall("ask_user", { question: rest || "Which one do you mean?" }));
		if (command === "publish") return call(fauxToolCall("publish", { text: rest }));
		if (command === "write") return fauxAssistantMessage(words(Math.min(2_000, Number.parseInt(rest, 10) || 100)));
		return fauxAssistantMessage(`You said “${text.slice(0, 200)}”. ${words(20)}.`);
	};
	faux.setResponses([step, step]);

	// The scripted provider counts tokens and charges nothing: charge its made-up prices.
	const charge = <T>(message: T): T => {
		const { model, usage } = message as { model: string; usage: Parameters<typeof calculateCost>[1] };
		const priced = faux.provider.getModels().find((each) => each.id === model);
		if (priced !== undefined) usage.cost = calculateCost(priced, usage);
		return message;
	};
	const charged = (stream: ReturnType<typeof faux.provider.stream>) => {
		const [events, result] = [stream[Symbol.asyncIterator].bind(stream), stream.result.bind(stream)];
		return Object.assign(stream, {
			result: async () => charge(await result()),
			[Symbol.asyncIterator]: async function* () {
				for await (const event of { [Symbol.asyncIterator]: events }) {
					if (event.type === "done") charge(event.message);
					else if (event.type === "error") charge(event.error);
					yield event;
				}
			},
		});
	};
	const models = createModels();
	models.setProvider({
		...faux.provider,
		stream: (...args: Parameters<typeof faux.provider.stream>) => charged(faux.provider.stream(...args)),
		streamSimple: (...args: Parameters<typeof faux.provider.streamSimple>) => charged(faux.provider.streamSimple(...args)),
	} as typeof faux.provider);
	return models;
}
