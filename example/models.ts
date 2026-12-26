import { calculateCost, createModels, type Models } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxText, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { builtinModels } from "@earendil-works/pi-ai/providers/all";
import { textOf } from "../src/transcript.ts";

/** Every provider Pi AI knows, each with the key its own tools use, such as `ANTHROPIC_API_KEY` or `OPENAI_API_KEY`. */
export const realModels = builtinModels();

/** `provider/model`, such as `anthropic/claude-sonnet-5-6`. */
export const modelOf = (name: string): { provider: string; modelId: string } => {
	const slash = name.indexOf("/");
	return { provider: name.slice(0, slash), modelId: name.slice(slash + 1) };
};

/** What `MODEL` names, if it is there and has its key. Undefined if it is not set: then the scripted model answers. */
export async function chosenModel(): Promise<string | undefined> {
	const name = process.env.MODEL;
	if (!name) return undefined;
	const { provider, modelId } = modelOf(name);
	if (realModels.getProvider(provider) === undefined) throw new Error(`MODEL=${name}: give it as provider/model, with one of these providers: ${realModels.getProviders().map((each) => each.id).join(", ")}`);
	if (realModels.getModel(provider, modelId) === undefined) throw new Error(`MODEL=${name}: ${provider} has ${realModels.getModels(provider).map((each) => each.id).join(", ")}`);
	if ((await realModels.checkAuth(provider)) === undefined) throw new Error(`MODEL=${name}: there is no API key for ${provider} in the environment or .env`);
	return name;
}

const WORDS = "the harbor keeps every session in one database so that any server can take it over and go on where another one stopped".split(" ");
const words = (count: number) => Array.from({ length: count }, (_, index) => WORDS[index % WORDS.length]).join(" ");

/**
 * A model that follows a script and costs nothing, with made-up prices. It knows `research <a>, <b>, ...`,
 * `make <name> to <task>`, `ask <question>`, `publish <text>` and `write <number> words`.
 */
export function scriptedModels(role: "assistant" | "researcher" | "checker" | "specialist", tokensPerSecond = 60, name: (agent: string) => string = (agent) => agent): Models {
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
		if (last?.role === "toolResult") return fauxAssistantMessage(role === "assistant" ? (text.includes("in the background") ? "They are at work. You can go on asking." : text) : `Report: ${words(60)}. The checker says: ${text.slice(0, 80)}`);
		if (role === "specialist") return fauxAssistantMessage(`As asked: ${text.slice(0, 200)}. ${words(20)}.`);
		if (role === "checker") return fauxAssistantMessage(`This holds: ${words(20)}.`);
		if (role === "researcher") return call(fauxToolCall("delegate", { agent: name("checker"), title: "fact check", task: `Is this right about ${text}? ${words(40)}` }));
		const [command, rest] = [/^\w+/.exec(text)?.[0].toLowerCase(), text.replace(/^\w+\s*/, "")];
		if (text.startsWith("Background task ")) return fauxAssistantMessage(`A report came in. ${words(30)}.`);
		if (command === "research" && rest !== "") return fauxAssistantMessage([fauxText("I'll have that researched."), ...rest.split(/\s*,\s*/).map((topic) => fauxToolCall("delegate", { agent: name("researcher"), task: topic, title: topic }))], { stopReason: "toolUse" });
		const made = /^(\S+) to (.+)$/s.exec(rest);
		if (command === "make" && made) return call(fauxToolCall("create_agent", { name: made[1], instructions: `You are ${made[1]}. Be brief.`, tools: ["wikipedia"], task: made[2] }));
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
