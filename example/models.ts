import { openAICompletionsApi } from "@earendil-works/pi-ai/api/openai-completions.lazy";
import { calculateCost, createModels, createProvider, type Models } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxText, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { builtinModels } from "@earendil-works/pi-ai/providers/all";
import type { ReportedCost } from "../src/index.ts";
import { textOf } from "../src/transcript.ts";

/** Every provider Pi AI knows, each with the key its own tools use, such as `ANTHROPIC_API_KEY` or `OPENAI_API_KEY`. */
export const realModels = builtinModels();

/**
 * A gateway that speaks OpenAI's chat completions, such as a company's own in front of several providers:
 * `MODEL=gateway/<the model's name there>`, with `OPENAI_API_BASE` and `OPENAI_API_KEY`. What else it needs is in `.env` too:
 *
 * - `GATEWAY_HEADERS`: JSON of headers sent with every request, such as a second token or who pays.
 * - `GATEWAY_COST`: US dollars per million tokens as `input,output,cacheRead,cacheWrite`. Without it requests cost 0,
 *   and spending limits never hold.
 * - `GATEWAY_COMPAT`: JSON of Pi AI's `compat` for the models behind it, such as `{"cacheControlFormat":"anthropic"}`.
 * - `GATEWAY_CONTEXT`: the model's context window in tokens. Default 200,000.
 * - `GATEWAY_REPORTED_COST`: where the gateway says what a request cost, in US dollars: `event:usage.cost` for a field
 *   of a stream event, `header:<name>` for a response header. See `reportedCost` below.
 */
function gateway(modelId: string) {
	const { OPENAI_API_BASE: base, OPENAI_API_KEY: apiKey } = process.env;
	if (!base || !apiKey) throw new Error("MODEL=gateway/...: set OPENAI_API_BASE and OPENAI_API_KEY in the environment or .env");
	const json = (name: string) => {
		try {
			return JSON.parse(process.env[name] || "{}") as Record<string, string>;
		} catch {
			throw new Error(`${name} must be JSON`);
		}
	};
	const [input = 0, output = 0, cacheRead = 0, cacheWrite = 0] = (process.env.GATEWAY_COST ?? "").split(",").map(Number).filter(Number.isFinite);
	const baseUrl = base.replace(/\/+$/, "").replace(/(\/v1)?$/, "/v1");
	const headers = json("GATEWAY_HEADERS");
	return createProvider({
		id: "gateway",
		name: "OpenAI-compatible gateway",
		baseUrl,
		headers,
		auth: { apiKey: { name: "OPENAI_API_KEY", resolve: async () => ({ auth: { apiKey }, source: "OPENAI_API_KEY" }) } },
		models: [
			{
				id: modelId,
				name: modelId,
				api: "openai-completions",
				provider: "gateway",
				baseUrl,
				headers,
				compat: json("GATEWAY_COMPAT"),
				reasoning: true,
				input: ["text"],
				cost: { input, output, cacheRead, cacheWrite },
				contextWindow: Number(process.env.GATEWAY_CONTEXT) || 200_000,
				maxTokens: 16_384,
				type: "chat",
			},
		],
		api: openAICompletionsApi(),
	});
}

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
	if (provider === "gateway") realModels.setProvider(gateway(modelId));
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

/**
 * A harbor's `reportedCost` from `GATEWAY_REPORTED_COST`, or none: `event:<path>` reads a number at that path of each
 * event of the stream (`event:usage.cost`), `header:<name>` reads one from a response header.
 */
export function reportedCost(spec = process.env.GATEWAY_REPORTED_COST): ReportedCost | undefined {
	const [kind, where] = (spec ?? "").split(/:(.*)/s) as [string, string | undefined];
	if (!where) return undefined;
	const number = (value: unknown) => (value === undefined || value === null || value === "" ? undefined : Number(value));
	if (kind === "header") return { headers: (headers) => number(headers[where.toLowerCase()]) };
	if (kind === "event") return { event: (event) => number(where.split(".").reduce<unknown>((at, key) => (at as Record<string, unknown> | null | undefined)?.[key], event)) };
	throw new Error(`GATEWAY_REPORTED_COST must be event:<path> or header:<name>, not ${spec}`);
}
