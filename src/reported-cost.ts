import type { AssistantMessage, AssistantMessageEventStream, Model, Models } from "@earendil-works/pi-ai";
import { createAssistantMessageEventStream } from "@earendil-works/pi-ai/utils/event-stream";
import type { ClientBase } from "pg";

type Sql = Pick<ClientBase, "query">;

/**
 * Where a model request's price is found when the service says what it billed and Pi AI does not read it (it does for
 * OpenRouter): in the headers of its response, or in an event of its stream. Each returns US dollars, or undefined when
 * it is not there. Of several the last counts, as a stream's final event has the whole request.
 */
export interface ReportedCost {
	/** Called with the headers of each response, lower-cased names. */
	headers?(headers: Readonly<Record<string, string>>, model: { readonly provider: string; readonly id: string }): number | undefined;
	/** Called with each event of the stream as the provider sent it, for the APIs whose Pi AI adapter passes them on. */
	event?(event: unknown, model: { readonly provider: string; readonly id: string }): number | undefined;
}

const valid = (cost: unknown): cost is number => typeof cost === "number" && Number.isFinite(cost) && cost >= 0;

/** Adds what a request was said to cost to what its session's model was said to cost so far. */
export async function noteReported(sql: Sql, sessionId: string, model: string, cost: number): Promise<void> {
	await sql.query(
		`INSERT INTO ph_reported (session_id, model, cost, requests) VALUES ($1, $2, $3, 1)
		 ON CONFLICT (session_id, model) DO UPDATE SET cost = ph_reported.cost + excluded.cost, requests = ph_reported.requests + 1`,
		[sessionId, model, cost],
	);
}

/**
 * `models` that note what each request was said to cost. With `reported`, a price it finds becomes the request's
 * total, as Pi AI does itself for a provider it knows to say one; the parts by list price stay as they are, and are
 * the estimate. `note` is called for every request that has a reported price, before its answer is passed on.
 */
export function costedModels(models: Models, reported: ReportedCost | undefined, note: (model: string, cost: number) => Promise<void>): Models {
	type Any = (...args: never[]) => unknown;
	type Options = { onResponse?: (response: { status: number; headers: Record<string, string> }, model: Model<never>) => void | Promise<void>; onProviderStreamEvent?: (data: unknown, model: Model<never>) => void | Promise<void> } | undefined;
	/** The request's options with this one's ears on, and what they heard. */
	const listening = (model: Model<never>, options: Options) => {
		const of = { provider: model.provider, id: model.id };
		const heard: { cost?: number } = {};
		const keep = (find: () => number | undefined) => {
			try {
				const cost = find();
				if (valid(cost)) heard.cost = cost;
			} catch {
				// A reader that fails leaves the request unpriced by the provider, not failed.
			}
		};
		if (reported === undefined) return { options, heard };
		const { headers, event } = reported;
		const all: Options = {
			...options,
			...(headers === undefined ? {} : { onResponse: async (response, m) => (keep(() => headers.call(reported, response.headers, of)), options?.onResponse?.(response, m)) }),
			...(event === undefined ? {} : { onProviderStreamEvent: async (data, m) => (keep(() => event.call(reported, data, of)), options?.onProviderStreamEvent?.(data, m)) }),
		};
		return { options: all, heard };
	};
	const settle = async (message: AssistantMessage, heard: { cost?: number }): Promise<void> => {
		const { cost } = message.usage;
		if (heard.cost !== undefined) {
			cost.total = heard.cost;
			cost.totalFromProvider = true;
		}
		if (cost.totalFromProvider !== true || !valid(cost.total)) return;
		// Not noted is a figure missing from `reported`; the request itself counts in full either way.
		await Promise.resolve(note(`${message.provider}/${message.model}`, cost.total)).catch(() => {});
	};
	const replaced: Record<string, unknown> = {};
	for (const name of ["stream", "streamSimple"] as const) {
		replaced[name] = (model: Model<never>, context: unknown, given: Options) => {
			const { options, heard } = listening(model, given);
			const out = createAssistantMessageEventStream();
			void (async () => {
				try {
					for await (const event of (models[name] as Any)(...([model, context, options] as never[])) as AssistantMessageEventStream) {
						if (event.type === "done") await settle(event.message, heard);
						out.push(event);
					}
				} catch (error) {
					out.push({ type: "error", reason: "error", error: failure(model, String((error as Error)?.message ?? error)) });
				}
			})();
			return out;
		};
	}
	for (const name of ["complete", "completeSimple"] as const) {
		replaced[name] = async (model: Model<never>, context: unknown, given: Options) => {
			const { options, heard } = listening(model, given);
			const message = (await (models[name] as Any)(...([model, context, options] as never[]))) as AssistantMessage;
			if (message.stopReason !== "error" && message.stopReason !== "aborted") await settle(message, heard);
			return message;
		};
	}
	return new Proxy(models, {
		get: (target, name) => {
			if (typeof name === "string" && Object.hasOwn(replaced, name)) return replaced[name];
			const value = Reflect.get(target, name, target) as unknown;
			// Classes with private fields must be called as themselves.
			return typeof value === "function" ? value.bind(target) : value;
		},
	});
}

const failure = (model: Model<never>, errorMessage: string): AssistantMessage => ({
	role: "assistant",
	content: [],
	api: model.api,
	provider: model.provider,
	model: model.id,
	usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
	stopReason: "error",
	errorMessage,
	timestamp: Date.now(),
});
