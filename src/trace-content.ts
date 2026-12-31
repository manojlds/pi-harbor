import type { AssistantMessage, AssistantMessageEventStream, Context, Message, Model, Models } from "@earendil-works/pi-ai";
import { createAssistantMessageEventStream } from "@earendil-works/pi-ai/utils/event-stream";
import type { SpanAttributes, TelemetrySpan } from "@earendil-works/pi-telemetry";

/** What of a conversation goes into its traces. */
export interface TraceContent {
	/** The most characters kept of one text, of one tool's arguments or of one tool's result; the rest is cut, and it says how much. Default 20,000. */
	readonly maxChars?: number;
}

type Part = { type: "text" | "reasoning"; content: string } | { type: "tool_call"; id: string; name: string; arguments: unknown } | { type: "tool_call_response"; id: string; response: string; error?: true } | { type: "blob"; modality: "image"; mime_type: string; bytes: number };
type Said = { role: string; parts: Part[]; name?: string; finish_reason?: string; /** The tools a system message makes available, and takes away. */ tools_added?: string[]; tools_removed?: string[] };

const cut = (text: string, max: number): string => (text.length <= max ? text : `${text.slice(0, max)}… [${text.length - max} more characters]`);

/** A message as OpenTelemetry's GenAI conventions write one. Images are named, not kept. */
function said(message: Message, max: number): Said {
	const parts = (content: string | readonly { type: string; text?: string; thinking?: string; data?: string; mimeType?: string; id?: string; name?: string; arguments?: unknown }[]): Part[] =>
		typeof content === "string"
			? [{ type: "text", content: cut(content, max) }]
			: content.flatMap((each): Part[] => {
					if (each.type === "text") return [{ type: "text", content: cut(each.text ?? "", max) }];
					if (each.type === "thinking") return [{ type: "reasoning", content: cut(each.thinking ?? "", max) }];
					if (each.type === "image") return [{ type: "blob", modality: "image", mime_type: each.mimeType ?? "", bytes: Math.floor(((each.data ?? "").length * 3) / 4) }];
					if (each.type === "toolCall") {
						const args = JSON.stringify(each.arguments ?? {});
						return [{ type: "tool_call", id: each.id ?? "", name: each.name ?? "", arguments: args.length <= max ? each.arguments : cut(args, max) }];
					}
					return [];
				});
	if (message.role === "toolResult") {
		const response = message.content.map((each) => (each.type === "text" ? each.text : `[image ${each.mimeType}]`)).join("");
		return { role: "tool", name: message.toolName, parts: [{ type: "tool_call_response", id: message.toolCallId, response: cut(response, max), ...(message.isError ? { error: true as const } : {}) }] };
	}
	if (message.role === "system") {
		// The prompt and its named sections, and the tools by name: their definitions are the app's code.
		const sections = Object.entries(message.sections ?? {}).map(([name, text]): Part => ({ type: "text", content: text === null ? `[section ${name} removed]` : cut(text, max) }));
		return {
			role: "system",
			parts: [...parts(message.content).filter((part) => part.type !== "text" || part.content !== ""), ...sections],
			...(message.toolsAdded?.length ? { tools_added: message.toolsAdded.map((tool) => tool.name) } : {}),
			...(message.toolsRemoved?.length ? { tools_removed: message.toolsRemoved.map((tool) => tool.name) } : {}),
		};
	}
	return { role: message.role, parts: parts(message.content as Parameters<typeof parts>[0]) };
}

/** What a request adds to what earlier requests' spans already hold: the messages after the model's last answer. */
function added(context: Context): { readonly first: boolean; readonly messages: readonly Message[] } {
	const last = context.messages.findLastIndex((message) => message.role === "assistant");
	return { first: last === -1, messages: context.messages.slice(last + 1) };
}

const before = (model: Model<never>, context: Context, max: number): SpanAttributes => {
	const { first, messages } = added(context);
	const told = messages.map((message) => said(message, max));
	// Told once, with the conversation's first request, and again only where it changes: every other request has the same.
	const system = [...(first && context.systemPrompt ? [{ type: "text", content: cut(context.systemPrompt, max) }] : []), ...told.filter((each) => each.role === "system").flatMap((each) => each.parts)];
	return {
		"gen_ai.operation.name": "chat",
		"gen_ai.provider.name": model.provider,
		"gen_ai.request.model": model.id,
		"gen_ai.input.messages": JSON.stringify(told),
		...(system.length > 0 ? { "gen_ai.system_instructions": JSON.stringify(system) } : {}),
	};
};

function after(span: TelemetrySpan, message: AssistantMessage, max: number): void {
	const { usage } = message;
	span.setAttributes({
		"gen_ai.output.messages": JSON.stringify([{ ...said(message, max), finish_reason: message.stopReason }]),
		"gen_ai.response.finish_reasons": [message.stopReason],
		"gen_ai.response.model": message.responseModel ?? message.model,
		"gen_ai.response.id": message.responseId,
		"gen_ai.usage.input_tokens": usage.input + usage.cacheRead + usage.cacheWrite,
		"gen_ai.usage.output_tokens": usage.output,
	});
	if (message.stopReason === "error") span.setStatus({ status: "error", error: { name: "model_error", message: cut(message.errorMessage ?? "", 500) } });
}

/**
 * `models` whose every request is a span, `chat <model>`, that holds what was said: the messages the request adds to
 * the conversation (the user's, the results of tools) and the model's answer with its thinking and tool calls, as
 * OpenTelemetry's GenAI attributes. Read in order, the spans of a trace are the whole conversation. Pi AI's own span of
 * the request is under it. A request made outside a trace is left alone.
 */
export function contentModels(models: Models, content: TraceContent = {}): Models {
	const max = content.maxChars ?? 20_000;
	type Any = (...args: never[]) => unknown;
	type Options = { telemetry?: TelemetrySpan } | undefined;
	const replaced: Record<string, unknown> = {};
	for (const name of ["stream", "streamSimple"] as const) {
		replaced[name] = (model: Model<never>, context: Context, options: Options) => {
			const call = (span?: TelemetrySpan) => (models[name] as Any)(...([model, context, span === undefined ? options : { ...options, telemetry: span }] as never[])) as AssistantMessageEventStream;
			const parent = options?.telemetry;
			if (parent === undefined) return call();
			const out = createAssistantMessageEventStream();
			let begun = false;
			const through = async (span?: TelemetrySpan) => {
				begun = true;
				for await (const event of call(span)) {
					if (span !== undefined && event.type === "done") after(span, event.message, max);
					if (span !== undefined && event.type === "error") after(span, event.error, max);
					out.push(event);
				}
			};
			// Telemetry that fails must not lose the request: it is made all the same.
			void (async () => {
				try {
					await parent.startSpan({ name: `chat ${model.id}`, attributes: before(model, context, max) }, through);
				} catch (error) {
					if (!begun) await through().catch(() => {});
					else out.push({ type: "error", reason: "error", error: failure(model, String((error as Error)?.message ?? error)) });
				}
			})();
			return out;
		};
	}
	for (const name of ["complete", "completeSimple"] as const) {
		replaced[name] = (model: Model<never>, context: Context, options: Options) => {
			const call = (span?: TelemetrySpan) => (models[name] as Any)(...([model, context, span === undefined ? options : { ...options, telemetry: span }] as never[])) as Promise<AssistantMessage>;
			const parent = options?.telemetry;
			if (parent === undefined) return call();
			return parent.startSpan({ name: `chat ${model.id}`, attributes: before(model, context, max) }, async (span) => {
				const message = await call(span);
				after(span, message, max);
				return message;
			});
		};
	}
	return new Proxy(models, {
		get: (target, name) => {
			if (typeof name === "string" && Object.hasOwn(replaced, name)) return replaced[name];
			const value = Reflect.get(target, name, target) as unknown;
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
