import type { EntryRecord } from "@earendil-works/pi-durable";

/** One transcript entry as clients get it: a model message's text, or an entry's own data. */
export type TranscriptLine = { id: number; kind: string; data?: unknown; text?: string };

type Part = { type: string; text?: string };
export const textOf = (content: unknown): string =>
	typeof content === "string"
		? content
		: Array.isArray(content)
			? (content as Part[]).map((part) => part.text ?? "").join("")
			: "";

/** A model message as text: what it said, or why its request failed. */
const said = (message: { content?: unknown; stopReason?: string; errorMessage?: string }): string => {
	const text = textOf(message.content);
	return message.stopReason === "error" && message.errorMessage ? `${text}${text ? "\n" : ""}[failed: ${message.errorMessage}]` : text;
};

export const lineOf = (entry: EntryRecord): TranscriptLine =>
	entry.model === undefined
		? { id: entry.id, kind: entry.kind, data: entry.data }
		: { id: entry.id, kind: entry.kind, text: entry.model.map((message) => said(message as never)).join(" | ") };
