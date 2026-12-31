import { context as active, SpanStatusCode, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { createModels } from "@earendil-works/pi-ai/models";
import { createRegistry } from "@earendil-works/pi-durable";
import type { ReadableSpan } from "@opentelemetry/sdk-trace";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHarbor, type Harbor } from "../src/index.ts";
import { otelTelemetry } from "../src/otel.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";
import { recordingProvider } from "./otel-spans.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Traces: a run goes on in the trace of what sent its input, and so do the agents it hands work to, across servers. */

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
async function until<T>(what: string, check: () => Promise<T | undefined | false> | T | undefined | false, timeoutMs = 15_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await sleep(25);
	}
}

const PREFIX = "traced-";
const recording = recordingProvider();
let servers: Harbor[] = [];
/** It runs no agents and traces nothing: what it sends begins a trace on the server that takes it. */
let client: Harbor;

const answered = (id: string, text: string) =>
	until(`"${text}" in ${id}`, async () => (await client.sessions.get(id).transcript()).find((line) => line.kind === "pi.assistant" && (line.text ?? "").includes(text)));
const of = (session: string, name: string) => recording.raw().filter((span) => span.name === name && span.attributes["pi.harbor.session.id"] === session);
const traceOf = (span: ReadableSpan | undefined) => span?.spanContext().traceId;
const inTrace = (traceId: string | undefined, name: string) => recording.raw().filter((span) => span.spanContext().traceId === traceId && span.name === name);

beforeAll(async () => {
	active.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	client = createHarbor({ connectionString: DATABASE_URL, name: "client" });
	await client.start();
	// Two servers, each with an adapter of its own: a trace that goes from one to the other went through Postgres.
	servers = ["a", "b"].map((name) => createHarbor({ connectionString: DATABASE_URL, name, pollMs: 50, idleMs: 200, maxSessions: 1, telemetry: otelTelemetry({ tracer: recording.tracer }) }));
	for (const server of servers) {
		defineTaskAgents(server, PREFIX);
		server.defineAgent(`${PREFIX}refuser`, {
			models: createModels(),
			registry: createRegistry(),
			model: { provider: "none", modelId: "none" },
			onInput: () => {
				throw new Error("not today");
			},
		});
		await server.start();
	}
});
afterAll(async () => {
	await Promise.all([client, ...servers].map((harbor) => harbor.stop()));
	active.disable();
	await closeTestPool();
});

describe("traces", { timeout: 30_000 }, () => {
	it("an agent's run and the run of the agent it hands work to are one trace", async () => {
		const lead = await client.sessions.create(`${PREFIX}lead`, { id: newSessionId() });
		await lead.send("delegate worker one");
		await answered(lead.id, "got: echo: one");

		const [call] = of(lead.id, "pi.harbor.call");
		expect(call?.attributes).toMatchObject({ "pi.harbor.agent": `${PREFIX}lead`, "pi.harbor.call.kind": "ph.input" });
		expect(call?.parentSpanContext).toBeUndefined();
		const traceId = traceOf(call);

		// Pi Durable's spans of the run are under the harbor's.
		const [submit] = inTrace(traceId, "pi.durable.submit");
		expect(submit?.parentSpanContext?.spanId).toBe(call?.spanContext().spanId);
		expect(inTrace(traceId, "pi.durable.phase").some((span) => Object.values(span.attributes).includes("delegate"))).toBe(true);

		// The worker's session is the task's, and its run is under the tool call that started it.
		const [task] = await client.tasks.list({ under: lead.id });
		const worker = task?.runsIn as string;
		const [taken] = await until("the worker's call", () => (of(worker, "pi.harbor.call").length > 0 ? of(worker, "pi.harbor.call") : undefined));
		expect(taken?.attributes).toMatchObject({ "pi.harbor.agent": `${PREFIX}worker`, "pi.harbor.call.kind": "ph.task" });
		expect(traceOf(taken)).toBe(traceId);
		expect(inTrace(traceId, "pi.durable.phase").map((span) => span.spanContext().spanId)).toContain(taken?.parentSpanContext?.spanId);
		expect(inTrace(traceId, "pi.durable.submit").some((span) => span.parentSpanContext?.spanId === taken?.spanContext().spanId)).toBe(true);

		const [settled] = await until("the worker's end", () => (of(worker, "pi.harbor.settled").length > 0 ? of(worker, "pi.harbor.settled") : undefined));
		expect(settled?.attributes["pi.harbor.outcome"]).toBe("done");
		expect(traceOf(settled)).toBe(traceId);
	});

	it("background work, and the report of its end, stay in the trace", async () => {
		const lead = await client.sessions.create(`${PREFIX}lead`, { id: newSessionId() });
		await lead.send("background worker two");
		await until("the report", async () => (await client.sessions.get(lead.id).transcript()).some((line) => (line.text ?? "").includes('Background task')));
		const traceId = traceOf(of(lead.id, "pi.harbor.call")[0]);
		const [task] = await client.tasks.list({ under: lead.id });
		expect(traceOf(of(task?.runsIn as string, "pi.harbor.call")[0])).toBe(traceId);
		// The report is an input to the lead, sent by the worker's end.
		const calls = await until("the report's call", () => (of(lead.id, "pi.harbor.call").length > 1 ? of(lead.id, "pi.harbor.call") : undefined));
		expect(calls.map(traceOf)).toEqual([traceId, traceId]);
	});

	it("what is sent inside a span goes on in that span's trace", async () => {
		const [server] = servers as [Harbor];
		const session = await server.sessions.create(`${PREFIX}worker`, { id: newSessionId() });
		const outer = await recording.tracer.startActiveSpan("http request", async (span) => {
			await session.send("hello");
			span.end();
			return span.spanContext();
		});
		await answered(session.id, "echo: hello");
		const [call] = of(session.id, "pi.harbor.call");
		expect(traceOf(call)).toBe(outer.traceId);
		expect(call?.parentSpanContext?.spanId).toBe(outer.spanId);
		expect(trace.getSpan(active.active())).toBeUndefined();
	});

	it("an input the agent refuses fails its span", async () => {
		const [server] = servers as [Harbor];
		const session = await server.sessions.create(`${PREFIX}refuser`, { id: newSessionId() });
		await session.send("hello");
		const [call] = await until("its call", () => {
			const calls = of(session.id, "pi.harbor.call").filter((span) => span.ended);
			return calls.length > 0 ? calls : undefined;
		});
		expect(call?.status).toMatchObject({ code: SpanStatusCode.ERROR, message: "not today" });
		expect(call?.attributes["error.type"]).toBe("CallFailed");
	});
});

describe("traces with what was said", { timeout: 30_000 }, () => {
	const SAID = "said-";
	let server: Harbor;
	beforeAll(async () => {
		server = createHarbor({ connectionString: DATABASE_URL, name: "said", pollMs: 50, idleMs: 200, telemetry: otelTelemetry({ tracer: recording.tracer }), traceContent: { maxChars: 40 } });
		defineTaskAgents(server, SAID);
		await server.start();
	});
	afterAll(() => server.stop());

	it("each model request is a span with the messages it adds and the answer, and the trace is the conversation", async () => {
		const lead = await server.sessions.create(`${SAID}lead`, { id: newSessionId() });
		await lead.send("delegate worker one");
		await answered(lead.id, "got: echo: one");
		const traceId = traceOf(of(lead.id, "pi.harbor.call")[0]);
		type Said = { role: string; name?: string; tools_added?: string[]; parts: { type: string; content?: string; name?: string; arguments?: unknown; response?: string }[] };
		const chats = await until("the requests", () => {
			const found = inTrace(traceId, "chat m").filter((span) => span.ended);
			return found.length >= 3 ? found : undefined;
		});
		const input = (span: ReadableSpan) => JSON.parse(span.attributes["gen_ai.input.messages"] as string) as Said[];
		const output = (span: ReadableSpan) => JSON.parse(span.attributes["gen_ai.output.messages"] as string) as Said[];
		const texts = (messages: Said[]) => messages.flatMap((message) => message.parts.map((part) => part.content ?? part.response ?? part.name));

		// The lead is asked, calls its tool, and answers with the tool's result; the worker in between is asked and answers.
		const asked = chats.find((span) => texts(input(span)).includes("delegate worker one"));
		expect(asked?.attributes).toMatchObject({ "gen_ai.operation.name": "chat", "gen_ai.provider.name": "faux", "gen_ai.request.model": "m", "gen_ai.response.finish_reasons": ["toolUse"] });
		expect(output(asked as ReadableSpan)[0]?.parts).toEqual([expect.objectContaining({ type: "tool_call", name: "delegate", arguments: { agent: `${SAID}worker`, task: "one" } })]);
		// The first request also says what the agent was told and which tools it has.
		expect(input(asked as ReadableSpan)[0]).toMatchObject({ role: "system", tools_added: expect.arrayContaining(["delegate"]) });
		expect(input(asked as ReadableSpan).at(-1)).toEqual({ role: "user", parts: [{ type: "text", content: "delegate worker one" }] });
		const worker = chats.find((span) => texts(output(span)).includes("echo: one"));
		expect(texts(input(worker as ReadableSpan))).toContain("one");
		const answer = chats.find((span) => texts(output(span)).includes("got: echo: one"));
		// Only what the request adds: the tool's result, not the question again.
		expect(input(answer as ReadableSpan)).toEqual([{ role: "tool", name: "delegate", parts: [expect.objectContaining({ type: "tool_call_response", response: "echo: one" })] }]);
		expect(answer?.attributes["gen_ai.system_instructions"]).toBeUndefined();

		// Pi AI's own span of each request is under it, and each is under a step of Pi Durable's.
		const phases = inTrace(traceId, "pi.durable.phase").map((span) => span.spanContext().spanId);
		for (const chat of chats) expect(phases).toContain(chat.parentSpanContext?.spanId);
		const requests = inTrace(traceId, "pi.ai.request");
		if (requests.length > 0) expect(chats.map((span) => span.spanContext().spanId)).toContain(requests[0]?.parentSpanContext?.spanId);
	});

	it("cuts what is long, and says by how much", async () => {
		const session = await server.sessions.create(`${SAID}worker`, { id: newSessionId() });
		const long = "x".repeat(100);
		await session.send(long);
		await answered(session.id, "echo:");
		const [chat] = await until("the request", () => {
			const found = recording.raw().filter((span) => span.name === "chat m" && span.ended && String(span.attributes["gen_ai.input.messages"]).includes("xxxx"));
			return found.length > 0 ? found : undefined;
		});
		const messages = JSON.parse(chat?.attributes["gen_ai.input.messages"] as string) as { role: string; parts: { content: string }[] }[];
		expect(messages.find((message) => message.role === "user")?.parts[0]?.content).toBe(`${"x".repeat(40)}… [60 more characters]`);
	});

	it("says nothing of it unless asked to", () => {
		// The servers of the tests above trace without content.
		const others = recording.raw().filter((span) => typeof span.attributes["pi.harbor.agent"] === "string" && String(span.attributes["pi.harbor.agent"]).startsWith(PREFIX));
		expect(others.length).toBeGreaterThan(0);
		const theirs = new Set(others.map((span) => span.spanContext().traceId));
		expect(recording.raw().filter((span) => theirs.has(span.spanContext().traceId) && span.name.startsWith("chat "))).toEqual([]);
	});
});
