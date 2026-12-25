import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHarbor, type Harbor } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** What stops a workflow script, and that waiting does not. */

const PREFIX = `limits-${Date.now()}-`;
const COMPUTE_MS = 1500;
let harbor: Harbor;
beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	harbor = createHarbor({ connectionString: DATABASE_URL, name: "limits", pollMs: 50, idleMs: 200 });
	defineTaskAgents(harbor, PREFIX, undefined, { computeMs: COMPUTE_MS, maxRuns: 200, atOnce: 8 });
	await harbor.start();
});
afterAll(async () => {
	await harbor.stop();
	await closeTestPool();
});

const start = async (code: string) => {
	const session = await harbor.sessions.create(`${PREFIX}lead`, { id: newSessionId() });
	return { session, answer: session.ask(`script ${code}`, { timeoutMs: 50_000 }).then((outcome) => JSON.stringify(outcome)) };
};
/** Answer the question asked under `id` `ms` after it was asked. */
const answerAfter = async (id: string, ms: number) => {
	let question: { id: string } | undefined;
	for (const deadline = Date.now() + 20_000; question === undefined && Date.now() < deadline; ) {
		await new Promise((resolve) => setTimeout(resolve, 50));
		[question] = await harbor.tasks.list({ under: id, kind: "question", status: "working" });
	}
	await new Promise((resolve) => setTimeout(resolve, ms));
	await harbor.tasks.complete(question?.id as string, "yes");
};

describe.concurrent("limits of workflow scripts", { timeout: 60_000 }, () => {
	it.each([
		["from the start", "for (;;) {}"],
		["that awaits", "for (;;) await null;"],
		["after an agent answered", 'await tools.run_agent({ agent: "PREFIXworker", task: "hi" }); for (;;) {}'],
	])("stops an endless loop %s, and the session goes on", async (_name, code) => {
		const { session, answer } = await start(code);
		expect(await answer).toContain("without waiting for anything and was stopped");
		expect(await session.ask("hello")).toEqual({ status: "done", text: "echo: hello" });
	});

	it("does not count waiting for an agent", async () => {
		const { session, answer } = await start('text(await tools.run_agent({ agent: "PREFIXworker", task: "question q" }))');
		await answerAfter(session.id, COMPUTE_MS * 3);
		expect(await answer).toContain("got: yes");
	});

	it("does not count waiting for a tool that works on the same server", async () => {
		const { answer } = await start(`text(await tools.slow({ text: "${COMPUTE_MS * 2}" }))`);
		expect(await answer).toContain(`slept ${COMPUTE_MS * 2}`);
	});

	it("keeps to a timeout the script sets itself, which does count waiting", async () => {
		const { answer } = await start('// @options: {"timeout_ms": 1000}\ntext(await tools.run_agent({ agent: "PREFIXworker", task: "question q" }))');
		expect(await answer).toMatch(/timed? ?out|deadline/i);
	});

	it("goes through 20 steps in turn, replaying at each", async () => {
		const { answer } = await start('let n = 0; for (let i = 0; i < 20; i++) { await tools.run_agent({ agent: "PREFIXworker", task: "s" + i }); n++; } text(n + " steps")');
		expect(await answer).toContain("20 steps");
	});
});
