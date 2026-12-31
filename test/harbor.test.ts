import { afterAll, describe, expect, it } from "vitest";
import { demoAgent } from "./demo-agent.ts";
import { createHarbor, type Harbor } from "../src/index.ts";
import { DATABASE_URL, newSessionId } from "./helpers.ts";

/** The library as an app uses it: two servers in this process, on one database. */

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const harbors: Harbor[] = [];
const AGENT = "demo-in-process";

async function server(name: string): Promise<Harbor> {
	const harbor = createHarbor({ connectionString: DATABASE_URL, name, pollMs: 100, leaseMs: 3000 });
	// An agent of this test's own, so the servers of the other test files leave its sessions alone.
	harbor.defineAgent(AGENT, demoAgent(harbor, name, { tickMs: 50, agent: AGENT }));
	harbors.push(harbor);
	await harbor.start();
	return harbor;
}

async function until<T>(what: string, check: () => Promise<T | false | undefined>, timeoutMs = 15_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await sleep(50);
	}
}

afterAll(async () => {
	await Promise.all(harbors.map((harbor) => harbor.stop()));
});

describe("harbor", () => {
	it("one session asks another and gets its answer", async () => {
		const a = await server("a");
		const b = await server("b");
		const asker = await a.sessions.create(AGENT, { id: newSessionId() });
		const peerId = newSessionId();

		await asker.send(`ask ${peerId} how are you`, { requestId: "r1" });
		const lines = await until("the asker's answer", async () => {
			const transcript = await b.sessions.get(asker.id).transcript();
			return transcript.some((line) => line.kind === "pi.assistant" && line.text?.includes("tool said")) ? transcript : false;
		});
		const peer = await b.sessions.get(peerId).transcript();
		expect(peer.filter((line) => line.kind === "pi.user")).toHaveLength(1);
		const answer = peer.find((line) => line.kind === "pi.assistant")?.text ?? "";
		expect(answer).toMatch(/^\[[ab]\] echo: how are you$/);
		expect(lines.at(-1)?.text).toMatch(new RegExp(`^\\[[ab]\\] tool said: ${answer.replace(/[[\]]/g, "\\$&")}$`));

		// Asked directly, with the request ID of an ask already answered: that answer, and no second input.
		const direct = await a.sessions.get(peerId).ask("something else", { requestId: `ask:${asker.id}:${await askTaskId(a, asker.id)}` });
		expect(direct).toEqual({ status: "done", text: answer });
		expect((await a.sessions.get(peerId).transcript()).filter((line) => line.kind === "pi.user")).toHaveLength(1);
	}, 30_000);

	it("a schedule's inputs are delivered once each, with two servers looking", async () => {
		const [a, b] = harbors as [Harbor, Harbor];
		const sessionId = newSessionId();
		const fresh = `fresh-${newSessionId()}`;
		await a.schedules.set(`same-${sessionId}`, { agent: AGENT, sessionId, content: "tick", everyMs: 300 });
		await b.schedules.set(fresh, { agent: AGENT, content: "run", everyMs: 300 });
		// Set again, unchanged, from the other server: its due time stays.
		await b.schedules.set(`same-${sessionId}`, { agent: AGENT, sessionId, content: "tick", everyMs: 300 });

		await until("three runs in the one session", async () => {
			const transcript = await a.sessions.get(sessionId).transcript();
			return transcript.filter((line) => line.kind === "pi.assistant").length >= 3;
		});
		await a.schedules.remove(`same-${sessionId}`);
		await a.schedules.remove(fresh);
		// What was delivered before that is still taken in, which takes a busy machine a while.
		await until("the runs under way to end", async () => (await a.sessions.busy(AGENT)).every((id) => id !== sessionId && !id.startsWith(fresh)));

		// Each due time made one call: no run was delivered by both servers.
		const delivered = await a.pool.query<{ request_id: string; n: string }>(
			"SELECT count(*) AS n FROM ph_sessions WHERE session_id LIKE $1",
			[`${fresh}:%`],
		);
		const runs = Number(delivered.rows[0]?.n);
		expect(runs).toBeGreaterThanOrEqual(3);
		const sessions = await a.pool.query<{ session_id: string }>("SELECT session_id FROM ph_sessions WHERE session_id LIKE $1", [`${fresh}:%`]);
		for (const row of sessions.rows) {
			const transcript = await until("a run's answer", async () => {
				const lines = await b.sessions.get(row.session_id).transcript();
				return lines.some((line) => line.kind === "pi.assistant") ? lines : false;
			});
			expect(transcript.filter((line) => line.kind === "pi.user")).toHaveLength(1);
		}
		const one = await a.sessions.get(sessionId).transcript();
		const users = one.filter((line) => line.kind === "pi.user").length;
		await sleep(700);
		// Removed: nothing more arrives.
		expect((await a.sessions.get(sessionId).transcript()).filter((line) => line.kind === "pi.user")).toHaveLength(users);
	}, 30_000);

	it("gives a session's entries whole, from a server that does not hold it", async () => {
		const [a, b] = harbors as [Harbor, Harbor];
		const session = await a.sessions.create(AGENT, { id: newSessionId() });
		await session.ask("say hello");
		const entries = await b.sessions.get(session.id).entries();
		// The same conversation as the transcript, with each message itself where that has its text.
		expect(entries.map((entry) => entry.id)).toEqual((await session.transcript()).map((line) => line.id));
		const said = entries.filter((entry) => entry.kind === "pi.user" || entry.kind === "pi.assistant").map((entry) => (entry.model?.[0] as { role: string }).role);
		expect(said).toEqual(["user", "assistant"]);
		expect(await b.sessions.get(newSessionId()).entries()).toEqual([]);
	}, 30_000);

	it("a schedule can run an action instead of sending an input", async () => {
		const [a, b] = harbors as [Harbor, Harbor];
		const sessionId = newSessionId();
		const id = `action-${sessionId}`;
		await a.schedules.set(id, { agent: AGENT, sessionId, action: "note", content: JSON.stringify({ text: "tick" }), everyMs: 300 });
		const notes = async () =>
			(await b.sessions.get(sessionId).transcript()).filter((line) => line.kind === "app.note" && (line.data as { text?: string }).text === "tick").length;
		await until("two runs of the action", async () => (await notes()) >= 2);
		await a.schedules.remove(id);
		// The model was never asked, and each due time ran the action once.
		const transcript = await a.sessions.get(sessionId).transcript();
		expect(transcript.filter((line) => line.kind === "pi.user")).toHaveLength(0);
		// A run that was under way when the schedule was removed has written its note before its call is marked done: wait for it.
		const calls = await until("the last run to finish", async () => {
			const found = await a.pool.query<{ n: string; runs: string }>(
				"SELECT count(*) AS n, count(DISTINCT request_id) AS runs FROM ph_calls WHERE session_id = $1 AND kind = 'note' AND status = 'done'",
				[sessionId],
			);
			return Number(found.rows[0]?.n) === (await notes()) ? found : false;
		});
		expect(calls.rows[0]?.n).toBe(calls.rows[0]?.runs);
	}, 30_000);

	it("a blob put through one server is read through the other", async () => {
		const [a, b] = harbors as [Harbor, Harbor];
		const text = `snapshot ${newSessionId()}`;
		const ref = await a.blobs.put(text, { contentType: "text/plain" });
		expect(ref.key).toMatch(/^sha256:[0-9a-f]{64}$/);
		expect(ref.size).toBe(Buffer.byteLength(text));
		const got = await b.blobs.get(ref.key);
		expect(Buffer.from(got?.bytes ?? []).toString("utf8")).toBe(text);
		expect(got?.contentType).toBe("text/plain");
		// The same bytes again: the same key, stored once.
		expect((await b.blobs.put(Buffer.from(text))).key).toBe(ref.key);
		expect(await a.blobs.has(ref.key)).toBe(true);
		await a.blobs.delete(ref.key);
		expect(await b.blobs.get(ref.key)).toBeUndefined();
	});
});

/** The task ID of the asker's one `ask` tool call, as its request ID carries it. */
async function askTaskId(harbor: Harbor, askerId: string): Promise<string> {
	const row = await harbor.pool.query<{ request_id: string }>(
		"SELECT request_id FROM ph_calls WHERE kind = 'ph.ask' AND request_id LIKE $1",
		[`ask:${askerId}:%`],
	);
	return (row.rows[0]?.request_id ?? "").split(":").at(-1) ?? "";
}
