import { type ChildProcess, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { afterAll, describe, expect, it } from "vitest";
import { sayText } from "../example/agent.ts";
import type { FeedEvent } from "../src/feed.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";

/** Two real server processes on one database, as `example/server.ts` runs them. */

const SERVER = fileURLToPath(new URL("../example/server.ts", import.meta.url));
const LEASE_MS = 1500;
const TICK_MS = 150;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

type Server = { name: string; port: number; child: ChildProcess; log: string[] };
const servers: Server[] = [];

async function start(name: string, port: number, extra: Record<string, string> = {}): Promise<Server> {
	const child = spawn(process.execPath, [SERVER], {
		env: {
			...process.env,
			NAME: name,
			PORT: String(port),
			DATABASE_URL,
			LEASE_MS: String(LEASE_MS),
			POLL_MS: "100",
			TICK_MS: String(TICK_MS),
			...extra,
		},
		stdio: ["ignore", "pipe", "pipe"],
	});
	const server: Server = { name, port, child, log: [] };
	servers.push(server);
	child.stdout?.on("data", (chunk) => server.log.push(String(chunk)));
	child.stderr?.on("data", (chunk) => server.log.push(String(chunk)));
	await until(`${name} listening`, async () => server.log.join("").includes('"listening"'));
	return server;
}

async function until<T>(what: string, check: () => Promise<T | false | undefined>, timeoutMs = 20_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) {
			throw new Error(`Timed out waiting for ${what}\n${servers.map((s) => `--- ${s.name}\n${s.log.join("")}`).join("\n")}`);
		}
		await sleep(50);
	}
}

type Line = { kind: string; data?: { tick?: number; by?: string; text?: string }; text?: string };
type View = { servedBy: string; session: { owner?: string; agent: string; active: boolean } | null; transcript: Line[] };

const post = async (server: Server, sessionId: string, content: string, requestId: string) => {
	const response = await fetch(`http://127.0.0.1:${server.port}/sessions/${sessionId}/messages`, {
		method: "POST",
		body: JSON.stringify({ content, requestId }),
	});
	expect(response.status).toBe(202);
};
const view = async (server: Server, sessionId: string) =>
	(await (await fetch(`http://127.0.0.1:${server.port}/sessions/${sessionId}`)).json()) as View;
const ticks = (view: View) => view.transcript.filter((line) => line.kind === "app.tick").map((line) => line.data ?? {});
const answers = (view: View) => view.transcript.filter((line) => line.kind === "pi.assistant").map((line) => line.text ?? "");

/** Read a session's event stream from `server` into `events` until `stop()`. */
function follow(server: Server, sessionId: string) {
	const events: FeedEvent[] = [];
	const abort = new AbortController();
	const reading = (async () => {
		const response = await fetch(`http://127.0.0.1:${server.port}/sessions/${sessionId}/stream`, { signal: abort.signal });
		let buffer = "";
		for await (const chunk of response.body as unknown as AsyncIterable<Uint8Array>) {
			buffer += Buffer.from(chunk).toString("utf8");
			for (let end = buffer.indexOf("\n\n"); end >= 0; end = buffer.indexOf("\n\n")) {
				const data = buffer.slice(0, end).split("\n").find((line) => line.startsWith("data: "));
				buffer = buffer.slice(end + 2);
				if (data !== undefined) events.push(JSON.parse(data.slice(6)) as FeedEvent);
			}
		}
	})().catch(() => {});
	return {
		events,
		stop: async () => {
			abort.abort();
			await reading;
		},
	};
}

type Live = { generation?: { message?: { content?: { text?: string }[] } } };
/** The text of the answer being generated, of the events that carry one. */
const partials = (events: FeedEvent[]) =>
	events.flatMap((event) => {
		const text = event.type === "commit" ? (event.live as Live | undefined)?.generation?.message?.content?.[0]?.text : undefined;
		return text === undefined ? [] : [text];
	});
const entriesOf = (events: FeedEvent[]) => events.flatMap((event) => (event.type === "commit" ? event.entries : event.transcript));

afterAll(async () => {
	for (const server of servers) server.child.kill("SIGKILL");
	await closeTestPool();
});

describe("two servers, one Postgres", () => {
	it("a run continues on the other server when its server is killed, and nothing repeats", async () => {
		const a = await start("a", 4611);
		const b = await start("b", 4612);
		const byName = { a, b };
		const sessionId = newSessionId();
		const TICKS = 20;

		await post(a, sessionId, `wait ${TICKS}`, "r1");
		// Either server may have claimed it. Find the one that did, once a few ticks are in.
		const before = await until("the first ticks", async () => {
			const seen = await view(b, sessionId);
			return ticks(seen).length >= 4 && seen.session?.owner ? seen : false;
		});
		const ownerName = (before.session?.owner ?? "").split(":")[0] as "a" | "b";
		const owner = byName[ownerName];
		const survivor = ownerName === "a" ? b : a;

		owner.child.kill("SIGKILL");
		const killedAt = Date.now();

		const done = await until("the survivor's answer", async () => {
			const seen = await view(survivor, sessionId);
			return answers(seen).some((text) => text.includes("tool said")) ? seen : false;
		});

		const ran = ticks(done);
		expect(ran.map((tick) => tick.tick)).toEqual(Array.from({ length: TICKS }, (_, index) => index + 1));
		expect(new Set(ran.map((tick) => tick.by))).toEqual(new Set(["a", "b"]));
		expect(ran.at(-1)?.by).toBe(survivor.name);
		expect(answers(done).at(-1)).toContain(`[${survivor.name}] tool said`);
		expect(done.session?.owner?.startsWith(`${survivor.name}:`)).toBe(true);
		// Taken over about one lease after the kill, not on someone's next request.
		const firstByB = ran.findIndex((tick) => tick.by === survivor.name);
		expect(firstByB).toBeGreaterThan(0);
		console.log(`killed ${owner.name} after tick ${firstByB}; ${survivor.name} finished ${Date.now() - killedAt} ms later`);

		// The dead server is gone for good; a new one takes its place for the next test.
		servers.splice(servers.indexOf(owner), 1);
	}, 40_000);

	it("an input sent to a server that does not hold the session reaches the one that does", async () => {
		const first = servers[0] as Server;
		const second = await start("c", 4613);
		const sessionId = newSessionId();

		await post(first, sessionId, "hello", "r1");
		const opened = await until("the first answer", async () => {
			const seen = await view(first, sessionId);
			return answers(seen).length === 1 && seen.session?.owner ? seen : false;
		});
		const holder = (opened.session?.owner ?? "").split(":")[0];
		const other = holder === first.name ? second : first;

		// Twice with one request ID: admitted once.
		await post(other, sessionId, "again", "r2");
		await post(other, sessionId, "again", "r2");
		const done = await until("the second answer", async () => {
			const seen = await view(other, sessionId);
			return answers(seen).length === 2 ? seen : false;
		});
		expect(answers(done)).toEqual([`[${holder}] echo: hello`, `[${holder}] echo: again`]);
		expect(done.transcript.filter((line) => line.kind === "pi.user")).toHaveLength(2);
		expect(done.session?.owner?.startsWith(`${holder}:`)).toBe(true);

		const pool = await testPool();
		const left = await pool.query("SELECT 1 FROM ph_calls WHERE session_id = $1", [sessionId]);
		expect(left.rowCount).toBe(0);

		// An action runs next to the Harness, on the holder, whoever is asked.
		const act = async (server: Server, action: string, input: unknown, requestId: string) => {
			const response = await fetch(`http://127.0.0.1:${server.port}/sessions/${sessionId}/actions/${action}`, {
				method: "POST",
				body: JSON.stringify({ input, requestId }),
			});
			return { status: response.status, body: (await response.json()) as { servedBy?: string; result?: unknown; error?: string } };
		};
		const noted = await act(other, "note", { text: "one" }, "n1");
		expect(noted.status).toBe(200);
		expect(noted.body.servedBy?.startsWith(`${other.name}:`)).toBe(true);
		expect(noted.body.result).toEqual({ notes: 1, by: holder });
		// The same request again, from either server: the first result, and still one note.
		expect((await act(first, "note", { text: "one" }, "n1")).body.result).toEqual({ notes: 1, by: holder });
		expect((await act(second, "note", { text: "two" }, "n2")).body.result).toEqual({ notes: 2, by: holder });
		const failed = await act(other, "fail", null, "f1");
		expect(failed.status).toBe(422);
		expect(failed.body.error).toContain("as asked");
		expect((await act(other, "nothing", null, "x1")).body.error).toContain("Unknown action");
		const notes = (await view(other, sessionId)).transcript.filter((line) => line.kind === "app.note");
		expect(notes.map((line) => (line.data as { text?: string }).text)).toEqual(["one", "two"]);
	}, 40_000);

	it("a client on one server watches an answer being generated on another, through that server's death", async () => {
		// The earlier tests' servers answer at once; these two stream.
		for (const server of servers.splice(0)) server.child.kill("SIGKILL");
		const streaming = { TOKENS_PER_SECOND: "40", PROGRESS_MS: "100" };
		const d = await start("d", 4614, streaming);
		const e = await start("e", 4615, streaming);
		const sessionId = newSessionId();
		const WORDS = 150;

		// Followed on both, before the session exists.
		const onD = follow(d, sessionId);
		const onE = follow(e, sessionId);
		await until("both streams open", async () => onD.events.length === 1 && onE.events.length === 1);
		expect(onD.events[0]).toEqual({ type: "snapshot", seq: 0, transcript: [], live: {} });

		await post(d, sessionId, `say ${WORDS}`, "r1");
		await until("the answer under way on both", async () => partials(onD.events).length >= 3 && partials(onE.events).length >= 3);
		const owner = (await view(d, sessionId)).session?.owner?.startsWith("d:") ? d : e;
		const survivor = owner === d ? e : d;
		const watching = owner === d ? onE : onD;
		const seenBeforeKill = partials(watching.events).length;

		owner.child.kill("SIGKILL");
		servers.splice(servers.indexOf(owner), 1);

		// The same stream goes on: the survivor takes the session over, asks the model again, and the answer completes.
		const full = sayText(WORDS);
		await until("the whole answer on the survivor's stream", async () =>
			entriesOf(watching.events).some((entry) => entry.kind === "pi.assistant" && entry.text === full),
		);
		const events = watching.events;
		expect(events.map((event) => event.seq)).toEqual([...events.map((event) => event.seq)].sort((x, y) => x - y));
		expect(new Set(events.map((event) => event.seq)).size).toBe(events.length);
		const texts = partials(events);
		expect(texts.length).toBeGreaterThan(seenBeforeKill);
		for (const text of texts) expect(full.startsWith(text)).toBe(true);
		// The second attempt starts over, so somewhere the text gets shorter once.
		const restarts = texts.filter((text, index) => index > 0 && text.length < (texts[index - 1] as string).length);
		expect(restarts).toHaveLength(1);
		// Durable keeps what the dead server's attempt had produced as an entry of its own, then the second attempt's answer.
		const entries = entriesOf(events).filter((entry) => entry.kind === "pi.user" || entry.kind === "pi.assistant");
		expect(entries.map((entry) => entry.kind)).toEqual(["pi.user", "pi.assistant", "pi.assistant"]);
		const restartAt = texts.findIndex((text, index) => index > 0 && text.length < (texts[index - 1] as string).length);
		expect(entries[1]?.text).toBe(texts[restartAt - 1]);
		expect(entries[2]?.text).toBe(full);

		// A client that connects now, to the survivor, starts from the whole session.
		const late = follow(survivor, sessionId);
		await until("the late snapshot", async () => late.events.length >= 1);
		const snapshot = late.events[0] as Extract<FeedEvent, { type: "snapshot" }>;
		expect(snapshot.transcript.map((line) => line.kind)).toContain("pi.assistant");
		expect(snapshot.transcript.at(-1)?.text).toBe(full);
		console.log(`${texts.length} partial texts on ${survivor.name}'s stream, ${seenBeforeKill} of them before ${owner.name} was killed`);
		await Promise.all([onD.stop(), onE.stop(), late.stop()]);
	}, 60_000);
});
