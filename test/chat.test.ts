import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { demoAgent } from "../example/agent.ts";
import { type ChatEndpoint, type ChatOptions, createChatEndpoint } from "../src/chat.ts";
import { type ChatClient, ChatError, type ChatState, createChatClient } from "../src/chat-client.ts";
import { applyPatch, patchOf } from "../src/chat-state.ts";
import { createHarbor, type Harbor } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Chats over real HTTP, on web servers that run no agents. A user is whoever the bearer token says. */

const PREFIX = `chat-${Date.now()}-`;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
async function until<T>(what: string, check: () => T | undefined | false | Promise<T | undefined | false>, timeoutMs = 15_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await check();
		if (value !== false && value !== undefined) return value;
		if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
		await sleep(20);
	}
}

let agents: Harbor;
let web: Harbor[] = [];
const opened: { endpoint: ChatEndpoint; server: Server }[] = [];
const errors: unknown[] = [];
const signedOut = new Set<string>();

const serve = async (on = 0, options: Partial<ChatOptions> = {}) => {
	const endpoint = createChatEndpoint(web[on] as Harbor, {
		user: (request) => {
			const id = /^Bearer (.+)$/.exec(request.headers.get("authorization") ?? "")?.[1];
			return id === undefined || signedOut.has(id) ? undefined : { id };
		},
		agents: { lead: `${PREFIX}lead`, talker: `${PREFIX}talker`, nobody: `${PREFIX}nobody` },
		refreshMs: 100,
		onerror: (error) => errors.push(error),
		...options,
	});
	const server = createServer((request, response) => void endpoint.node(request, response));
	await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
	opened.push({ endpoint, server });
	const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/chats`;
	return { url, endpoint, server, as: (user: string) => createChatClient({ url, headers: { authorization: `Bearer ${user}` } }) };
};
/** A chat as its user's page has it. */
const follow = (client: ChatClient, id: string) => {
	const page = { states: [] as ChatState[], ended: undefined as ChatError | undefined, stop: () => {}, get now() { return this.states.at(-1); } };
	page.stop = client.follow(id, (state) => page.states.push(state), (error) => { page.ended = error; });
	return page;
};
const said = (state: ChatState | undefined, role = "assistant") => (state?.messages ?? []).filter((message) => message.role === role).map((message) => message.text);
const answered = (page: ReturnType<typeof follow>, text: string) => until(`"${text}"`, () => page.now !== undefined && !page.now.busy && said(page.now).some((each) => each.includes(text)) && page.now);
const statusOf = (work: Promise<unknown>) => work.then(() => 200, (error: unknown) => (error instanceof ChatError ? error.status : Promise.reject(error)));

beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	agents = createHarbor({ connectionString: DATABASE_URL, name: "chat-agents", pollMs: 50, idleMs: 300 });
	defineTaskAgents(agents, PREFIX);
	agents.defineAgent(`${PREFIX}talker`, demoAgent(agents, "t", { tickMs: 50, tokensPerSecond: 60, progressMs: 50 }));
	web = ["w1", "w2"].map((name) => createHarbor({ connectionString: DATABASE_URL, name }));
	await Promise.all([agents, ...web].map((harbor) => harbor.start()));
});
afterAll(async () => {
	for (const { endpoint, server } of opened) {
		endpoint.close();
		server.closeAllConnections();
		server.close();
	}
	await Promise.all([agents, ...web].map((harbor) => harbor.stop()));
	await closeTestPool();
	expect(errors).toEqual([]);
});

describe("a chat", { timeout: 30_000 }, () => {
	it("is begun with a message, answered, and followed on another server than it was sent to", async () => {
		const [one, two] = await Promise.all([serve(0), serve(1)]);
		const chat = await one.as("ann").create({ content: "  hello\nthere " });
		expect(chat).toMatchObject({ title: "hello there", agent: "lead" });
		const page = follow(two.as("ann"), chat.id);
		const state = await answered(page, "echo:");
		expect(state.messages).toMatchObject([{ role: "user", text: "  hello\nthere ", requestId: chat.requestId }, { role: "assistant" }]);
		await one.as("ann").send(chat.id, "more");
		expect(said(await answered(page, "echo: more"))).toHaveLength(2);
		expect(await one.as("ann").get(chat.id)).toEqual(page.now);
		page.stop();
	});

	it("shows the answer as it is written, sending only what is new", async () => {
		const { as, url } = await serve();
		const chat = await as("ann").create({ agent: "talker" });
		let bytes = 0;
		const raw = await fetch(`${url}/${chat.id}/events`, { headers: { authorization: "Bearer ann" } });
		void (async () => { for await (const chunk of raw.body as AsyncIterable<Uint8Array>) bytes += chunk.length; })().catch(() => {});
		const page = follow(as("ann"), chat.id);
		await until("the page", () => page.now);
		await as("ann").send(chat.id, "say 60");
		const state = await answered(page, "word60");
		const written = [...new Set(page.states.map((each) => each.writing).filter((text) => text !== ""))];
		expect(written.length).toBeGreaterThan(5);
		for (const text of written) expect(said(state)[0]?.startsWith(text)).toBe(true);
		expect(state.writing).toBe("");
		expect(bytes).toBeLessThan(6000 + written.length * 150);
		page.stop();
	});

	it("is stopped, and goes on after", async () => {
		const { as } = await serve();
		const chat = await as("ann").create({ content: "hang" });
		const page = follow(as("ann"), chat.id);
		await until("the tool", () => page.now?.running.includes("hang"));
		await as("ann").send(chat.id, "waits its turn");
		await until("it queued", () => page.now?.queued.some((message) => message.text === "waits its turn"));
		await as("ann").stop(chat.id);
		await until("it stopped", () => page.now?.busy === false && page.now.failure === "aborted" && page.now.queued.length === 0);
		await as("ann").send(chat.id, "again");
		expect((await answered(page, "echo: again")).failure).toBeUndefined();
		page.stop();
	});

	it("shows what was sent while no server runs its agent", async () => {
		const { as } = await serve();
		const chat = await as("ann").create({ agent: "nobody", content: "anyone?" });
		expect(await as("ann").get(chat.id)).toMatchObject({ busy: true, messages: [], queued: [{ requestId: chat.requestId, text: "anyone?" }] });
	});

	it("goes on while its background work runs, whose answer is not shown as typed by the user", async () => {
		const { as } = await serve();
		const chat = await as("ann").create({ content: "background worker slow 1200" });
		const page = follow(as("ann"), chat.id);
		await until("the work", () => page.now?.tasks.some((task) => task.kind === "agent" && task.status === "working"));
		await as("ann").send(chat.id, "meanwhile");
		expect((await answered(page, "echo: meanwhile")).tasks[0]?.status).toBe("working");
		const state = await until("its answer", () => said(page.now, "task").length > 0 && page.now?.busy === false && page.now);
		expect(said(state, "task")[0]).toContain("slept 1200");
		expect(state.messages.find((message) => message.role === "task")?.taskId).toBe(state.tasks[0]?.id);
		expect(said(state, "user")).toEqual(["background worker slow 1200", "meanwhile"]);
		page.stop();
	});

	it("is deleted with its work, and its pages are told", async () => {
		const { as } = await serve();
		const chat = await as("ann").create({ content: "background worker hang" });
		const page = follow(as("ann"), chat.id);
		await until("the work", () => page.now?.tasks[0]?.status === "working");
		await as("ann").remove(chat.id);
		await as("ann").remove(chat.id);
		expect((await until("the end", () => page.ended)).status).toBe(404);
		expect(await statusOf(as("ann").get(chat.id))).toBe(404);
		const task = page.now?.tasks[0]?.id as string;
		expect(await agents.tasks.get(task)).toBeUndefined();
		expect(await agents.sessions.get(task).info()).toBeUndefined();
	});
});

describe("what a chat's work asks", { timeout: 30_000 }, () => {
	it("its user answers: questions, and tool calls to allow or refuse, also of agents under it", async () => {
		const { as } = await serve();
		const chat = await as("ann").create({ content: "question which one; danger first; danger second; delegate worker danger third" });
		const page = follow(as("ann"), chat.id);
		const asks = await until("four asks", () => {
			const waiting = page.now?.tasks.filter((task) => task.ask !== undefined) ?? [];
			return waiting.length === 4 && waiting;
		});
		const by = (text: string) => asks.find((task) => JSON.stringify(task.ask).includes(text))?.id as string;
		expect(asks.find((task) => task.kind === "question")?.ask).toEqual({ question: "which one" });
		expect(asks.find((task) => task.id === by("first"))?.ask).toEqual({ tool: "danger", arguments: { text: "first" }, reason: "it is dangerous" });
		// Nobody else, not by way of a chat of their own either, and nobody by cancelling.
		const other = await as("bob").create();
		expect(await statusOf(as("bob").decide(chat.id, by("first"), true))).toBe(404);
		expect(await statusOf(as("bob").decide(other.id, by("first"), true))).toBe(404);
		expect(await statusOf(as("ann").cancel(chat.id, by("first")))).toBe(403);
		await Promise.all([as("ann").answer(chat.id, by("which"), "the blue one"), as("ann").decide(chat.id, by("first"), true), as("ann").decide(chat.id, by("second"), false, "too risky"), as("ann").decide(chat.id, by("third"), true)]);
		expect(await statusOf(as("ann").decide(chat.id, by("first"), false))).toBe(409);
		const [text] = said(await answered(page, "got:")).filter((each) => each.includes("got:"));
		for (const part of ["the blue one", "did first", "too risky", "did third"]) expect(text).toContain(part);
		expect(text).not.toContain("did second");
		page.stop();
	});

	it("is not shown or taken when mayAnswer says no", async () => {
		const { as } = await serve(0, { mayAnswer: (task) => task.kind === "question" });
		const chat = await as("ann").create({ content: "danger zone" });
		const task = await until("the approval", async () => (await as("ann").get(chat.id)).tasks[0]);
		expect(task).toMatchObject({ kind: "approval", status: "working" });
		expect(task.ask).toBeUndefined();
		expect(await statusOf(as("ann").decide(chat.id, task.id, true))).toBe(403);
	});

	it("lets a user cancel a background agent", async () => {
		const { as } = await serve();
		const chat = await as("ann").create({ content: "background worker hang" });
		const task = await until("the work", async () => (await as("ann").get(chat.id)).tasks.find((each) => each.status === "working"));
		await as("ann").cancel(chat.id, task.id);
		await until("it cancelled", async () => (await as("ann").get(chat.id)).tasks[0]?.status === "cancelled");
	});
});

describe("who may do what", { timeout: 30_000 }, () => {
	it("asks for a sign-in, and sends the app's own refusal", async () => {
		const { url } = await serve();
		for (const [method, path] of [["GET", ""], ["POST", ""], ["GET", `/${crypto.randomUUID()}/events`]] as const) expect((await fetch(url + path, { method })).status).toBe(401);
		const own = await serve(0, { user: () => new Response("blocked", { status: 403 }) });
		const refused = await fetch(own.url);
		expect([refused.status, await refused.text()]).toEqual([403, "blocked"]);
		const empty = await serve(0, { user: () => ({ id: "" }) });
		expect((await fetch(empty.url)).status).toBe(401);
	});

	it("keeps a user's chats from everyone else", async () => {
		const { as } = await serve();
		const chat = await as("ann2").create({ content: "secret" });
		const bob = as("bob2");
		const tried = [bob.get(chat.id), bob.send(chat.id, "x"), bob.stop(chat.id), bob.rename(chat.id, "x"), bob.olderMessages(chat.id, 1e6), bob.cancel(chat.id, "x")];
		expect(await Promise.all(tried.map(statusOf))).toEqual(tried.map(() => 404));
		await bob.remove(chat.id); // no such chat: nothing to remove
		const page = follow(bob, chat.id);
		expect((await until("the refusal", () => page.ended)).status).toBe(404);
		expect(page.states).toEqual([]);
		expect((await bob.list()).chats).toEqual([]);
		const own = await as("ann2").get(chat.id);
		expect(own.messages.length + own.queued.length).toBeGreaterThan(0);
	});

	it("gives no one another's chat, or a session that is not a chat, by its id", async () => {
		const { url, as } = await serve();
		const chat = await as("ann").create();
		const make = (user: string, id: string) => fetch(url, { method: "POST", headers: { authorization: `Bearer ${user}`, "content-type": "application/json" }, body: JSON.stringify({ id }) });
		expect((await make("bob", chat.id)).status).toBe(409);
		expect((await make("ann", chat.id)).status).toBe(201);
		const plain = crypto.randomUUID();
		await agents.sessions.create(`${PREFIX}lead`, { id: plain });
		expect(await statusOf(as("bob").get(plain))).toBe(404);
		expect((await make("bob", plain)).status).toBe(201); // a chat of its own, not that session
		await as("bob").remove(plain);
		expect(await agents.sessions.get(plain).info()).toBeDefined();
	});

	it("ends a stream in time, and does not go on for someone who signed out meanwhile", async () => {
		const { as } = await serve(0, { maxStreamMs: 300 });
		const chat = await as("cat").create({ content: "one" });
		const page = follow(as("cat"), chat.id);
		await answered(page, "echo: one");
		await sleep(700);
		await as("cat").send(chat.id, "two");
		await answered(page, "echo: two");
		signedOut.add("cat");
		expect((await until("the end", () => page.ended)).status).toBe(401);
	});

	it("refuses what another site's page could send, and what is no request", async () => {
		const { url, as } = await serve(0, { maxMessageChars: 100 });
		const chat = await as("ann").create();
		const post = (path: string, body: string, type = "application/json", method = "POST") => fetch(url + path, { method, body, headers: { authorization: "Bearer ann", ...(type === "" ? {} : { "content-type": type }) } }).then((response) => response.status);
		for (const type of ["text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x"]) for (const path of ["", `/${chat.id}/messages`, `/${chat.id}/stop`]) expect(await post(path, '{"content":"x"}', type)).toBe(415);
		expect(await post(`/${chat.id}`, "", "text/plain", "DELETE")).toBe(415);
		expect(await post(`/${chat.id}/messages`, "{")).toBe(400);
		expect(await post(`/${chat.id}/messages`, "[]")).toBe(400);
		expect(await post(`/${chat.id}/messages`, '{"content":"  "}')).toBe(400);
		expect(await post(`/${chat.id}/messages`, '{"content":"a\\u0000b"}')).toBe(400);
		expect(await post(`/${chat.id}/messages`, '{"content":"x","requestId":"task:1"}')).toBe(400);
		expect(await post(`/${chat.id}/messages`, JSON.stringify({ content: "x".repeat(101) }))).toBe(413);
		expect(await post(`/${chat.id}/messages`, JSON.stringify({ content: "x".repeat(100_000) }))).toBe(413);
		expect(await post("", '{"agent":"constructor"}')).toBe(400);
		expect(await post("", '{"id":"../x"}')).toBe(400);
		expect(await post(`/${chat.id}/tasks/%zz`, "{}")).toBe(404);
		expect((await as("ann").get(chat.id)).messages).toEqual([]);
	});
});

describe("connections and pages", { timeout: 30_000 }, () => {
	it("takes a message sent again after a lost answer once", async () => {
		const { url, as } = await serve();
		let lose = 2;
		const flaky = createChatClient({ url, headers: async () => ({ authorization: "Bearer ann" }), fetch: async (to, init) => {
			const response = await fetch(to, init);
			if (init?.method === "POST" && lose-- > 0) throw new TypeError("connection lost");
			return response;
		} });
		const chat = await flaky.create({ content: "just once" });
		lose = 2;
		await flaky.send(chat.id, "this too");
		const page = follow(as("ann"), chat.id);
		await answered(page, "echo: this too");
		expect(said(page.now, "user")).toEqual(["just once", "this too"]);
		page.stop();
	});

	it("connects again when its server goes, and misses nothing", async () => {
		const first = await serve(0);
		const second = await serve(1);
		let to = first.url;
		const client = createChatClient({ url: "http://any/chats", headers: { authorization: "Bearer ann" }, fetch: (url, init) => fetch(url.replace("http://any/chats", to), init) });
		const chat = await client.create({ content: "before", agent: "talker" });
		const page = follow(client, chat.id);
		await answered(page, "before");
		await client.send(chat.id, "say 80");
		await until("it being written", () => page.now?.writing.includes("word5"));
		to = second.url;
		first.endpoint.close();
		first.server.closeAllConnections();
		const state = await answered(page, "word80");
		expect(said(state, "user")).toEqual(["before", "say 80"]);
		expect(new Set(state.messages.map((message) => message.id)).size).toBe(state.messages.length);
		page.stop();
	});

	it("lets go of a session nobody follows any more", async () => {
		const { as, endpoint } = await serve();
		const chat = await as("ann").create({ content: "hi" });
		const page = follow(as("ann"), chat.id);
		await answered(page, "echo: hi");
		page.stop();
		await sleep(300);
		const before = page.states.length;
		await as("ann").send(chat.id, "unseen");
		await sleep(500);
		expect(page.states.length).toBe(before);
		endpoint.close();
	});

	it("lists a user's chats page by page, the latest used first, and renames", async () => {
		const { as } = await serve();
		const dan = as(`dan-${PREFIX}`);
		const made: string[] = [];
		for (let i = 0; i < 7; i++) made.push((await dan.create({ content: `chat ${i}` })).id);
		await dan.send(made[0] as string, "used again");
		await dan.rename(made[3] as string, "Renamed");
		const seen: { id: string; title: string }[] = [];
		let next: string | undefined;
		do {
			const page = await dan.list({ limit: 3, before: next });
			seen.push(...page.chats);
			next = page.next;
		} while (next !== undefined);
		expect(seen.map((chat) => chat.id)).toEqual([0, 6, 5, 4, 3, 2, 1].map((i) => made[i]));
		expect(seen[4]?.title).toBe("Renamed");
	});

	it("never loses sight of a message on its way into the chat", async () => {
		const { as } = await serve();
		const chat = await as("ann").create();
		const page = follow(as("ann"), chat.id);
		await until("the page", () => page.now);
		const sent: string[] = [];
		const missing: string[] = [];
		let asking = true;
		const asked = Promise.all(Array.from({ length: 4 }, async () => {
			while (asking) {
				const expected = [...sent];
				const state = await as("ann").get(chat.id);
				const shown = new Set([...state.messages, ...state.queued].map((message) => message.requestId));
				missing.push(...expected.filter((id) => !shown.has(id)));
			}
		}));
		for (let i = 0; i < 25; i++) {
			sent.push((await as("ann").send(chat.id, `n${i}`)).requestId);
			await sleep(i % 5 === 0 ? 150 : 10);
		}
		await answered(page, "echo:");
		await until("all in the chat", () => said(page.now, "user").length === 25);
		asking = false;
		await asked;
		expect(missing).toEqual([]);
		// Nor on the page: once shown, it stays, as waiting or as sent, and never as both.
		const seen = new Set<string>();
		for (const state of page.states) {
			const ids = [...state.messages, ...state.queued].flatMap((message) => (message.requestId === undefined ? [] : [message.requestId]));
			expect(new Set(ids).size).toBe(ids.length);
			for (const id of seen) expect(ids).toContain(id);
			for (const id of ids) seen.add(id);
		}
		page.stop();
	});

	it("gives older messages page by page", async () => {
		const { as } = await serve();
		const chat = await as("ann").create({ content: "m0" });
		const page = follow(as("ann"), chat.id);
		for (let i = 1; i < 6; i++) {
			await answered(page, `echo: m${i - 1}`);
			await as("ann").send(chat.id, `m${i}`);
		}
		const { messages } = await answered(page, "echo: m5");
		const older: typeof messages[number][] = [];
		let before: number | undefined = (messages.at(-1)?.id as number) + 1;
		while (before !== undefined) {
			const got: { messages: typeof messages; next?: number } = await as("ann").olderMessages(chat.id, before, 5);
			older.unshift(...got.messages);
			before = got.next;
		}
		expect(older).toEqual(messages);
		page.stop();
	});

	it("shows messages as the app wants them", async () => {
		const { as } = await serve(0, { show: (message) => (message.text === "hide me" ? undefined : { ...message, text: message.text.toUpperCase() }) });
		const chat = await as("ann").create({ content: "hide me" });
		const page = follow(as("ann"), chat.id);
		const state = await answered(page, "ECHO: HIDE ME");
		expect(said(state, "user")).toEqual([]);
		page.stop();
	});
});

it("a patch makes one state of another", () => {
	const base: ChatState = { id: "a", title: "t", agent: "x", messages: [{ id: 1, role: "user", text: "hi" }], queued: [], writing: "wor", running: ["a"], busy: true, tasks: [] };
	const steps: ChatState[] = [base, { ...base, writing: "word one" }, { ...base, writing: "other", failure: "aborted" }, { ...base, writing: "", running: [], busy: false, messages: [...base.messages, { id: 2, role: "assistant", text: "word" }] }, base];
	for (let i = 1; i < 4; i++) {
		const patch = patchOf(steps[i - 1] as ChatState, steps[i] as ChatState);
		expect(applyPatch(steps[i - 1] as ChatState, JSON.parse(JSON.stringify(patch)))).toEqual(steps[i]);
	}
	expect(patchOf(base, { ...base, writing: "word" })).toEqual({ append: "d" });
	expect(patchOf(base, structuredClone(base))).toBeUndefined();
});
