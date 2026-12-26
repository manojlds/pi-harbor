import { get } from "node:http";
import { afterAll, beforeAll, expect, it } from "vitest";
import { defineAgents } from "../example/agents.ts";
import { type ChatState, createChatClient } from "../src/chat-client.ts";
import { type DevServer, startDevServer } from "../src/dev/server.ts";
import { createHarbor, type Harbor } from "../src/index.ts";
import { DATABASE_URL } from "./helpers.ts";

/** The development page: what it serves, to whom, and a chat through it. */
const PREFIX = `dev-${Date.now()}-`;
let harbor: Harbor;
let page: DevServer;
beforeAll(async () => {
	harbor = createHarbor({ connectionString: DATABASE_URL, name: "dev-page", pollMs: 50 });
	defineAgents(harbor, { prefix: PREFIX, tokensPerSecond: 0 });
	await harbor.start();
	page = await startDevServer(harbor, { port: 0, allowHosts: ["box.example"], examples: ["hi"] });
});
afterAll(async () => {
	await page.close();
	await harbor.stop();
});
const as = (host: string, path = "/dev.json") =>
	new Promise<number | undefined>((resolve, reject) => get(new URL(path, page.url), { headers: { host } }, (response) => (response.resume(), resolve(response.statusCode))).on("error", reject));

it("serves its page, the browser client and its fonts, and names the agents", async () => {
	for (const [path, type] of [["/", "text/html"], ["/client/chat-client.js", "text/javascript"], ["/client/chat-state.ts", "text/javascript"], ["/fonts/manrope.woff2", "font/woff2"], ["/fonts/dm-sans.woff2", "font/woff2"]] as const) {
		const response = await fetch(page.url + path);
		expect([path, response.status, response.headers.get("content-type")]).toEqual([path, 200, expect.stringContaining(type)]);
		expect((await response.arrayBuffer()).byteLength).toBeGreaterThan(500);
	}
	expect((await fetch(`${page.url}/client/chat.js`)).status).toBe(404);
	expect(await (await fetch(`${page.url}/dev.json`)).json()).toEqual({ agents: ["assistant", "researcher", "checker", "specialist"].map((name) => PREFIX + name), examples: ["hi"] });
});

it("answers only to names it was told of", async () => {
	expect(await as("localhost:4000")).toBe(200);
	expect(await as("127.0.0.1")).toBe(200);
	expect(await as("[::1]:4000")).toBe(200);
	expect(await as("BOX.example:443")).toBe(200);
	expect(await as("evil.example")).toBe(403);
	expect(await as("evil.example", "/chats")).toBe(403);
	expect(await as("localhost.evil.example")).toBe(403);
});

it("chats with the agent that was picked, and shows what it cost", async () => {
	const client = createChatClient({ url: `${page.url}/chats` });
	const { id } = await client.create({ content: "Water is wet", agent: `${PREFIX}checker` });
	const state = await new Promise<ChatState>((resolve) => {
		const stop = client.follow(id, (now) => {
			if (now.busy || !now.usage?.cost || !now.messages.some((message) => message.role === "assistant")) return;
			stop();
			resolve(now);
		});
	});
	await client.remove(id);
	expect(state).toMatchObject({ agent: `${PREFIX}checker`, usage: { agents: [{ model: "scripted/small", context: { window: 2_000 } }] } });
});

it("needs an agent", async () => {
	await expect(startDevServer(createHarbor({ connectionString: DATABASE_URL, name: "none" }))).rejects.toThrow("Define an agent");
});
