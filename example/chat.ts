import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { stripTypeScriptTypes } from "node:module";
import { createChatEndpoint } from "../src/chat.ts";
import { createHarbor } from "../src/index.ts";
import { defineTaskAgents } from "../test/task-agents.ts";

/**
 * A chat page with a sign-in, on a scripted model: `node example/chat.ts`, then http://127.0.0.1:4010.
 *
 * The sign-in believes any name, so it is for this machine only. What an app replaces is `userOf` and `/sign-in`.
 */
const port = Number(process.env.PORT ?? 4010);
const harbor = createHarbor({ connectionString: process.env.DATABASE_URL ?? "postgres://harbor:harbor@127.0.0.1:55450/harbor", name: "chat-example" });
defineTaskAgents(harbor, "");
await harbor.start();
await harbor.pool.query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");

const secret = randomBytes(32);
const sign = (name: string) => createHmac("sha256", secret).update(name).digest("base64url");
const userOf = (cookies: string | null) => {
	const [name, signature] = /(?:^|; )user=([^.;]+)\.([^;]+)/.exec(cookies ?? "")?.slice(1) ?? [];
	if (name === undefined || signature === undefined) return undefined;
	const [given, wanted] = [Buffer.from(signature), Buffer.from(sign(name))];
	return given.length === wanted.length && timingSafeEqual(given, wanted) ? { id: decodeURIComponent(name) } : undefined;
};
const chat = createChatEndpoint(harbor, { user: (request) => userOf(request.headers.get("cookie")), agents: { assistant: "lead" }, onerror: console.error });

const server = createServer(async (request, response) => {
	const path = new URL(request.url ?? "/", "http://x").pathname;
	const send = (type: string, body: string) => response.writeHead(200, { "content-type": type }).end(body);
	if (path === "/chats" || path.startsWith("/chats/")) return chat.node(request, response);
	if (path === "/") return send("text/html", await readFile(new URL("./chat.html", import.meta.url), "utf8"));
	// The browser client, which an app would bundle.
	const module = /^\/client\/(chat-client|chat-state)\.[jt]s$/.exec(path)?.[1];
	if (module !== undefined) return send("text/javascript", stripTypeScriptTypes(await readFile(new URL(`../src/${module}.ts`, import.meta.url), "utf8")));
	if (path === "/sign-in" && request.method === "POST") {
		let text = "";
		for await (const chunk of request) text += chunk;
		const name = encodeURIComponent(String((JSON.parse(text) as { name?: unknown }).name)).replaceAll(".", "%2E");
		response.setHeader("set-cookie", `user=${name}.${sign(name)}; HttpOnly; SameSite=Lax; Path=/`);
		return send("application/json", "{}");
	}
	response.writeHead(404).end();
});
server.listen(port, "127.0.0.1", () => console.log(`http://127.0.0.1:${port}`));
process.once("SIGTERM", () => {
	chat.close();
	server.close();
	void harbor.stop({ drainMs: 10_000 }).then(() => process.exit(0));
});
