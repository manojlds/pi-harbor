import { readFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import { stripTypeScriptTypes } from "node:module";
import { createChatEndpoint } from "../chat.ts";
import type { Harbor } from "../harbor.ts";

export interface DevServerOptions {
	/** Default 4000. 0 picks a free one. */
	readonly port?: number;
	/** Names the page may be opened by besides this machine's own, such as that of a proxy or tailnet. */
	readonly allowHosts?: readonly string[];
	/** Messages the page offers to begin a chat with. */
	readonly examples?: readonly string[];
	readonly onerror?: (error: unknown) => void;
}
export interface DevServer {
	readonly url: string;
	close(): Promise<void>;
}

const LOCAL = ["localhost", "127.0.0.1", "[::1]"];

/**
 * A page to chat with the agents `harbor` defines: their work in the background, what they ask, what each cost and how
 * full its context is. For development only: it has no sign-in, and whoever reaches it may do what the agents may.
 * It listens on this machine alone.
 */
export async function startDevServer(harbor: Harbor, options: DevServerOptions = {}): Promise<DevServer> {
	const { agents } = harbor;
	if (agents.length === 0) throw new Error("Define an agent first");
	const chat = createChatEndpoint(harbor, { user: () => ({ id: "dev" }), agents: Object.fromEntries(agents.map((name) => [name, name])), usage: true, onerror: options.onerror ?? console.error });
	const hosts = new Set([...LOCAL, ...(options.allowHosts ?? [])].map((host) => host.toLowerCase()));
	const file = (path: string) => readFile(new URL(path, import.meta.url));
	/** The browser client: built, or from the sources. */
	const script = async (name: string) => (import.meta.url.endsWith(".ts") ? stripTypeScriptTypes(await readFile(new URL(`../${name}.ts`, import.meta.url), "utf8")) : file(`../${name}.js`));

	const server: Server = createServer(async (request, response) => {
		const send = (type: string, body: string | Uint8Array) => response.writeHead(200, { "content-type": type, "cache-control": "no-cache" }).end(body);
		try {
			// Else any site could have its own name lead here, and speak to the agents as if it were this page.
			const host = (request.headers.host ?? "").toLowerCase().replace(/:\d+$/, "");
			if (!hosts.has(host)) return void response.writeHead(403, { "content-type": "text/plain" }).end(`This page may not be opened as ${host}. Allow it with --allow-host ${host}`);
			const path = new URL(request.url ?? "/", "http://localhost").pathname;
			if (path === "/chats" || path.startsWith("/chats/")) return await chat.node(request, response);
			if (path === "/") return void send("text/html; charset=utf-8", await file("page.html"));
			if (path === "/dev.json") return void send("application/json", JSON.stringify({ agents, examples: options.examples ?? [] }));
			const module = /^\/client\/(chat-client|chat-state)\.[jt]s$/.exec(path)?.[1];
			if (module !== undefined) return void send("text/javascript", await script(module));
			const font = /^\/fonts\/(dm-sans|manrope)\.woff2$/.exec(path)?.[1];
			if (font !== undefined) return void send("font/woff2", await file(`fonts/${font}.woff2`));
			response.writeHead(404).end();
		} catch (error) {
			(options.onerror ?? console.error)(error);
			if (!response.headersSent) response.writeHead(500);
			response.end();
		}
	});
	await new Promise<void>((resolve, reject) => server.once("error", reject).listen(options.port ?? 4000, "127.0.0.1", resolve));
	return {
		url: `http://localhost:${(server.address() as { port: number }).port}`,
		close: async () => {
			chat.close();
			const closed = new Promise((resolve) => server.close(resolve));
			server.closeAllConnections();
			await closed;
		},
	};
}
