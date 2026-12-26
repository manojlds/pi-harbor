import { createServer } from "node:http";
import { ActionFailed, createHarbor } from "../src/index.ts";
import { demoAgent } from "./demo-agent.ts";

/**
 * One server of the demo the tests use. Start as many as you like against one database:
 *
 *   PORT=4001 NAME=a node test/demo-server.ts
 *   PORT=4002 NAME=b node test/demo-server.ts
 *
 *   POST /sessions/<id>/messages        { "content": "wait 10", "requestId": "r1" }   any server takes it
 *   POST /sessions/<id>/actions/<name>  { "input": ..., "requestId": "r2" }            runs where the session is
 *   GET  /sessions/<id>                                                                transcript and owner
 *   GET  /sessions/<id>/stream                                                         the same live, as server-sent events
 */

const env = process.env;
const number = (value: string | undefined) => (value === undefined ? undefined : Number(value));
const name = env.NAME ?? `server-${process.pid}`;
const port = Number(env.PORT ?? 4001);

const harbor = createHarbor({
	connectionString: env.DATABASE_URL ?? "postgres://harbor:harbor@127.0.0.1:55450/harbor",
	name,
	leaseMs: number(env.LEASE_MS),
	pollMs: number(env.POLL_MS),
	idleMs: number(env.IDLE_MS),
	log: (event, fields) => console.log(JSON.stringify({ at: new Date().toISOString(), event, ...fields })),
});
harbor.defineAgent(
	"demo",
	demoAgent(harbor, name, {
		tickMs: Number(env.TICK_MS ?? 1000),
		tokensPerSecond: number(env.TOKENS_PER_SECOND),
		progressMs: number(env.PROGRESS_MS),
	}),
);
await harbor.start();

const server = createServer(async (request, response) => {
	const send = (status: number, body: unknown) => {
		response.writeHead(status, { "content-type": "application/json" });
		response.end(JSON.stringify(body));
	};
	const body = async () => {
		let text = "";
		for await (const chunk of request) text += chunk;
		return JSON.parse(text || "{}") as { content?: unknown; input?: unknown; requestId?: unknown };
	};
	try {
		const path = new URL(request.url ?? "/", "http://x").pathname;
		const match = /^\/sessions\/([^/]+)(?:\/(messages|stream|actions\/([^/]+)))?$/.exec(path);
		if (match === null) return send(404, { error: "not found" });
		const id = decodeURIComponent(match[1] as string);
		const [, , rest, action] = match;
		if (request.method === "GET" && rest === undefined) {
			const session = harbor.sessions.get(id);
			return send(200, { servedBy: harbor.owner, session: (await session.info()) ?? null, transcript: await session.transcript() });
		}
		if (request.method === "GET" && rest === "stream") {
			response.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-store" });
			const stop = await harbor.sessions.get(id).follow((event) => {
				response.write(`id: ${event.seq}\nevent: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`);
			});
			const beat = setInterval(() => response.write(": beat\n\n"), 15_000);
			request.on("close", () => {
				clearInterval(beat);
				stop();
			});
			return;
		}
		if (request.method !== "POST") return send(405, { error: "method not allowed" });
		const { content, input, requestId } = await body();
		if (typeof requestId !== "string") return send(400, { error: "requestId is required" });
		// The first message makes the session.
		const session = await harbor.sessions.create("demo", { id });
		if (rest === "messages") {
			if (typeof content !== "string") return send(400, { error: "content is required" });
			await session.send(content, { requestId });
			return send(202, { acceptedBy: harbor.owner });
		}
		try {
			return send(200, { servedBy: harbor.owner, result: await session.call(action as string, input, { requestId }) });
		} catch (error) {
			if (error instanceof ActionFailed) return send(422, { error: error.message });
			throw error;
		}
	} catch (error) {
		send(500, { error: String(error) });
	}
});
server.listen(port, "127.0.0.1", () => console.log(JSON.stringify({ event: "listening", host: harbor.owner, port })));

const shutdown = async () => {
	server.close();
	server.closeAllConnections();
	await harbor.stop();
	process.exit(0);
};
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
