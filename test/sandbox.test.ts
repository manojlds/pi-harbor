import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry } from "@earendil-works/pi-durable";
import { createCodingTools } from "@earendil-works/pi-durable/tools";
import { afterAll, describe, expect, it } from "vitest";
import { textOf } from "../example/agent.ts";
import { createWorld, dockerSandboxes, type World } from "../src/index.ts";
import { DATABASE_URL, newSessionId } from "./helpers.ts";

/** A session's working folder follows it from one server to the next. */

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
// An image this machine has; any with a shell does.
const sandboxes = dockerSandboxes({ image: process.env.PI_WORLD_SANDBOX_IMAGE ?? "python:3.12-slim", prefix: "pw-test-" });
const worlds: World[] = [];
const sessions: string[] = [];

/** `sh <command>` becomes a call of Durable's own `bash` tool; its output comes back in the answer. */
function shellModels(here: string) {
	const faux = fauxProvider({ provider: "faux", api: "faux-shell", models: [{ id: "scripted" }] });
	const step: Parameters<typeof faux.setResponses>[0][number] = (transcript) => {
		faux.appendResponses([step]);
		const last = transcript.messages.at(-1);
		if (last?.role === "toolResult") return fauxAssistantMessage(`[${here}] tool said: ${textOf(last.content).trim()}`);
		const command = textOf(last?.content).trim().replace(/^sh\s+/, "");
		return fauxAssistantMessage(fauxToolCall("bash", { command }), { stopReason: "toolUse" });
	};
	faux.setResponses([step]);
	const models = createModels();
	models.setProvider(faux.provider);
	return models;
}

async function server(name: string): Promise<World> {
	const world = createWorld({ connectionString: DATABASE_URL, name, pollMs: 100, leaseMs: 3000 });
	world.defineAgent("coder", (session) => {
		const sandbox = sandboxes.open(session.id);
		const registry = createRegistry();
		registry.install(createCodingTools());
		return {
			models: shellModels(name),
			registry,
			model: { provider: "faux", modelId: "scripted" },
			env: () => sandbox.env(),
			dispose: () => sandbox.close(),
		};
	});
	worlds.push(world);
	await world.start();
	return world;
}

async function answer(world: World, sessionId: string, count: number): Promise<string> {
	const deadline = Date.now() + 30_000;
	for (;;) {
		const answers = (await world.sessions.get(sessionId).transcript()).filter(
			(line) => line.kind === "pi.assistant" && line.text?.includes("tool said"),
		);
		if (answers.length >= count) return answers[count - 1]?.text ?? "";
		if (Date.now() > deadline) throw new Error(`Timed out waiting for answer ${count}`);
		await sleep(100);
	}
}

afterAll(async () => {
	await Promise.all(worlds.map((world) => world.stop().catch(() => {})));
	await Promise.all(sessions.map((id) => sandboxes.destroy(id)));
});

describe("sandbox", () => {
	it("a file one server's tool wrote is there for the next server's tool", async () => {
		const sessionId = newSessionId();
		sessions.push(sessionId);
		const a = await server("a");
		const session = await a.sessions.create("coder", { id: sessionId });
		await session.send("sh echo from-a > note.txt && pwd", { requestId: "r1" });
		expect(await answer(a, sessionId, 1)).toBe("[a] tool said: /workspace");

		// The first server goes; another one, which never saw the session, takes the next input.
		await a.stop();
		worlds.splice(worlds.indexOf(a), 1);
		const b = await server("b");
		await b.sessions.get(sessionId).send("sh cat note.txt && echo from-b >> note.txt && wc -l < note.txt", { requestId: "r2" });
		expect(await answer(b, sessionId, 2)).toBe("[b] tool said: from-a\n2");

		// Each session has a sandbox of its own.
		const otherId = newSessionId();
		sessions.push(otherId);
		const other = await b.sessions.create("coder", { id: otherId });
		await other.send("sh ls | wc -l", { requestId: "r1" });
		expect(await answer(b, otherId, 1)).toBe("[b] tool said: 0");
	}, 90_000);
});
