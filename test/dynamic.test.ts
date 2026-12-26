import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineExtension, defineTool } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createAgentTool, createHarbor, delegateTool, dynamicAgent, type Harbor } from "../src/index.ts";
import { textOf } from "../src/transcript.ts";
import { workflows } from "../src/workflows.ts";
import { DATABASE_URL } from "./helpers.ts";

/** Agents defined once for servers and workers, and agents that a model makes up. */
const P = `dynamic-${Date.now()}-`;
const seen: { system: string; tools: string[]; text: string }[] = [];

/** `lead` calls what its input says, as JSON `[tool, args]`; the others say what they were given and use `shout` if they have it. */
const models = (lead: boolean) => {
	const faux = fauxProvider({ provider: "faux", api: `faux-${P}`, models: [{ id: "m" }] });
	const step: Parameters<typeof faux.setResponses>[0][number] = (request) => {
		faux.appendResponses([step]);
		const last = request.messages.at(-1);
		const text = textOf(last?.content);
		if (last?.role === "toolResult") return fauxAssistantMessage(`got: ${text}`);
		if (lead) {
			const [tool, args] = JSON.parse(text) as [string, Parameters<typeof fauxToolCall>[1]];
			return fauxAssistantMessage([fauxToolCall(tool, args)], { stopReason: "toolUse" });
		}
		const system = request.messages.filter((message) => message.role === "system");
		const tools = system.flatMap((message) => (message.toolsAdded ?? []).map((tool) => tool.name));
		seen.push({ system: JSON.stringify(system), tools, text });
		return tools.includes("shout") ? fauxAssistantMessage([fauxToolCall("shout", { text })], { stopReason: "toolUse" }) : fauxAssistantMessage(`did ${text}`);
	};
	faux.setResponses([step]);
	const made = createModels();
	made.setProvider(faux.provider);
	return made;
};
const tool = (name: string, run: (text: string) => string) => defineTool({ name, description: `It can ${name}`, parameters: obj({ text: str() }), replay: "safe", execute: async ({ text }) => ({ output: [{ type: "text", text: run(text) }] }) });
const model = { provider: "faux", modelId: "m" };
const specialist = dynamicAgent({ name: `${P}specialist`, models: models(false), model, instructions: "Be kind.", tools: [tool("shout", (text) => text.toUpperCase()), tool("whisper", (text) => text.toLowerCase())] });

/** What every process calls. */
const define = (harbor: Harbor) => {
	harbor.defineAgent(`${P}lead`, (session) => {
		const registry = createRegistry();
		registry.install(defineExtension({ name: "lead", tools: [createAgentTool(session, specialist), delegateTool(session, { agents: { [`${P}plain`]: "Plain" } })] }));
		registry.install(workflows(session, { agents: { [`${P}plain`]: "Plain" }, dynamic: specialist }));
		return { models: models(true), registry, model };
	});
	harbor.defineAgent(`${P}plain`, () => ({ models: models(false), registry: createRegistry(), model }), { on: "workers" });
	harbor.defineAgent(specialist.name, specialist.definition, { on: "workers" });
};
const make = (name: string) => {
	const harbor = createHarbor({ connectionString: DATABASE_URL, name, pollMs: 50, idleMs: 200 });
	define(harbor);
	return harbor;
};
let server: Harbor;
let worker: Harbor;
beforeAll(async () => {
	[server, worker] = [make("dyn-server"), make("dyn-worker")];
	await server.start({ only: "server" });
});
afterAll(async () => void (await Promise.all([server.stop(), worker.stop()])));
const ask = async (tool: string, args: unknown) => {
	const answer = await (await server.sessions.create(`${P}lead`)).ask(JSON.stringify([tool, args]), { timeoutMs: 20_000 });
	return answer.status === "done" ? answer.text : JSON.stringify(answer);
};

it("runs the same definitions on servers and workers, each its own", { timeout: 30_000 }, async () => {
	expect(server.agents).toEqual(worker.agents);
	expect(server.workerAgents).toEqual([`${P}plain`, `${P}specialist`]);
	const session = await server.sessions.create(`${P}lead`);
	const answer = session.ask(JSON.stringify(["delegate", { agent: `${P}plain`, task: "x" }]), { timeoutMs: 20_000 });
	await expect.poll(async () => (await server.waiting([`${P}plain`])).length, { timeout: 5_000 }).toBe(1);
	await new Promise((resolve) => setTimeout(resolve, 300));
	expect(await server.waiting([`${P}plain`])).toHaveLength(1);
	await worker.start({ only: "workers" });
	expect(await answer).toEqual({ status: "done", text: "got: did x" });
	expect((await session.info())?.owner).not.toMatch(/^dyn-worker/);
});

it("gives an agent the model makes up its instructions and only the tools chosen", { timeout: 30_000 }, async () => {
	seen.length = 0;
	expect(await ask("create_agent", { name: "Crier", instructions: "You are a town crier.", tools: ["shout"], task: "hear ye" })).toBe("got: got: HEAR YE");
	expect(seen).toHaveLength(1);
	expect(seen[0]?.tools).toEqual(["shout"]);
	expect(seen[0]?.system).toContain("Be kind.\\n\\nYou are a town crier.");
	const [task] = (await server.tasks.list({ kind: "agent", limit: 200 })).filter((each) => each.agent === specialist.name);
	expect(task).toMatchObject({ label: "Crier", status: "done" });

	expect(await ask("create_agent", { name: "Mute", instructions: "You are mute.", task: "say" })).toBe("got: did say");
	// Not one it may be given: the model is told, and no agent starts.
	const before = seen.length;
	expect(await ask("create_agent", { name: "Thief", instructions: "x", tools: ["rm"], task: "y" })).toMatch(/tools/);
	expect(seen).toHaveLength(before);
});

it("lets a script make up agents next to those there are", { timeout: 30_000 }, async () => {
	const code = `const all = await Promise.all([tools.run_agent({ agent: "${P}plain", task: "a" }), tools.run_agent({ instructions: "You shout.", tools: ["shout"], task: "b" }), tools.run_agent({ task: "c" }).catch((e) => "refused " + e.message)]); text(all.join(" | "));`;
	const answer = await ask("codemode", { code });
	expect(answer).toContain("did a | got: B | refused");
	expect(answer).toContain("either agent or instructions");
});

it("cannot be used as an agent of its own", { timeout: 30_000 }, async () => {
	await expect(specialist.definition({ id: "x", taskData: async () => undefined } as never)).rejects.toThrow("make up");
	expect(() => dynamicAgent({ name: "x", models: models(false), model, tools: [tool("a", String), tool("a", String)] })).toThrow("same name");
});
