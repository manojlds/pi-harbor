import { Client, StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import { TasksClientExtension } from "@modelcontextprotocol/client/ext/tasks";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createHarbor, type Harbor } from "../src/index.ts";
import { createMcpEndpoint, type McpEndpoint, type McpOptions } from "../src/mcp.ts";
import { closeTestPool, DATABASE_URL, testPool } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** Agents behind MCP, called by the SDK's own client: with the Tasks extension, and without. */

const PREFIX = "mcp-";
let agents: Harbor;
/** Two web servers that run no agents. */
let web: Harbor[] = [];
const opened: { close(): Promise<void> }[] = [];

const endpoint = (server: number, options: Partial<McpOptions> = {}): McpEndpoint => {
	const made = createMcpEndpoint(web[server] as Harbor, {
		name: "test",
		version: "1",
		agents: { lead: { agent: `${PREFIX}lead`, description: "Leads" }, worker: { agent: `${PREFIX}worker`, description: "Works" } },
		pollIntervalMs: 50,
		waitMs: 5000,
		...options,
	});
	opened.push(made);
	return made;
};
type As = { user?: string; tasks?: boolean; forms?: boolean; old?: boolean };
async function connect(to: McpEndpoint, { user = "ann", tasks = true, forms = true, old = false }: As = {}) {
	const extension = new TasksClientExtension();
	const client = new Client(
		{ name: "test", version: "1" },
		{
			capabilities: forms ? { elicitation: { form: {} } } : {},
			extensions: tasks ? [extension] : [],
			...(old ? {} : { versionNegotiation: { mode: { pin: "2026-07-28" } } }),
		},
	);
	const authInfo = { token: "t", clientId: "app", scopes: [], extra: { sub: user } };
	await client.connect(new StreamableHTTPClientTransport(new URL("http://test/mcp"), { fetch: (url, init) => to.fetch(new Request(url, init), { authInfo }) }));
	opened.push(client);
	return { client, tasks: extension };
}
const textOf = (result: unknown) => ((result as { content: { text?: string }[] }).content[0]?.text ?? "") as string;
const begin = async (tasks: TasksClientExtension, name: string, task: string) => {
	const called = await tasks.callTool({ name, arguments: { task } });
	if (called.kind !== "task") throw new Error("Not a task");
	return called.task.taskId;
};
const asked = async (tasks: TasksClientExtension, id: string) => {
	for (let tries = 0; tries < 200; tries++) {
		const task = await tasks.get(id);
		if (task.status === "input_required") return Object.entries(task.inputRequests as unknown as Record<string, { params: { message: string } }>);
		await new Promise((resolve) => setTimeout(resolve, 25));
	}
	throw new Error("Nothing was asked");
};

beforeAll(async () => {
	await (await testPool()).query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	agents = createHarbor({ connectionString: DATABASE_URL, name: "mcp-agents", pollMs: 50, idleMs: 200 });
	defineTaskAgents(agents, PREFIX);
	web = ["w1", "w2"].map((name) => createHarbor({ connectionString: DATABASE_URL, name }));
	await Promise.all([agents, ...web].map((harbor) => harbor.start()));
});
afterAll(async () => {
	for (const each of opened) await each.close();
	await Promise.all([agents, ...web].map((harbor) => harbor.stop()));
	await closeTestPool();
});

describe("a client with the Tasks extension", { timeout: 20_000 }, () => {
	it("starts a task on one server and gets its answer from another", async () => {
		const one = await connect(endpoint(0));
		const two = await connect(endpoint(1));
		const id = await begin(one.tasks, "lead", "delegate worker hello");
		const done = await two.tasks.waitFor(id);
		expect(done.status === "completed" && textOf(done.result)).toBe("got: echo: hello");
		expect((await one.client.listTools()).tools.map((tool) => tool.name)).toEqual(["lead", "worker", "check_task", "answer_question", "cancel_task"]);
	});

	it("is asked what an agent deep under its task asks, and the answer reaches it", async () => {
		const { tasks } = await connect(endpoint(0));
		const id = await begin(tasks, "lead", "delegate worker question colour?");
		const [[key, request]] = (await asked(tasks, id)) as [[string, { params: { message: string } }]];
		expect(request.params.message).toBe("colour?");
		await tasks.update(id, { [key]: { action: "accept", content: { answer: "blue" } }, unknown: { action: "accept", content: { answer: "x" } } });
		const done = await tasks.waitFor(id);
		expect(done.status === "completed" && textOf(done.result)).toBe("got: got: blue");
	});

	it("goes on in a conversation the agent remembers, through another server too, and in nobody else's", async () => {
		const ann = await connect(endpoint(0));
		const first = await ann.tasks.waitFor(await begin(ann.tasks, "lead", "my name is Ann"));
		const said = first.status === "completed" ? (first.result as unknown as { content: { text: string }[] }).content[1]?.text : "";
		const conversation_id = /conversation_id "([^"]+)"/.exec(said ?? "")?.[1] as string;

		const elsewhere = await connect(endpoint(1));
		const call = async (from: typeof ann, name: string, task: string) => from.tasks.callTool({ name, arguments: { task, conversation_id } });
		const asking = await call(elsewhere, "lead", "question where?");
		const behind = await call(elsewhere, "lead", "recall");
		if (asking.kind !== "task" || behind.kind !== "task") throw new Error("Not a task");
		const [[key]] = (await asked(elsewhere.tasks, asking.task.taskId)) as [[string, unknown]];
		expect((await agents.tasks.get(behind.task.taskId))?.status).toBe("working");
		await elsewhere.tasks.update(asking.task.taskId, { [key]: { action: "accept", content: { answer: "here" } } });
		const recalled = await elsewhere.tasks.waitFor(behind.task.taskId);
		expect(recalled.status === "completed" && textOf(recalled.result)).toBe("you said: my name is Ann | question where? | recall");

		const old = await connect(endpoint(0), { tasks: false, old: true });
		expect(textOf(await old.client.callTool({ name: "lead", arguments: { task: "recall", conversation_id } }))).toBe("you said: my name is Ann | question where? | recall | recall");

		for (const [from, tool] of [[await connect(endpoint(0), { user: "bob" }), "lead"], [ann, "worker"]] as const) {
			const refused = await call(from, tool, "recall").then((called) => (called.kind === "result" ? textOf(called.result) : "started"), String);
			expect(refused).toMatch(/No conversation/);
		}
	});

	it("cannot approve unless the endpoint lets it, and then a refusal is a refusal", async () => {
		const closed = await connect(endpoint(0));
		const id = await begin(closed.tasks, "lead", "danger rm");
		const [approval] = await (async () => {
			for (;;) {
				const found = await agents.tasks.list({ under: id, status: "working", kind: "approval" });
				if (found.length > 0) return found;
				await new Promise((resolve) => setTimeout(resolve, 25));
			}
		})();
		expect(await closed.tasks.get(id)).toMatchObject({ status: "working", statusMessage: "Waiting for approval: danger" });
		await closed.tasks.update(id, { [approval?.id as string]: { action: "accept", content: { allow: true } } });
		expect((await agents.tasks.get(approval?.id as string))?.status).toBe("working");

		const open = await connect(endpoint(1, { mayAnswer: () => true }));
		const [[key, request]] = (await asked(open.tasks, id)) as [[string, { params: { message: string } }]];
		expect(request.params.message).toBe('Allow danger (it is dangerous)? {"text":"rm"}');
		await open.tasks.update(id, { [key]: { action: "accept", content: { allow: false } } });
		const done = await open.tasks.waitFor(id);
		expect(done.status === "completed" && textOf(done.result)).toContain("Not approved");
	});

	it("cancels, and another user can neither see, answer nor cancel its task, nor one that MCP did not start", async () => {
		const to = endpoint(0);
		const ann = await connect(to);
		const bob = await connect(to, { user: "bob" });
		const id = await begin(ann.tasks, "worker", "question secret?");
		const [[key]] = (await asked(ann.tasks, id)) as [[string, unknown]];
		await expect(bob.tasks.get(id)).rejects.toThrow(/not found/i);
		await expect(bob.tasks.update(id, { [key]: { action: "accept", content: { answer: "x" } } })).rejects.toThrow(/not found/i);
		await expect(bob.tasks.cancel(id)).rejects.toThrow(/not found/i);
		expect(textOf(await bob.client.callTool({ name: "answer_question", arguments: { task_id: id, question_id: key, answer: "x" } }))).toBe("No such question is open");
		expect((await agents.tasks.get(id))?.status).toBe("working");
		await ann.tasks.cancel(id);
		expect((await ann.tasks.waitFor(id)).status).toBe("cancelled");

		const own = await agents.tasks.start({ agent: `${PREFIX}worker`, content: "hi" }, { owner: JSON.stringify(["app", "ann"]) });
		await expect(ann.tasks.get(own)).rejects.toThrow(/not found/i);
	});
});

describe.each([["today's protocol", false], ["the 2025 protocol", true]])("a client without the extension, on %s", { timeout: 20_000 }, (_name, old) => {
	it("gets an answer that comes soon as the tool's result, and may ask later for one that does not", async () => {
		const { client } = await connect(endpoint(0), { tasks: false, forms: false, old });
		expect(textOf(await client.callTool({ name: "lead", arguments: { task: "delegate worker hello" } }))).toBe("got: echo: hello");

		const hasty = await connect(endpoint(1, { waitMs: 100 }), { tasks: false, forms: false, old });
		const later = textOf(await hasty.client.callTool({ name: "worker", arguments: { task: "hang" } }));
		const id = /task_id "([^"]+)"/.exec(later)?.[1] as string;
		expect(later).toMatch(/^Still working/);
		expect(textOf(await client.callTool({ name: "cancel_task", arguments: { task_id: id } }))).toBe("Stopped");
		expect(textOf(await client.callTool({ name: "check_task", arguments: { task_id: id } }))).toContain("was cancelled");
	});

	it("passes a question on, but never an approval, whatever the endpoint allows", async () => {
		const { client } = await connect(endpoint(0, { mayAnswer: () => true, waitMs: 1500 }), { tasks: false, forms: false, old });
		const question = textOf(await client.callTool({ name: "worker", arguments: { task: "question size?" } }));
		const [, question_id] = /question_id "([^"]+)": size\?/.exec(question) as unknown as [string, string];
		const [, task_id] = /check_task with task_id "([^"]+)"/.exec(question) as unknown as [string, string];
		await client.callTool({ name: "answer_question", arguments: { task_id, question_id, answer: "big" } });
		expect(textOf(await client.callTool({ name: "check_task", arguments: { task_id } }))).toBe("got: big");

		const held = textOf(await client.callTool({ name: "worker", arguments: { task: "danger x" } }));
		expect(held).toContain("someone to approve danger, which cannot be done here");
		const id = /task_id "([^"]+)"/.exec(held)?.[1] as string;
		const [approval] = await agents.tasks.list({ under: id, kind: "approval" });
		expect(held).not.toContain(approval?.id);
		expect(textOf(await client.callTool({ name: "answer_question", arguments: { task_id: id, question_id: approval?.id as string, answer: "yes" } }))).toBe("No such question is open");
		expect((await agents.tasks.get(approval?.id as string))?.status).toBe("working");
		await agents.tasks.cancel(id);
	});
});

it("a request nobody vouched for is refused", async () => {
	const request = () => new Request("http://test/mcp", { method: "POST", body: "{}", headers: { "content-type": "application/json" } });
	expect((await endpoint(0).fetch(request())).status).toBe(401);
	expect((await endpoint(0, { allowAnonymous: true }).fetch(request())).status).not.toBe(401);
});
