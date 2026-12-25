import { CodemodeSandbox } from "@earendil-works/pi-codemode";
import type { CodemodeSandboxBase } from "@earendil-works/pi-codemode/portable";
import { defineTool, type Extension, hook, ToolTask } from "@earendil-works/pi-durable";
import { createCodemodeExtension } from "@earendil-works/pi-durable/codemode";
import { obj, oneOf, str } from "@earendil-works/pi-schema";
import type { HeldSession } from "./host.ts";
import { questionTool } from "./tasks.ts";

export interface WorkflowOptions {
	/** The agents scripts may run, each with what the model is told it is for. */
	readonly agents: Readonly<Record<string, string>>;
	/** How many agent runs one script may start in all. Default 50. */
	readonly maxRuns?: number;
	/** How many of them run at once; the others wait their turn. Default 8. */
	readonly atOnce?: number;
	/** Cancel an agent run that has not ended after this long, its wait for a turn included. Default: no limit. */
	readonly timeoutMs?: number;
	/** What runs the scripts. Default: one QuickJS sandbox for the process, 256 MB a script. */
	readonly sandbox?: CodemodeSandboxBase;
}

/** The memo of a nested call that says which script made it. */
const SCRIPT = "pw.script";
const RUN = "run_agent";

let shared: CodemodeSandbox | undefined;

/**
 * An extension with which the model writes a workflow as a script: which agents to run, on what, in what order and how
 * many side by side, and what to make of their answers. It is Pi Durable's code mode, whose scripts go on where they
 * were after a restart, with `tools.run_agent` and `tools.ask_user`. While a script waits for agents or people nothing
 * runs for it and its session is let go, so a workflow may take days.
 */
export function workflows(session: Pick<HeldSession, "id" | "tasks">, options: WorkflowOptions): Extension {
	const names = Object.keys(options.agents);
	if (names.length === 0) throw new Error("workflows needs at least one agent");
	const maxRuns = options.maxRuns ?? 50;
	const atOnce = options.atOnce ?? 8;
	if (!(atOnce >= 1) || !(maxRuns >= 1)) throw new Error("atOnce and maxRuns must be at least 1");
	const sandbox = options.sandbox ?? (shared ??= new CodemodeSandbox({ memoryLimitBytes: 256 * 1024 * 1024 }));
	const codemode = createCodemodeExtension({ sandbox });
	const runAgent = defineTool({
		name: RUN,
		description: "Run an agent on a task and get its answer as text. Rejects if it does not finish. It sees only the task you write.",
		parameters: obj({ agent: oneOf(names, { description: "Which agent" }), task: str({ description: "What to do, with everything it needs to know" }) }),
		callers: ["tools"],
		replay: "safe",
		execute: async ({ agent, task }, api, context) => {
			const script = await api.memo<number>(SCRIPT, context);
			if (script === undefined) throw new Error(`${RUN} is for scripts`);
			const ran = await session.tasks.run(api, { run: { agent, content: task } }, context, {
				timeoutMs: options.timeoutMs,
				group: { id: `${session.id}:${script}`, atOnce, limit: maxRuns },
			});
			if (ran.park !== undefined) return ran.park;
			const outcome = ran.outcomes.run;
			if (outcome.status === "done") return { output: [{ type: "text", text: outcome.text }] };
			return { output: [{ type: "text", text: `${agent} did not finish: ${outcome.reason ?? outcome.status}` }], isError: true };
		},
		// Also for a run the script no longer waits for when it ends, such as the slower one of a race.
		cancel: async (_args, api, context) => {
			const script = await api.memo<number>(SCRIPT, context);
			await session.tasks.cancel(api, ["run"], script === undefined ? undefined : `${session.id}:${script}`);
		},
	});
	const list = names.map((name) => `- ${name}: ${options.agents[name]}`).join("\n");
	return {
		...codemode,
		tools: [...(codemode.tools ?? []), runAgent, questionTool(session)],
		hooks: [
			...(codemode.hooks ?? []),
			hook(ToolTask, {
				beforeTool: async (call, api, context) => {
					if (call.name === RUN && call.parent !== undefined) await api.memo<number>(SCRIPT, call.parent.taskId, context);
					return undefined;
				},
			}),
		],
		sections: [
			...(codemode.sections ?? []),
			{
				key: "workflows",
				render: () =>
					`For work with several parts, write a codemode script that runs other agents and combines their answers. \`await tools.${RUN}({ agent, task })\` returns the agent's answer as text and rejects if it did not finish. Run independent parts together with Promise.all, or Promise.allSettled if some may fail, and give one agent's answer to the next where it needs it. \`await tools.ask_user({ question })\` asks the user. A script may start ${maxRuns} agent runs; ${atOnce} run at once and the others wait. Waiting costs nothing, so set no timeout. Return only what you need for your answer.\nAgents:\n${list}`,
			},
		],
	};
}
