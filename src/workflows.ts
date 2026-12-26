import { CodemodeSandbox } from "@earendil-works/pi-codemode";
import type { CodemodeRunOptions, CodemodeSandboxBase } from "@earendil-works/pi-codemode/portable";
import { defineTool, type Extension, hook, ToolTask } from "@earendil-works/pi-durable";
import { createCodemodeExtension } from "@earendil-works/pi-durable/codemode";
import { arr, obj, oneOf, opt, str } from "@earendil-works/pi-schema";
import type { HeldSession } from "./host.ts";
import { type DynamicAgent, specOf, toolList } from "./dynamic.ts";
import { questionTool } from "./tasks.ts";

export interface WorkflowOptions {
	/** The agents scripts may run, each with what the model is told it is for. */
	readonly agents: Readonly<Record<string, string>>;
	/** Lets scripts make up agents too: this one, with instructions and tools of the script's choice. */
	readonly dynamic?: DynamicAgent;
	/** How many agent runs one script may start in all. Default 200. */
	readonly maxRuns?: number;
	/** How many of them run at once; the others wait their turn. Default 8. */
	readonly atOnce?: number;
	/** Cancel an agent run that has not ended after this long, its wait for a turn included. Default: no limit. */
	readonly timeoutMs?: number;
	/**
	 * Stop a script that computes this long without waiting for anything, such as an endless loop. Time spent waiting
	 * for agents, tools or people never counts: a script may wait for as long as it takes. Default: one minute.
	 */
	readonly computeMs?: number;
	/** What runs the scripts. Default: one QuickJS sandbox for the process, 256 MB a script. */
	readonly sandbox?: CodemodeSandboxBase;
}

/** The memo of a nested call that says which script made it. */
const SCRIPT = "ph.script";
const RUN = "run_agent";

let shared: CodemodeSandbox | undefined;

/**
 * `sandbox`, stopping scripts that compute for `ms` on end. Durable scripts have no limit of their own, and one that
 * never waits would keep a processor busy until its server stops, and then the next server's.
 */
function limitComputing(sandbox: CodemodeSandboxBase, ms: number): CodemodeSandboxBase {
	if (!Number.isFinite(ms)) return sandbox;
	const start = (code: string, options: CodemodeRunOptions) => {
		const stop = new AbortController();
		let exceeded = false;
		let timer: NodeJS.Timeout | undefined;
		let delivered = 0;
		const computing = () => {
			clearTimeout(timer);
			timer = setTimeout(() => {
				exceeded = true;
				stop.abort(new Error("The script computed for too long"));
			}, ms);
		};
		const run = sandbox.start(code, {
			...options,
			signal: options.signal === undefined ? stop.signal : AbortSignal.any([options.signal, stop.signal]),
			onStarted: (fingerprint) => {
				computing();
				options.onStarted?.(fingerprint);
			},
			onIdle: (seq, issued) => {
				// Results given to it meanwhile are still to be worked on.
				if (seq === delivered) clearTimeout(timer);
				options.onIdle?.(seq, issued);
			},
		});
		return {
			// As a timeout, which ends the call with an error for the model; an abort would be taken for a server stopping.
			result: run.result.then((result) => {
				clearTimeout(timer);
				if (!exceeded || result.ok || result.error.kind !== "aborted") return result;
				return { ...result, error: { kind: "timeout" as const, message: `The script computed for ${ms} ms without waiting for anything and was stopped.` } };
			}),
			get finished() {
				return run.finished;
			},
			deliver: (...args: Parameters<typeof run.deliver>) => {
				run.deliver(...args);
				if (run.finished) return;
				delivered++;
				computing();
			},
		};
	};
	return Object.create(sandbox, { start: { value: start } }) as CodemodeSandboxBase;
}

/**
 * An extension with which the model writes a workflow as a script: which agents to run, on what, in what order and how
 * many side by side, and what to make of their answers. It is Pi Durable's code mode, whose scripts go on where they
 * were after a restart, with `tools.run_agent` and `tools.ask_user`. While a script waits for agents or people nothing
 * runs for it and its session is let go, so a workflow may take days.
 */
export function workflows(session: Pick<HeldSession, "id" | "tasks">, options: WorkflowOptions): Extension {
	const names = Object.keys(options.agents);
	const { dynamic } = options;
	if (names.length === 0 && dynamic === undefined) throw new Error("workflows needs at least one agent");
	const maxRuns = options.maxRuns ?? 200;
	const atOnce = options.atOnce ?? 8;
	if (!(atOnce >= 1) || !(maxRuns >= 1)) throw new Error("atOnce and maxRuns must be at least 1");
	const computeMs = options.computeMs ?? 60_000;
	if (!(computeMs > 0)) throw new Error("computeMs must be more than 0");
	const sandbox = options.sandbox ?? (shared ??= new CodemodeSandbox({ memoryLimitBytes: 256 * 1024 * 1024 }));
	const codemode = createCodemodeExtension({ sandbox: limitComputing(sandbox, computeMs) });
	const runAgent = defineTool({
		name: RUN,
		description: "Run an agent on a task and get its answer as text. Rejects if it does not finish. It sees only the task you write.",
		parameters: obj({
			...(names.length === 0 ? {} : dynamic === undefined ? { agent: oneOf(names, { description: "Which agent" }) } : { agent: opt(oneOf(names, { description: "Which agent, unless you make one up" })) }),
			...(dynamic === undefined ? {} : { instructions: opt(str({ description: "To make up an agent instead: who it is and how it works" })), tools: opt(arr(oneOf(dynamic.tools.map((tool) => tool.name)), { description: "The tools of the agent you make up" })) }),
			task: str({ description: "What to do, with everything it needs to know" }),
		}),
		callers: ["tools"],
		replay: "safe",
		execute: async (args, api, context) => {
			const { agent: named, instructions, tools, task } = args as { agent?: string; instructions?: string; tools?: string[]; task: string };
			if ((named === undefined) === (instructions === undefined)) throw new Error(dynamic === undefined ? "Which agent?" : "Give either agent or instructions");
			const agent = named ?? (dynamic as DynamicAgent).name;
			const script = await api.memo<number>(SCRIPT, context);
			if (script === undefined) throw new Error(`${RUN} is for scripts`);
			const ran = await session.tasks.run(api, { run: { agent, content: task, ...(instructions === undefined ? {} : { data: specOf({ name: agent, instructions, tools }) }) } }, context, {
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
					`For work with several parts, write a codemode script that runs other agents and combines their answers. \`await tools.${RUN}({ agent, task })\` returns the agent's answer as text and rejects if it did not finish. Run independent parts together with Promise.all, or Promise.allSettled if some may fail, and give one agent's answer to the next where it needs it. \`await tools.ask_user({ question })\` asks the user. A script may start ${maxRuns} agent runs; ${atOnce} run at once and the others wait. Waiting costs nothing, so set no timeout. Return only what you need for your answer.${names.length === 0 ? "" : `\nAgents:\n${list}`}${dynamic === undefined ? "" : `\nFor work none of them is for, make one up: \`await tools.${RUN}({ instructions, tools, task })\`. Its tools can be:\n${toolList(dynamic)}`}`,
			},
		],
	};
}
