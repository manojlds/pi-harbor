import { createRegistry, defineExtension, defineTool, type Extension, type ToolRegistration } from "@earendil-works/pi-durable";
import { arr, bool, obj, oneOf, opt, str } from "@earendil-works/pi-schema";
import type { JsonValue } from "@earendil-works/chord/json";
import type { AgentDefinition, HeldSession } from "./host.ts";
import { delegated } from "./tasks.ts";

/** What a model says of an agent it makes up. It is stored with the agent's task, so any server or worker can run it. */
export interface AgentSpec {
	readonly name: string;
	readonly instructions: string;
	readonly tools: readonly string[];
}

export interface DynamicAgentOptions extends Pick<AgentDefinition, "models" | "model" | "maxTurns" | "maxCost" | "settings" | "env"> {
	/** What it is called in `defineAgent`. Every agent a model makes up is a session of this one. */
	readonly name: string;
	/** What a model may give its agents. It chooses by their names and descriptions; an agent gets only what was chosen. */
	// biome-ignore lint/suspicious/noExplicitAny: tools of any parameters
	readonly tools: readonly ToolRegistration<any, any, any>[];
	/** Told to every one of them, before what the model wrote. */
	readonly instructions?: string;
	/** Installed for every one of them, such as `approvals(session, ...)`. */
	readonly extensions?: (session: HeldSession) => readonly Extension[];
}

export interface DynamicAgent {
	readonly name: string;
	readonly tools: readonly { readonly name: string; readonly description: string }[];
	/** For `defineAgent(dynamic.name, dynamic.definition)`. */
	readonly definition: (session: HeldSession) => Promise<AgentDefinition>;
}

const KEY = "ph.agent";
export const specOf = (spec: { name: string; instructions: string; tools?: readonly string[] }): JsonValue => ({ [KEY]: { name: spec.name, instructions: spec.instructions, tools: [...(spec.tools ?? [])] } });
export const toolList = (agent: DynamicAgent): string => agent.tools.map((tool) => `- ${tool.name}: ${tool.description}`).join("\n");

/**
 * An agent whose instructions and tools another agent's model writes when it needs one. You say once what such agents
 * run on and which tools they may be given; what a model makes up is data, so nothing is deployed for it.
 */
export function dynamicAgent(options: DynamicAgentOptions): DynamicAgent {
	const { name, tools, instructions, extensions, ...definition } = options;
	const byName = new Map(tools.map((tool) => [tool.name, tool]));
	if (byName.size !== tools.length) throw new Error("Two of the tools have the same name");
	return {
		name,
		tools: tools.map((tool) => ({ name: tool.name, description: tool.description })),
		definition: async (session) => {
			const spec = ((await session.taskData()) as { [KEY]?: AgentSpec } | undefined)?.[KEY];
			if (spec === undefined) throw new Error(`${name} is for agents that other agents make up, with createAgentTool() or workflows()`);
			const registry = createRegistry();
			// One that was taken away since is left out.
			registry.install(defineExtension({ name: "dynamic-agent", tools: [...new Set(spec.tools)].flatMap((tool) => byName.get(tool) ?? []) as unknown as ToolRegistration[] }));
			for (const extension of extensions?.(session) ?? []) registry.install(extension);
			return { ...definition, registry, instructions: [instructions, spec.instructions].filter(Boolean).join("\n\n") };
		},
	};
}

/** A tool with which the model makes up an agent for a task, and gets its answer as with `delegateTool`. */
export function createAgentTool(
	session: Pick<HeldSession, "tasks">,
	agent: DynamicAgent,
	options: {
		/** Default `create_agent`. */
		readonly name?: string;
		/** As with `delegateTool`: whether the agent goes on without the answer, which then arrives as a message. Default false. */
		readonly background?: boolean | "always";
		readonly timeoutMs?: number;
	} = {},
) {
	const always = options.background === "always";
	return defineTool({
		name: options.name ?? "create_agent",
		description: `Make up an agent for a task no other agent is for: say who it is, how it works and which tools it has, and give it the task${always ? ". It works in the background: go on meanwhile, its answer arrives later as a message" : " to get its answer"}. It sees only what you write.${agent.tools.length === 0 ? "" : ` Tools you can give it:\n${toolList(agent)}`}`,
		parameters: obj({
			name: str({ description: "What it is called, in one to three words, shown to the user" }),
			instructions: str({ description: "Who it is, how it should work, and what its answer should look like" }),
			...(agent.tools.length === 0 ? {} : { tools: opt(arr(oneOf(agent.tools.map((tool) => tool.name)), { description: "Only those it needs" })) }),
			task: str({ description: "What to do, with everything it needs to know" }),
			...(options.background === true ? { background: opt(bool({ description: "Go on without waiting; the answer arrives later as a message" })) } : {}),
		}),
		replay: "safe",
		execute: async (args, api, context) => {
			const { name, instructions, tools, task, background } = args as { name: string; instructions: string; tools?: string[]; task: string; background?: boolean };
			const label = name.trim().slice(0, 100) || agent.name;
			return delegated(session, { agent: agent.name, content: task, label, data: specOf({ name: label, instructions, tools }) }, label, always || background === true, options.timeoutMs, api, context);
		},
		cancel: (_args, api) => session.tasks.cancel(api, ["task"]),
	});
}
