import { createHarbor } from "../src/index.ts";
import { defineChatAgent } from "./chat-agent.ts";
import { DATABASE_URL } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** A server process for the task tests to kill, or with SIGTERM to drain. CHAT=1: one for chats only. */
const env = process.env;
const harbor = createHarbor({
	connectionString: DATABASE_URL,
	name: env.NAME ?? "task-server",
	leaseMs: 1000,
	pollMs: 100,
	idleMs: Number(env.IDLE_MS ?? 30_000),
	...(env.MAX_SESSIONS ? { maxSessions: Number(env.MAX_SESSIONS) } : {}),
	...(env.LOG ? { log: (event, fields) => console.error(JSON.stringify({ at: Date.now(), event, ...fields })) } : {}),
});
if (env.CHAT) defineChatAgent(harbor, env.PREFIX ?? "");
else defineTaskAgents(harbor, env.PREFIX ?? "", undefined, env.MAX_RUNS ? { maxRuns: Number(env.MAX_RUNS), atOnce: 8 } : {});
process.once("SIGTERM", () => void harbor.stop({ drainMs: Number(env.DRAIN_MS ?? 20_000) }).then(() => process.exit(0)));
await harbor.start();
console.log("ready");
