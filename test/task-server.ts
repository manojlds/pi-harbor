import { createHarbor } from "../src/index.ts";
import { DATABASE_URL } from "./helpers.ts";
import { defineTaskAgents } from "./task-agents.ts";

/** A server process for the task tests to kill. */
const harbor = createHarbor({ connectionString: DATABASE_URL, name: process.env.NAME ?? "task-server", leaseMs: 1000, pollMs: 100, idleMs: Number(process.env.IDLE_MS ?? 30_000), ...(process.env.LOG ? { log: (event, fields) => console.error(JSON.stringify({ at: Date.now(), event, ...fields })) } : {}) });
defineTaskAgents(harbor, process.env.PREFIX ?? "");
await harbor.start();
console.log("ready");
