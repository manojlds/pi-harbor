// The package as someone installs it: the packed tarball in an empty project, every entry point loaded by plain Node
// and type-checked by a strict consumer. `node scripts/smoke-package.ts pi-harbor-<version>.tgz`
import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const tarball = resolve(process.argv[2] ?? "");
const own = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
const entries = Object.keys(own.exports).map((path) => own.name + path.slice(1));
const directory = mkdtempSync(join(tmpdir(), "pi-harbor-smoke-"));
const run = (command: string, ...args: string[]) => execFileSync(command, args, { cwd: directory, stdio: "inherit" });
try {
	writeFileSync(join(directory, "package.json"), JSON.stringify({ name: "smoke", private: true, type: "module" }));
	run("npm", "install", "--no-audit", "--no-fund", "--ignore-scripts", tarball, `@modelcontextprotocol/server@${own.devDependencies["@modelcontextprotocol/server"]}`, `@opentelemetry/api@${own.devDependencies["@opentelemetry/api"]}`, ...["activity", "client", "worker", "workflow"].map((name) => `@temporalio/${name}@${own.devDependencies[`@temporalio/${name}`]}`), `typescript@${own.devDependencies.typescript}`, `@types/node@${own.devDependencies["@types/node"]}`, `@types/pg@${own.devDependencies["@types/pg"]}`);
	writeFileSync(join(directory, "load.mjs"), `${entries.map((entry) => `await import(${JSON.stringify(entry)});`).join("\n")}
const { createHarbor } = await import("pi-harbor");
if (typeof createHarbor !== "function") throw new Error("createHarbor is missing");
console.log("${entries.length} entry points load");\n`);
	run("node", "load.mjs");
	writeFileSync(join(directory, "use.ts"), `${entries.map((entry, i) => `import type * as e${i} from ${JSON.stringify(entry)};\nexport type { e${i} };`).join("\n")}
import { createHarbor, type Harbor, type Session } from "pi-harbor";
export const harbor: Harbor = createHarbor({ connectionString: "postgres://unused", name: "smoke" });
export const session: Promise<Session> = harbor.sessions.create("agent");
// @ts-expect-error the types are real, not \`any\`
harbor.sessions.nothing();\n`);
	run("npx", "tsc", "--noEmit", "--strict", "--skipLibCheck", "--target", "es2024", "--module", "nodenext", "--types", "node", "use.ts");
	console.log("types resolve");

	// The worker's workflow is bundled from the installed package.
	writeFileSync(join(directory, "bundle.mjs"), `import { bundleWorkflowCode } from "@temporalio/worker";
import { fileURLToPath } from "node:url";
const { code } = await bundleWorkflowCode({ workflowsPath: fileURLToPath(new URL("./workflow.js", import.meta.resolve("pi-harbor/temporal/worker"))), logger: { log() {}, trace() {}, debug() {}, info() {}, warn: console.warn, error: console.error } });
if (!code.includes("harborSession")) throw new Error("the workflow is not in the bundle");
console.log("the Temporal workflow bundles");\n`);
	run("node", "bundle.mjs");

	// The installed command, with an agent of the project's own, if there is a database to try it on.
	if (process.env.SMOKE_DATABASE_URL !== undefined) {
		writeFileSync(join(directory, "agents.ts"), `import type { Harbor } from "pi-harbor";
import { createModels } from "pi-harbor/ai/models";
import { createRegistry } from "pi-harbor/durable";
export default (harbor: Harbor) => harbor.defineAgent("smoke", { models: createModels(), registry: createRegistry(), model: { provider: "none", modelId: "none" } });\n`);
		const dev = spawn(join(directory, "node_modules/.bin/pi-harbor"), ["dev", "agents.ts", "--port", "0"], { cwd: directory, env: { ...process.env, DATABASE_URL: process.env.SMOKE_DATABASE_URL }, stdio: ["ignore", "pipe", "inherit"] });
		try {
			const url = await new Promise<string>((resolve, reject) => {
				dev.stdout.on("data", (text) => {
					const found = /http:\S+/.exec(String(text))?.[0];
					if (found !== undefined) resolve(found);
				});
				dev.once("exit", (code) => reject(new Error(`pi-harbor dev ended with ${code}`)));
			});
			for (const path of ["/", "/dev.json", "/client/chat-client.js", "/client/chat-state.js", "/client/chat-state.ts", "/fonts/manrope.woff2", "/fonts/dm-sans.woff2", "/chats"]) {
				const { status } = await fetch(url + path);
				if (status !== 200) throw new Error(`${path}: ${status}`);
			}
			console.log("pi-harbor dev serves its page");
		} finally {
			dev.kill();
		}
	}
} finally {
	rmSync(directory, { recursive: true, force: true });
}
