// The package as someone installs it: the packed tarball in an empty project, every entry point loaded by plain Node
// and type-checked by a strict consumer. `node scripts/smoke-package.ts pi-harbor-<version>.tgz`
import { execFileSync } from "node:child_process";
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
	run("npm", "install", "--no-audit", "--no-fund", "--ignore-scripts", tarball, `@modelcontextprotocol/server@${own.devDependencies["@modelcontextprotocol/server"]}`, `typescript@${own.devDependencies.typescript}`, `@types/node@${own.devDependencies["@types/node"]}`, `@types/pg@${own.devDependencies["@types/pg"]}`);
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
} finally {
	rmSync(directory, { recursive: true, force: true });
}
