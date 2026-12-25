#!/usr/bin/env node
import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { type DevServer, startDevServer } from "./dev/server.ts";
import { createHarbor, type Harbor } from "./harbor.ts";

const HELP = `pi-harbor dev <file>    chat with your agents on a page, with what each cost and how full its context is

<file> exports a function that defines them, and may export messages to begin with:

  export default (harbor) => { harbor.defineAgent("assistant", { models, registry, model }); };
  export const examples = ["What can you do?"];

  --database <url>       the Postgres to use. Default: DATABASE_URL, also from .env in this folder
  --port <number>        default 4000
  --allow-host <name>    a name the page may be opened by besides localhost, such as a proxy's. May be repeated

The page has no sign-in and listens on this machine only. Use a database of its own: with that of a running app, this
would also work on the app's sessions of agents with the same names.`;

const fail = (message: string): never => {
	console.error(message);
	process.exit(1);
};
const said = (error: unknown) => (error instanceof AggregateError ? String(error.errors[0]?.message) : error instanceof Error ? error.message : String(error));

const parsed = (() => {
	try {
		return parseArgs({ allowPositionals: true, options: { database: { type: "string" }, port: { type: "string" }, "allow-host": { type: "string", multiple: true }, help: { type: "boolean", short: "h" } } });
	} catch (error) {
		return fail(`${said(error)}\n\n${HELP}`);
	}
})();
const [command, path, ...rest] = parsed.positionals;
if (parsed.values.help) {
	console.log(HELP);
	process.exit(0);
}
if (command !== "dev" || path === undefined || rest.length > 0) fail(HELP);
const port = Number(parsed.values.port ?? 4000);
if (!Number.isInteger(port) || port < 0 || port > 65_535) fail(`Not a port: ${parsed.values.port}`);
if (existsSync(".env")) process.loadEnvFile(".env");
const connectionString =
	parsed.values.database ??
	process.env.DATABASE_URL ??
	fail("Which Postgres? Give --database <url> or set DATABASE_URL. One to try things with:\n\n  docker run -d --name harbor-dev -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=dev postgres:17\n  DATABASE_URL=postgres://postgres:dev@127.0.0.1:5432/postgres");

const file = resolve(path as string);
if (!existsSync(file)) fail(`There is no ${file}`);
const { default: define, examples } = (await import(pathToFileURL(file).href)) as { default?: (harbor: Harbor) => unknown; examples?: readonly string[] };
if (typeof define !== "function") fail(`${file} has no default export that is a function: (harbor) => { harbor.defineAgent(...) }`);

const harbor = createHarbor({
	connectionString,
	name: `dev-${process.pid}`,
	log: (event, fields) => {
		if (/fail|invalid|lost/.test(event)) console.error(event, fields);
	},
});
await (define as (harbor: Harbor) => unknown)(harbor);
if (harbor.agents.length === 0) fail(`${file} defined no agent`);
await harbor.start().catch((error: unknown) => fail(`Could not start on the database: ${said(error)}`));
const page: DevServer = await startDevServer(harbor, { port, allowHosts: parsed.values["allow-host"], examples }).catch(async (error: unknown) => {
	await harbor.stop();
	return fail(`Could not listen on port ${port}: ${said(error)}`);
});
console.log(`${harbor.agents.join(", ")}: ${page.url}`);

let stopping = false;
const stop = async () => {
	if (stopping) process.exit(1);
	stopping = true;
	await page.close();
	// What was under way goes on at the next start.
	await harbor.stop();
	process.exit(0);
};
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
