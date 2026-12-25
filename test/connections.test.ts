import { type ChildProcess, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { afterAll, expect, it } from "vitest";
import { createHarbor } from "../src/index.ts";
import { closeTestPool, DATABASE_URL, newSessionId, testPool } from "./helpers.ts";

let child: ChildProcess | undefined;
afterAll(async () => {
	child?.kill("SIGKILL");
	await closeTestPool();
});

const RUN = `cut-${Date.now()}-${process.pid}-`;

it("a server lives on when Postgres drops its connections, idle and in use, and its work finishes", { timeout: 40_000 }, async () => {
	const pool = await testPool();
	await pool.query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
	// Its connections carry a name, so only they are cut.
	const url = new URL(DATABASE_URL);
	url.searchParams.set("application_name", RUN);
	const errors: string[] = [];
	child = spawn(process.execPath, [fileURLToPath(new URL("./task-server.ts", import.meta.url))], { env: { ...process.env, NAME: "cut", PREFIX: RUN, LOG: "1", PI_HARBOR_DATABASE_URL: url.toString() }, stdio: ["ignore", "pipe", "pipe"] });
	child.stderr?.on("data", (chunk) => errors.push(String(chunk)));
	await new Promise<void>((resolve) => child?.stdout?.once("data", () => resolve()));
	const client = createHarbor({ connectionString: DATABASE_URL, name: "cut-client" });
	await client.start();
	try {
		const ids: string[] = [];
		let cut = 0;
		for (let round = 0; round < 15; round++) {
			ids.push(await client.tasks.start({ agent: `${RUN}lead`, content: `delegate cut ${round}; delegate worker n${round}` }, { id: newSessionId() }));
			await new Promise((resolve) => setTimeout(resolve, 20 + 15 * round));
			cut += (await pool.query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1", [RUN])).rowCount ?? 0;
		}
		expect(cut).toBeGreaterThan(15);
		for (const id of ids) {
			const outcome = await client.tasks.wait(id, { timeoutMs: 20_000 }).catch(async (error: unknown) => {
				const tasks = await client.tasks.list({ under: id });
				const about = [id, ...tasks.map((task) => task.id)];
				const calls = await pool.query("SELECT session_id, request_id, kind, status FROM ph_calls WHERE session_id = ANY($1)", [about]);
				const sessions = await pool.query("SELECT session_id, owner, active, wake_at, lease_until - now() AS lease FROM ph_sessions WHERE session_id = ANY($1)", [about]);
				throw new Error(`${String(error)}\n${JSON.stringify({ tasks, calls: calls.rows, sessions: sessions.rows }, null, 1)}\n${errors.join("").split("\n").filter((line) => about.some((each) => line.includes(each)) || !line.includes("session")).join("\n")}`);
			});
			expect(outcome.status).toBe("done");
		}
		expect(child.exitCode, errors.join("")).toBeNull();
	} finally {
		await client.stop();
	}
});
