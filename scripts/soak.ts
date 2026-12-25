import { type ChildProcess, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { createHarbor } from "../src/index.ts";
import { DATABASE_URL } from "../test/helpers.ts";

/**
 * Long agents on task servers that are redeployed and killed all the while, next to chats that are timed. Models are
 * scripted and tools only wait. MINUTES (1) is how long each agent works, STEP_MS (1500) one tool call, CHURN_MS (8000)
 * the time between two task servers going; every KILL_EVERY-th (4) is killed, the others drain.
 */
const { MINUTES = "1", STEP_MS = "1500", CHURN_MS = "8000", KILL_EVERY = "4", AGENTS = "8" } = process.env;
const steps = Math.ceil((Number(MINUTES) * 60_000) / Number(STEP_MS));
const PREFIX = `soak-${Date.now()}-`;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const client = createHarbor({ connectionString: DATABASE_URL, name: "soak-client" });
await client.pool.query("CREATE TABLE IF NOT EXISTS test_danger (session_id text, text text)");
await client.start();

const servers: { name: string; child: ChildProcess }[] = [];
let count = 0;
const boot = async (chat: boolean) => {
	const name = `${chat ? "chat" : "task"}${++count}`;
	const env = { ...process.env, NAME: name, PREFIX, IDLE_MS: "2000", DRAIN_MS: String(Number(STEP_MS) * 4 + 5000), ...(chat ? { CHAT: "1" } : { MAX_SESSIONS: "4" }) };
	const child = spawn(process.execPath, [fileURLToPath(new URL("../test/task-server.ts", import.meta.url))], { env, stdio: ["ignore", "pipe", "inherit"] });
	await new Promise((resolve) => child.stdout?.once("data", resolve));
	if (!chat) servers.push({ name, child });
	return child;
};
const chatServer = await boot(true);
for (let i = 0; i < 3; i++) await boot(false);

const began = Date.now();
const chats = await Promise.all(
	Array.from({ length: Number(AGENTS) }, async (_, a) => {
		const chat = await client.sessions.create(`${PREFIX}chat`);
		// A call cut off by a kill rejects, and the script makes it again.
		await chat.ask(`work script let cut = 0; for (let i = 0; i < ${steps}; ) { try { await tools.slow({ text: "${STEP_MS} a${a} s" + i }); i++; } catch { cut++; } } text("finished ${steps} steps, cut " + cut);`);
		return chat;
	}),
);

let going = true;
let drained = 0;
let killed = 0;
const churn = (async () => {
	for (let n = 1; ; n++) {
		for (let waited = 0; going && waited < Number(CHURN_MS); waited += 200) await sleep(200);
		if (!going) return;
		const next = servers.shift() as (typeof servers)[number];
		await boot(false);
		const kill = n % Number(KILL_EVERY) === 0;
		const code = await new Promise((resolve) => {
			next.child.once("exit", resolve);
			next.child.kill(kill ? "SIGKILL" : "SIGTERM");
		});
		if (kill) killed++;
		else drained++;
		if (!kill && code !== 0) console.log(`${next.name} ended with ${code}`);
	}
})();
const times: number[] = [];
const chatting = (async () => {
	for (let n = 0; going; n++) {
		const at = Date.now();
		const answer = await (chats[n % chats.length] as (typeof chats)[number]).ask(`ping ${n}`);
		if (answer.status !== "done" || !answer.text.includes(`ping ${n}`)) console.log("wrong answer", answer);
		times.push(Date.now() - at);
		await sleep(500);
	}
})();

const answers = await Promise.all(
	chats.map(async (chat) => {
		const deadline = began + Number(MINUTES) * 60_000 * 2 + 120_000;
		while (Date.now() < deadline) {
			const found = (await chat.transcript()).map((line) => line.text ?? "").map((text) => text.match(/finished \d+ steps, cut \d+/)?.[0]).find((text) => text !== undefined);
			if (found !== undefined) return found;
			await sleep(1000);
		}
		return "NOT FINISHED";
	}),
);
const took = Date.now() - began;
going = false;
await Promise.all([churn, chatting]);
const ran = await client.pool.query<{ rows: string; steps: string }>("SELECT count(*) AS rows, count(DISTINCT d.text) AS steps FROM test_danger d JOIN ph_sessions s USING (session_id) WHERE s.agent = $1", [`${PREFIX}lead`]);
times.sort((a, b) => a - b);
const at = (share: number) => times[Math.min(times.length - 1, Math.floor(times.length * share))];
console.log(JSON.stringify({ minutes: +(took / 60_000).toFixed(1), agents: chats.length, stepsEach: steps, answers, stepsWanted: steps * chats.length, stepsDone: Number(ran.rows[0]?.steps), callsEnded: Number(ran.rows[0]?.rows), drained, killed, chat: { asked: times.length, medianMs: at(0.5), p95Ms: at(0.95), maxMs: times.at(-1) } }, null, 1));
for (const { child } of servers) child.kill("SIGKILL");
chatServer.kill("SIGKILL");
await client.stop();
