# pi-harbor

A library for running [Pi Durable](https://github.com/earendil-works/pi/tree/main/packages/durable) agents as
sessions in one Postgres, on any number of servers. A session is one piece of agent work (a thread, a task
attempt); whichever server is up runs it, and another continues it if that server dies.

It has chats over HTTP with your own sign-in, agents that hand work to other agents, workflows the model writes, questions
and approvals that wait for days, and agents served over MCP.

**Status:** young, before 1.0. The tests kill servers, cut database connections and redeploy under load, but it has not
yet had long use in production, and until 1.0 any
version may change the API and the tables, without a way to bring old data along.

```ts
import { createHarbor } from "pi-harbor";

const harbor = createHarbor({ connectionString, name: "server-1" });
harbor.defineAgent("extractor", { models, registry, model, actions: { summary: ({ root }) => ... } });
await harbor.start();

const session = await harbor.sessions.create("extractor", { id: taskId }); // making it twice is harmless
await session.send("extract the rates", { requestId });                    // from any server
const summary = await session.call("summary");                             // runs where the session is
const stop = await session.follow((event) => ...);                         // snapshot, then every change
const entries = await session.entries();                                   // the conversation as stored: messages whole, with tool calls
const answer = await session.ask("is source 12 in force?", { requestId }); // input and its answer, e.g. from a tool
await harbor.schedules.set("daily", { agent: "extractor", content: "refresh", cron: "0 6 * * *" });

// A working folder that follows the session, and files every server can read.
const sandboxes = dockerSandboxes({ image: "debian:stable-slim" });
harbor.defineAgent("coder", (session) => {
	const sandbox = sandboxes.open(session.id);
	return { models, registry, model, env: () => sandbox.env(), dispose: (why) => (why === "idle" ? sandbox.rest() : sandbox.close()) };
});
const ref = await harbor.blobs.put(pdfBytes, { contentType: "application/pdf" }); // { key: "sha256:...", size }

// The app's own tables and the session, changed in one transaction, from inside a tool.
harbor.defineAgent("worker", (session) => ({
	...,
	registry: registryWith(defineTool({
		name: "finish", ...,
		execute: async (args, api) => {
			await session.transact(api, {
				key: `finish:${api.callId}`, // a rerun after a crash finds it landed and does not repeat it
				run: (sql) => sql.query("UPDATE cards SET status = 'done' WHERE id = $1", [args.card]),
			});
			...
		},
	})),
}));
```

The example, unless told otherwise, and the tests use a scripted model (pi-ai's faux provider), so nothing here makes a paid call.

## Install

```sh
npm install pi-harbor
```

Node 24 or newer, and a Postgres. The Pi packages come with it, at the version it is built on (npm 7+ and pnpm install
peer dependencies by themselves). Import them through pi-harbor, and there is nothing else to install or keep in step:

```ts
import { createHarbor } from "pi-harbor";
import { createRegistry, defineTool } from "pi-harbor/durable";   // Pi Durable
import { builtinModels } from "pi-harbor/ai/providers";           // Pi AI
import { obj, str } from "pi-harbor/schema";
```

An agent needs a model. `builtinModels()` has all providers, each with its usual key from the environment
(`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`, `OPENROUTER_API_KEY`, ...):

```ts
const models = builtinModels();
harbor.defineAgent("assistant", {
	models,
	model: { provider: "anthropic", modelId: "claude-sonnet-5-6" }, // or { provider: "openai", modelId: "gpt-5.4-mini" }
	registry: createRegistry(),                                     // its tools
	instructions: "You are a helpful assistant.",
});
```

`createModels()` from `pi-harbor/ai/models` starts empty, for providers and keys of your own. For a service that speaks
OpenAI's chat completions, such as a gateway in front of several providers, `createProvider` from there takes
`openAICompletionsApi()` from `pi-harbor/ai/openai-completions` ([`example/models.ts`](example/models.ts) has one).

If your app imports `@earendil-works/...` packages itself, add those to its own dependencies at exactly the version
pi-harbor names in its `peerDependencies`: both must load the same copy of Pi Durable, or no turn runs.

## Try your agents

```ts
// agents.ts
import type { Harbor } from "pi-harbor";

export default (harbor: Harbor) => {
	harbor.defineAgent("assistant", { models, registry, model });
};
export const examples = ["What can you do?"]; // optional: messages to begin with
```

```sh
DATABASE_URL=postgres://... npx pi-harbor dev agents.ts   # http://localhost:4000
```

A page to chat with them: answers as they are written, agents at work in the background, questions and approvals, and what
each agent cost and how full its context is. `pi-harbor --help` has the options. `startDevServer(harbor)` from
`pi-harbor/dev` does the same from code.

It is for development: it has no sign-in and listens on this machine only. Give it a database of its own. On that of a
running app it would also work on the app's sessions of agents with the same names. For users, build your page on
[the chat endpoint](#chats-over-http). `pnpm run dev` in this repository runs it with the agents of
[`example/agents.ts`](example/agents.ts), and [`example/`](example/README.md) is a whole app: a chat server, and agents on
Temporal workers.

## Run

```sh
pnpm install --ignore-scripts
pnpm run db:up                         # a throwaway Postgres on 127.0.0.1:55450, data in memory
pnpm test

PORT=4001 NAME=a node test/demo-server.ts &  # as many servers as you like
PORT=4002 NAME=b node test/demo-server.ts &
curl -X POST localhost:4001/sessions/s1/messages -d '{"content":"wait 20","requestId":"r1"}'
curl localhost:4002/sessions/s1        # transcript and owner, from any server
curl -N localhost:4002/sessions/s1/stream   # the same live, as server-sent events
curl -X POST localhost:4002/sessions/s1/actions/note -d '{"input":{"text":"hi"},"requestId":"n1"}'
```

`TOKENS_PER_SECOND=40 PROGRESS_MS=100` on a server makes the scripted model stream (`say 150`) and commits its
partial answer every 100 ms, which is how finely a stream shows it (Durable's default is 1 s).

## How it works

- **`src/pg-storage.ts`** `PgStorage`: a Pi Durable `Storage` in Postgres tables. A session's conversations,
  entries, tasks, submissions, documents and document revisions are rows under its session id
  (`src/tables-schema.ts`), read with queries: nothing of a session is held in memory, and opening one costs a
  single row read however long its history. A commit is one transaction that checks its batches against the stored
  state and writes them, a statement per table. It follows Pi Durable's own SQLite storage table for table and
  passes its storage conformance suite. One writer at a time is enforced: a commit is refused if another process
  committed since, and by the epoch of the claim the storage was opened under. A refused commit throws
  `StorageFenced`, which fails that Harness.
- **`src/harbor.ts`** `Harbor`: the API above. `send` and `call` store a row in `ph_calls` and announce it; `call`
  waits for the result's announcement.
- **Effects** (`session.transact`, `PgStorage.transact`): the app's writes run in a transaction that is left
  open; the Session commit that follows carries a `ph.effect` entry, and the storage writes that commit in the
  same transaction and commits it. `ph_effects` remembers each key.
- **`src/sandbox.ts`** `dockerSandboxes`: one Docker container per session, made at its first tool call and kept
  across turns and servers. Tools reach it through `@earendil-works/pi-env`'s daemon, started with `docker exec`,
  as a Pi Durable `ExecutionEnv`. `Sandboxes` is the interface another sandbox service would implement.
- **`src/blobs.ts`** `postgresBlobs`: immutable, content-addressed files in the harbor's Postgres, behind the
  `Blobs` interface an object store would implement.
- **`src/schedules.ts`**: due schedules are turned into inputs in one transaction with their rows locked, so each
  due time is delivered once whichever servers look.
- **`src/host.ts`** `SessionHost`: one per server. Every `pollMs` it renews its claims in `ph_sessions`, claims
  sessions of its agents that have work (a run, a due sleep, a call) and no live owner, runs the calls stored for
  the sessions it holds, and lets idle sessions go. A server that dies stops renewing; another claims its sessions
  after `leaseMs`. Actions run at least once.
- **`src/feed.ts`** `JournalFeed`: live sessions for a server's clients, whichever server runs them. Every commit
  is announced with `NOTIFY`; the feed reads a followed session's tables and sends a snapshot, then one event per
  commit that added entries, with the `pi.live` document (the answer being generated, the running tools) when it
  changed. It keeps nothing of the session but the seq its clients were told up to.
- **`src/telemetry.ts`**, **`src/otel.ts`**: a call and a task are stored with the trace they go on in; the server that takes
  one up starts its spans under it. `otelTelemetry` is Pi's telemetry contract on OpenTelemetry's API.
- **`src/tasks.ts`**: tasks are rows of `ph_work`. Ending one and storing the call that wakes who waits (`ph.signal`)
  are one statement; the server holding that session, or the next to claim it, delivers it to the sleeping tool call.
- **`test/demo-server.ts`**: an HTTP server on the API. **`test/demo-agent.ts`**: a scripted model, a slow `wait` tool, and
  two actions.

## What the tests show (pi-durable 1.11.0, Postgres 17)

- The storage passes Pi Durable's storage conformance suite (32 cases).
- A session reopens as it was left; the second of two writers is refused; an old owner is refused once the session
  is claimed again, even before the new owner wrote.
- Two server processes: `kill -9` of the one running a 20-tick tool call after tick 4. The other continues from
  tick 5 about one lease later, unprompted, and every tick is in the transcript exactly once.
- An input posted to the server that does not hold a session is answered by the one that does; a repeated
  `requestId` is admitted once.
- An action called on either server runs on the one that holds the session; a repeated `requestId` gets the first
  result without running again; a throwing or unknown action fails the call, not the session.
- A client streaming from one server watches an answer generated on the other. That server is killed mid-answer:
  the same stream goes on, shows the interrupted answer kept as an entry, the second attempt from its start, and the
  whole answer. A client connecting afterwards starts from the full transcript.
- Open cost (`bench/open.ts`, 1 KB commits): 10,000 commits open in about 90 ms, 50,000 in about 340 ms. Snapshots
  were not needed for that.
- A tool in one session asks another session and gets its answer; a repeat with the same `requestId` gets that
  answer without a second input.
- Schedules with two servers looking: each due time makes one input, to one session or to a new session per run;
  setting an unchanged schedule again keeps its due time; a removed one stops.
- Durable's own `bash` tool in a sandbox: a file written under one server is read and appended to under the next
  server, and another session's sandbox does not have it.
- A blob put through one server is read through the other; the same bytes get the same key.
- Effects: a tool moves a row of an app table and its session records it, together; the same key again is not run
  again; a failing app write changes nothing and the session goes on; a server that lost the session has its app
  write rolled back with its refused commit.
- Turns: an input sent on a transaction that rolls back never existed; each input runs with its own model and tools;
  an abort stops a hanging tool and the next input runs; a watch shows a helper's conversation.

- Tasks: an agent hands work to two others in one turn and gets both answers. Every server is `kill -9`ed while a tree
  of agents waits for two approvals and a question; those are answered with no server up, and a new server finishes the
  tree with each approved call run once. Twelve such trees finish with every answer once while their server is killed
  four times. A session that waits is let go and not claimed again until something wakes it.

- Chats over real HTTP on servers that run no agents: streaming, stopping, background work, approvals, other users kept
  out, signing out while following, a web server gone while an answer is written, and messages sent twice taken once.
- A server with `maxSessions` never holds more; stopping one with `drainMs` cuts off no call and none runs twice; a workflow
  started from a chat runs on the task servers alone while the chat answers.
- 120 sessions deleted while they and the agents they started are at work: no error, no deadlock, nothing left behind.
- A server whose Postgres connections are cut again and again lives on, and its work finishes. A call that ends while
  the server is reading which calls wait is not run a second time.
- Limits of workflow scripts: endless loops are stopped and their session goes on; waiting longer than that limit for an
  agent or a tool does not count.
- Workflow scripts: agents run side by side and in turn within their limits; a script whose servers are killed four times
  over finishes with every agent run once; stopping its session stops them, and queued ones never start.
- MCP, with the SDK's own client: a task is started through one server and its answer read from another; a question from
  an agent two levels down is answered; another user cannot see, answer or cancel it; clients without Tasks, on both
  protocol versions, get answers, or an id to ask with.

## Tasks: other agents, approvals, outside work

A task is work a tool call waits for without holding anything: its session is let go, survives restarts, and any
server continues it once the task ends.

```ts
import { approvals, delegateTool } from "pi-harbor";

harbor.defineAgent("lead", (session) => {
	const registry = createRegistry();
	registry.install(defineExtension({ name: "lead", tools: [
		// The model hands work to another agent. `background` lets it go on; the answer then arrives as a message.
		delegateTool(session, { agents: { researcher: "Finds and checks facts" }, background: true }),
	] }));
	// Calls of these tools wait until someone allows them.
	registry.install(approvals(session, { needs: ({ name }) => name === "deploy" && "this changes production" }));
	return { models, registry, model };
});

// On any server, for a page or an API:
const open = await harbor.tasks.list({ under: sessionId, status: "working" }); // also what its agents wait for, however deep
await harbor.tasks.approve(open[0].id, { by: "manoj" });                       // or deny(id, { reason })
```

A tool of your own starts tasks, of any number and kind, with `session.tasks.run`:

```ts
execute: async (args, api, context) => {
	const ran = await session.tasks.run(api, {
		facts: { agent: "researcher", content: args.topic },
		budget: { kind: "question", data: { text: "What may it cost?" } }, // ends with harbor.tasks.complete(id, value)
	}, context, { timeoutMs: 86_400_000 });
	if (ran.park) return ran.park; // execute runs again when they have ended
	const { facts, budget } = ran.outcomes; // { status: "done", text, value } | { status: "failed" | "cancelled", reason }
```

- The tool must be `replay: "safe"`, and what it does before `run` must be safe to repeat.
- An agent's task runs in a session of its own whose id is the task's, so `sessions.get(task.id).follow()` shows it.
  With `session: <an earlier task's runsIn>` it goes on in that one instead, after what is already asked there.
  Cancelling a task that is running also drops the follow-ups queued behind it; cancelling a queued one drops only it.
- An agent that is busy when background tasks end hears of all of them at once, at its next step. Stopping it does not lose
  them: they come with its next input.
- Stopping a session cancels what it waits for, and so on down; background tasks go on. Deleting it deletes theirs.
- `harbor.tasks.start(...)` starts one from outside a session, and `wait(id)` waits for its end.
- Tasks nest at most 10 deep. Without a `group` there is no limit on how many run at once.
- A task whose agent no running server defines waits until one does.
- An agent that is itself a task should not leave background tasks: its answer is given when its own run ends, and
  what arrives later goes to its session only.
- pi-harbor does not check who approves or completes: the app must, before it calls.

## Agents the model makes up

```ts
import { createAgentTool, dynamicAgent } from "pi-harbor";

// Once: what such agents run on, and which tools they may be given.
const specialist = dynamicAgent({ name: "specialist", models, model, tools: [search, readPage], maxTurns: 20 });
harbor.defineAgent(specialist.name, specialist.definition, { on: "workers" });

// In the tools of an agent that may make some up:
createAgentTool(session, specialist, { background: "always" });
```

- The model writes a name, instructions and a task, and picks from `tools`. That is stored with the task as data, so any
  server or worker that defines `specialist` runs it: nothing is deployed for a new one.
- It gets only the tools that were picked, and cannot make up others. `instructions` on `dynamicAgent` are told to all of
  them first, and `extensions` can hold calls back for approval.
- `workflows(session, { agents, dynamic: specialist })` lets scripts do it: `tools.run_agent({ instructions, tools, task })`.
- One lives for its task. To use the same again, the model describes it again.

## Workflows the model writes

With `workflows` from `pi-harbor/workflows` an agent handles work of several parts by writing a script: which agents to
run, side by side or one after another, and what to make of their answers.

```ts
import { workflows } from "pi-harbor/workflows";

harbor.defineAgent("lead", (session) => {
	const registry = createRegistry();
	registry.install(workflows(session, { agents: { researcher: "Finds and checks facts" }, maxRuns: 200, atOnce: 8 }));
	return { models, registry, model };
});
```

A script the model might write:

```js
const facts = await Promise.all(cities.map((city) => tools.run_agent({ agent: "researcher", task: `Population of ${city}?` })));
const unit = await tools.ask_user({ question: "In thousands or millions?" });
text(await tools.run_agent({ agent: "researcher", task: `Make a table in ${unit} of: ${facts.join("; ")}` }));
```

- It is Pi Durable's code mode: scripts run in a sandbox without network or files, reach only the agent's own tools,
  and go on where they were after a restart. While one waits, nothing runs for it and its session is let go.
- Waiting has no time limit. Only a script that computes for a minute without waiting for anything is stopped, as an
  endless loop (`computeMs`). `timeoutMs` limits each agent run, if you want that.
- `maxRuns` is how many agents one script may start, `atOnce` how many run together; the others wait their turn, shown
  as `queued` by `harbor.tasks.list()`. Your own tools can use the same limits: `session.tasks.run(api, tasks, context, { group })`.
- Agents a script no longer waits for when it ends are cancelled. `approvals` holds a script's calls as it does others.
- `questionTool(session)` from `pi-harbor` is the `ask_user` tool by itself.
- The limits are per script, not per session or harbor: an agent may write another script. Limit its turns with `maxTurns`.
- An agent run returns text, not checked data. A script a restart finds after pi-harbor's Pi packages changed fails
  rather than going on differently, so let scripts end before an upgrade if that matters.

## Chat servers and task servers

Long work can have servers of its own, on the same Postgres. Define the agents once, for all of them:

```ts
// harbor.ts, used by every process
export function openHarbor(name: string) {
	const harbor = createHarbor({ connectionString, name, maxSessions: 10 });
	harbor.defineAgent("chat", (session) => ({ ... }));  // with delegateTool(session, { agents: { lead: "..." }, background: "always" })
	harbor.defineAgent("lead", (session) => ({ ... }), { on: "workers" });
	harbor.defineAgent("researcher", (session) => ({ ... }), { on: "workers" });
	return harbor;
}

// chat servers: small, always up
await openHarbor("chat-1").start({ only: "server" });

// task servers: as many as there is work
const harbor = openHarbor("task-1");
await harbor.start({ only: "workers" });
process.once("SIGTERM", () => void harbor.stop({ drainMs: 600_000 }).then(() => process.exit(0)));
```

`start()` alone runs them all, for development or one server.

- Give `workflows` to an agent of the task servers, not to the chat agent: a script runs in the session of the agent that
  wrote it, and keeps that agent's turn open until it ends.
- With `background: "always"` the chat's turn ends as soon as the work is handed over. No chat server holds anything for
  it, the user can go on chatting, and the answer arrives as a message.
- To keep one user from taking every place, see [How many at once](#how-many-at-once).
- `maxSessions` is how many sessions a server works on at once. The rest wait, the oldest first. A session that waits for
  its agents or for people gives its place up when others need it.
- `stop({ drainMs })` takes no more sessions, holds new model requests and tool calls back, lets those under way end, and
  hands each session over. Give the process at least that long before it is killed. A tool call that takes longer is cut off.
- `harbor.sessions.load()` says per agent how many sessions wait, for how long, and how many run: what to scale by.
- A session cut off by crashes five times in the same step fails (Pi Durable's `restartLimit`); a drained stop does not count.
- `scripts/soak.ts` tries it: long agents while task servers are redeployed and killed and chats are timed.

## Temporal workers

If you run [Temporal](https://temporal.io), its workers can take the place of task servers. Your code stays the same: agents,
tools, chats, approvals and limits work as before.

```sh
npm install @temporalio/client @temporalio/worker @temporalio/workflow @temporalio/activity
```

```ts
// server.ts
import { startTemporalDispatcher } from "pi-harbor/temporal";
const harbor = openHarbor("chat-1");
const dispatcher = startTemporalDispatcher(harbor, { client, taskQueue: "agents" }); // those `on: "workers"` go to Temporal
await harbor.start();

// worker.ts: names no agent, they come with the harbor
import { createTemporalWorker } from "pi-harbor/temporal/worker";
const worker = await createTemporalWorker(openHarbor("worker-1"), { connection, taskQueue: "agents" }); // starts the harbor
await worker.run(); // until SIGTERM
```

`openHarbor` is [the same as above](#chat-servers-and-task-servers). [`example/`](example/README.md) has all of it to run.

- **Temporal decides where and when** a session runs, sees that a worker died and tries again. **Postgres keeps the session**
  as always: Temporal gets its id, the agent's name and the id of its [trace](#traces), nothing anyone said. A run that moves goes on at the step it was at.
- Each piece of work is one workflow, `pi-harbor:<session id>`, with one activity. An agent that waits for others or for
  people has no workflow meanwhile, and gets another when it goes on.
- **Cancelling** a workflow in Temporal stops the agent. Terminating it does not: its session still has work, and gets
  another workflow.
- A worker told to stop hands its sessions over between two steps, within `drainMs`. A killed one is noticed after
  `heartbeatMs` (15 s).
- If Temporal is down, work waits in Postgres. Start the dispatcher on every server that is always up: a session has one
  workflow at a time however many there are.
- Scale the workers by the backlog of the task queue. `atOnce` and `spending` hold here too: give the workers and the
  servers the same.

Without Temporal, [task servers](#chat-servers-and-task-servers) do the same with Postgres alone. Choose Temporal if you have it
already, or want its UI, its worker scaling and one place for this and your other workflows. For a scheduler of your own there
are `harbor.start({ only: "asked" })`, `harbor.waiting()` and `harbor.run()`.

## How many at once

```ts
createHarbor({ connectionString, name, atOnce: {
	perUser: 5,   // or (user) => number, undefined for none
	total: 100,
} });
```

- It is for agents at work on tasks: what `delegateTool`, `workflows`, `tasks.start()` and MCP clients start. More wait their
  turn (`queued` on the task, "waiting to start" in a chat). Chats are always answered.
- An agent that waits for agents it started, or for people, does not count. Otherwise agents that wait could take every
  place, and those they wait for would never start. When it goes on it counts again, so there can be a few more for a while.
- Under `total` users take turns: whoever has the fewest at work is next. Of one user's, what helps work already begun goes first.
- **Users** are as for [spending limits](#spending-limits). Tasks for nobody count only towards `total`.
- Every server may start what waits, by its own `atOnce`, so give all servers the same, also those that only serve chats. One
  without it starts everything.
- `maxSessions` protects one server; this shares all of them. `sessions.load()` leaves out what waits here: more servers
  would not start it.

## Chats over HTTP

`createChatEndpoint` from `pi-harbor/chat` serves agents as chats, to your own page or app. You say who a request is from;
the rest is there: a user's chats, the answer as it is written, stopping it, background work, and what that work asks.

```ts
import { createChatEndpoint } from "pi-harbor/chat";

const chat = createChatEndpoint(harbor, {
	user: async (request) => {                       // your sign-in: a cookie, a token
		const account = await accountOf(request.headers.get("cookie"));
		return account && { id: account.id };        // nothing: 401
	},
	agents: { assistant: "chat" },                   // the name users see, and the agent's in the harbor
});
createServer(chat.node);                             // or chat.fetch(request) in any framework
```

```ts
import { createChatClient } from "pi-harbor/chat/client";    // in the browser, no dependencies

const client = createChatClient({ url: "/chats" });
const { id } = await client.create({ content: "Compare these three suppliers" });
const stop = client.follow(id, (state) => render(state));   // messages, writing, running, tasks, busy: whole, at every change
await client.send(id, "And their prices");
```

- **Users.** The hook is asked for every request, and at least every 10 minutes (`maxStreamMs`) for an open stream. A chat
  is its user's alone: to anyone else it does not exist (404). The agent's `onInput` gets the user as `data.user`.
- **Sending** resolves once the message is stored. A send whose answer was lost is tried again and taken once.
- **Following** goes on whichever server runs the agent, and connects again by itself. Only what changed is sent.
- **Background work** (`delegateTool` with `background`) is in `state.tasks`. How it ended arrives as a message of role
  `task`, which nobody typed. `client.cancel()` stops it; `client.stop()` stops only the answer.
- **Questions and approvals** of any agent under the chat have `ask` in `state.tasks`: `client.answer()`, `client.decide()`.
  By default the chat's user may give both. **If someone else must approve what an agent does, say so with `mayAnswer`.**
- **What users see** is their messages, the agent's text, the names of its tools and the labels of its tasks. Tool results,
  thinking and the model's error texts stay on the server. `show` changes or leaves out a message.
- **Other sites** cannot act for a signed-in user: requests that change something must be JSON, and no CORS is answered.
  Limit how often a user may send in front of it: it does not.

## Cost and context

```ts
const used = await harbor.sessions.get(id).usage();
used.cost;            // US dollars: the session and every agent under it
used.reported;        // what the providers said they billed, or null if none said
used.estimated;       // by the models' list prices alone
used.tokens;          // { input, output, cacheRead, cacheWrite, total }
used.agents[0];       // the session itself: { sessionId, agent, label, model, context: { tokens, window }, cost, tokens, models, tools }
used.agents.slice(1); // the agents under it, with their parent and status
```

- It is read from the tables: on any server, also one that runs none of these agents, and long after they ended.
- **Cost** is, for each request, what the provider said it billed if it said so, otherwise the model's list price, and 0
  for a model without a price. It is what [spending limits](#spending-limits) count. A request counts once it has ended,
  also if it failed or was stopped. Deleting a session deletes its usage; what it spent still counts towards the limits.
- **Reported and estimated** are the two kept apart, and never added. `reported` is the sum of what was said to be
  billed, and `null` when nothing was said: not known, which is not free. `estimated` is the list price of every request,
  whatever was billed, so it prices history the same way when a provider starts or stops saying. Each agent, and each
  model in `models`, has both.
- **Who says what it billed.** Pi AI reads it for OpenRouter. For another service, such as a gateway of your own, say
  where it is with `createHarbor({ reportedCost })`: `headers(headers, model)` for a response header, `event(event, model)`
  for an event of the stream as the provider sent it (the OpenAI and Anthropic APIs, among others, pass them on). Each
  returns US dollars or undefined, and the last one found is the request's.

  ```ts
  createHarbor({ ..., reportedCost: { event: (event) => (event as { usage?: { cost?: number } }).usage?.cost } });
  ```

  What was said is stored when the answer arrives, a moment before the answer itself: a server that dies in between
  leaves it counted in `reported` and the request, which runs again, not yet in `cost`.
- **Context** is what the latest answer left in it. After a compaction it is not known until the next answer.
- `createChatEndpoint({ usage: true })` puts it in `state.usage` for the chat's user, updated as agents work. Off by
  default: it shows users what you pay.

## Spending limits

```ts
harbor.defineAgent("assistant", { models, registry, model, maxCost: 0.5 }); // US dollars per session, with all agents under it

createHarbor({ connectionString, name, spending: {
	perUser: { usd: 5, days: 1 },          // or (user) => limit, undefined for none
	total: { usd: 200, days: 30 },
} });
await harbor.spent({ days: 1, user });   // what counts towards it
```

- Checked before every model request, also of agents under a session. Once a limit is reached requests are refused and the run
  ends `unanswered` with reason `spending_limit` (a chat's `state.failure`). Raise the limit, or wait, and the next message
  is answered.
- **It can go over**, by the requests under way when it is reached: several agents at work at once are several requests.
- **Users** are a chat's user, a task's `owner`, or `sessions.create(agent, { user })`. Agents under a session spend for its user.
- **Days** are UTC, and today counts as one: `days: 1` starts afresh at midnight UTC.
- Only what has a price counts: a model that costs 0 is never limited. Deleting a chat gives nothing back.
- Each server applies its own `spending` to the sessions it runs, so give all servers the same.

## Traces

```sh
npm install @opentelemetry/api @opentelemetry/sdk-node
```

```ts
import { NodeSDK } from "@opentelemetry/sdk-node";
import { otelTelemetry } from "pi-harbor/otel";

new NodeSDK({ serviceName: "chat" }).start();   // sends where OTEL_EXPORTER_OTLP_ENDPOINT says: any collector that takes OTLP
createHarbor({ connectionString, name, telemetry: otelTelemetry() });
```

- **One trace per piece of work**, across sessions and servers: the request that sent a message, the run it started, the
  agents that run handed work to, however deep, and the report of a background task's end. What stores an input or a task
  keeps its trace with the row (`traceparent`, in `ph_calls.trace` and `ph_work.trace`), and whichever server or worker
  takes it up goes on from there. The spans themselves go to your collector, never to Postgres.
- **The spans** are pi-harbor's `pi.harbor.call` (a stored input, task or action taken up) and `pi.harbor.settled` (how a run
  ended), Pi Durable's `pi.durable.submit` and `pi.durable.phase` (each model turn and tool call), and Pi AI's `pi.ai.request`
  (tokens, cost, model). They hold ids and names, never what was said: the ids point into the transcript.
- **Metrics** go the same way, with `OTEL_METRICS_EXPORTER=otlp`: how long steps take and how many tasks are live.
- **Your own spans.** While a tool runs, its span is OpenTelemetry's active span, so a database query or HTTP request that
  other instrumentation records there is under it. A `send()` made inside a span, such as a web framework's request span,
  goes on in that span's trace.
- Give every server and worker a `telemetry`. One without it records nothing of its own, and the agents it starts begin
  traces of their own.
- `pi-harbor/otel` needs only `@opentelemetry/api`; without an SDK it records nothing. For another backend, `telemetry` takes
  any Pi `TelemetryContext` (`pi-harbor/telemetry`).
- **To look at them here:** `mise run up` starts an [Aspire dashboard](https://aspire.dev/dashboard/) at
  http://localhost:18588 and points the example at it ([`example/telemetry.ts`](example/telemetry.ts)).
- **On Temporal workers** each attempt to run a session is a span too, `pi.harbor.temporal.activity`, in the same trace:
  the workflow and run id, the attempt, the queue, how long it waited for a worker and how it ended. A session taken over
  after its worker died shows as a second attempt. The trace's id travels in the workflow's input.
- Not covered: Temporal's own SDK spans (its interceptors) are not joined to these.

### What was said

```ts
createHarbor({ connectionString, name, telemetry: otelTelemetry(), traceContent: true }); // or { maxChars: 20_000 }
```

- Every model request is then a span of its own, `chat <model>`, with OpenTelemetry's GenAI attributes: `gen_ai.input.messages`
  (what the request adds to the conversation: the user's message, the results of tools, a changed prompt),
  `gen_ai.output.messages` (the answer, with its thinking and tool calls), the model, why it stopped and its tokens. Read in
  order, a trace's spans are the whole trajectory, of every agent in it. Pi AI's span of the request is under it.
- **Whoever can read your traces can then read your users' conversations.** It is off unless you turn it on; a server
  without it adds none, so it can be on for some agents' servers only.
- A text, a tool's arguments or a tool's result longer than `maxChars` (20,000) is cut, and says by how much. Images are
  named, not kept. Tool definitions are not recorded, only their names.
- **The trajectory is also in Postgres**, whole and without a collector: `session.transcript()`, `session.watch()` for every
  conversation of a session, and `harbor.tasks.list({ under })` for the agents it started, each a session of its own. The
  spans' ids (`pi.harbor.session.id`, Pi Durable's entry and task ids) point into it.

## Agents over MCP

`createMcpEndpoint` from `pi-harbor/mcp` serves agents of a harbor as MCP tools, over HTTP. It needs
`@modelcontextprotocol/server` 2.6 (`npm install @modelcontextprotocol/server`).

```ts
import { createMcpEndpoint } from "pi-harbor/mcp";

const mcp = createMcpEndpoint(harbor, {
	name: "acme", version: "1.0.0",
	agents: { research: { agent: "researcher", description: "Researches a topic and reports", data: (user) => ({ user }) } },
});
// In your HTTP server, with web-standard Request and Response. Verify the token first (the MCP SDK has helpers).
return mcp.fetch(request, { authInfo });
```

- **A client with the Tasks extension** gets a task at once. It polls it, may cancel it, and is asked, as a form, what
  the agent or any agent under it asks. The task is the harbor's: any server can answer for it, and a restart loses nothing.
- **Any other client**, also on the 2025 protocol, gets the answer if it comes within `waitMs` (40 s). Otherwise it is
  told to call `check_task` later. It answers questions with `answer_question`, and stops a task with `cancel_task`.
- **Users.** A request without `authInfo` gets 401 unless `allowAnonymous` is set. A task is its user's alone. Who the
  user is comes from the token's client and `extra.sub`; give `user` if your tokens say it otherwise.
- **Questions** are tasks of kind `question` whose `data` is `{ text }`; the answer is a string. **Approvals** cannot be
  given over MCP unless `mayAnswer` allows it, and then only through the client's form, never as a tool the calling
  model could use.
- **Follow-ups.** Each answer comes with a `conversation_id`. A call that passes it goes on in that conversation, which
  the agent remembers; without it a call begins a new one. A follow-up sent while the agent is busy waits its turn.
- Not covered: streaming the answer as it is
  written, push updates (`subscriptions/listen` for tasks), and agents of a harbor calling other MCP servers' agents.
  The SDK marks its Tasks support experimental.

## Scheduled actions

A schedule with `action: "<name>"` runs that action of the agent at each due time, with `content` (JSON text) as its
input, instead of sending `content` to the model: for scheduled work that is the app's own code, such as making a card.
The action's `requestId` is `schedule:<id>:<due time>`, for it to key what it does on.

## An app's own turns

What an app with its own tables needs to treat each of its threads as a session:

- **`session.send(content, { on: sql, data, requestId })`** stores the input on the caller's open transaction, so
  "the task is running" and the input that runs it are one write. `sessions.create(agent, { id, on: sql })` too.
- **`onInput(tx, { root, data, requestId })`** on the agent's definition runs in the commit that admits the input,
  once per input: set the run's model, effort and tools with Pi Durable's `configure(tx, root.id, ...)`. An error
  from it settles the input `unanswered` with reason `refused`.
- **`session.abort()`** stops the run, its tools, its child conversations and the inputs queued behind it.
- **`held.commit(api, (tx, also) => ...)`**, on what an agent's factory gets, is a commit of the session that carries
  the app's SQL: `also(run, stored)` runs in the same Postgres transaction. The transcript shows nothing of it.
- **`sessions.busy(agent)`** lists the sessions that have work: a run going on, or an input not settled yet.
- **`createHarbor({ sole: true })`** is for an app that runs one server: at `start()` it takes back what its earlier
  process left claimed at once, instead of a lease later.
- **`session.watch(listener)`** keeps every conversation of the session, child ones included, up to date: the newest
  100 entries whole and what is being generated. `follow()` stays the plain stream of the main one.

## When a run ends

`onSettled(context, outcome)` on an agent's definition is called on the server holding the session when the run of
an input sent with `send()` (or by a schedule) has ended: `{ status: "done", text }`, or
`{ status: "unanswered", reason, detail }` for a failed model request, an abort, a turn limit (`maxTurns` on the
definition) or a [spending limit](#spending-limits). `entry` on an answered outcome is the answer as the transcript has it. It is for what the app must do when work stops without the agent saying so, and runs at least once: the
input's row stays in `ph_calls` until it has returned, so a server that dies first leaves it to the next owner. A
transcript line of a failed model request ends in `[failed: <the provider's message>]`.

## Not covered

- **Stream granularity:** a stream shows what is committed, so partial text arrives in steps of the progress
  interval, not token by token, and each step carries the whole `pi.live` document.
- **Idle sessions with a sleep:** letting an idle session go and claiming it again when its sleep is due is written
  but has no test.
- **Effects** hold a database connection and the rows they touched from `run` until the commit, so `run` should
  be short; a second effect in a session waits for the pool like any query. Only Postgres writes are covered:
  a tool's call to another service is still at-least-once.
- **Sandboxes:** every server must reach the same Docker daemon, so this is one machine's worth; a container is
  stopped only if the agent's `dispose` calls `rest()` when its session goes idle, and removed only by
  `sessions.delete()` or `destroy()`; a lost daemon connection is not reopened; no resource limits unless given as
  `runArgs`. A command running when its server died is gone (its files are not).
- **Blobs** are whole values in Postgres: no streaming, no size limit enforced, nothing collects unused ones.
- **Takeover latency:** a dead server's sessions are found by polling, one lease after it died.
- **A server that stalls** (rather than dies) past its lease keeps running a tool until its next commit is refused,
  so a tool's side effects can happen on two servers. Durable's replay policy for tools applies as after a crash.
- **Long asks** are waited for in the asking server's memory (the ask itself is stored): a rerun after a crash
  finds it by request ID, but the asking tool holds its turn meanwhile. `session.tasks.run` does not.
- **Cron expressions** are parsed by `cron-parser`; only `everyMs` is tested.
- **Old calls:** finished action calls stay in `ph_calls`; nothing removes them yet.
- Real model calls, auth, load, schema migrations, upgrades under running sessions.

## Keeping a database over time

- **Schema.** `migrate()` (run by `harbor.start()`) brings a database to this code's schema: the steps are numbered
  in `src/storage.ts`, each runs once, and `ph_schema` records how far a database is. A database made by newer code
  is refused. A change to the tables is a new step; a shipped step is never edited.
- **Deleting a session.** `harbor.sessions.delete(id)` removes its history, calls, effects, claim and schedules in
  one transaction, then its sandbox when the harbor was given `sandboxes`. A server running it is refused at its
  next commit and lets it go.
- **Retention.** Answered calls and the keys of effects are removed after `keepMs` (default 30 days), by whichever
  server is up, hourly. Sessions themselves are kept until deleted.

## Moving a store in

`importSqlite(pool, sessionId, file)` from `pi-harbor/import-sqlite` copies a store made with Pi Durable's
`openNodeSqliteStorage` into an empty session, row for row, in one transaction, without writing the file.
`importJournal(pool, sessionId)` moves a session written by `PgJournalStorage`, the store pi-harbor had first (a
journal of commits replayed into memory at open, `src/storage.ts`), into the tables. `verifyImport` and
`verifyJournalImport` then read both sides through Pi Durable's storages and list every difference; an empty list
means nothing was lost.

## Releasing

A GitHub release publishes to npm (`.github/workflows/publish.yml`): set `version` in `package.json`, push, then
`gh release create v<version> --generate-notes`. The tests run first, and the tag must match the version. A
pre-release goes to the `next` tag. npm trusts the workflow file itself (trusted publishing), so there is no token.
