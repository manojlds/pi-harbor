# Example: a chat, with agents on Temporal workers

```sh
mise trust && mise install
mise run up      # Postgres, Temporal, a worker, the chat server
```

- **Chat:** http://localhost:4010
- **Temporal:** http://localhost:8234
- **Traces:** http://localhost:18588, an Aspire dashboard: open a trace to see a chat's message, the agents it started
  and each of their model requests and tool calls, on the server and on the workers, with what was said (`TRACE_CONTENT` in
  `mise.toml`)
- `pitchfork logs worker`, `mise run down`

It runs on a scripted model that costs nothing. For a real one, name it in `.env` as `provider/model`, with that provider's
API key, for example:

```sh
MODEL=anthropic/claude-sonnet-5-6
ANTHROPIC_API_KEY=...
```

| Provider | `MODEL` | Key |
| --- | --- | --- |
| Anthropic | `anthropic/claude-sonnet-5-6` | `ANTHROPIC_API_KEY` |
| OpenAI | `openai/gpt-5.4-mini` | `OPENAI_API_KEY` |
| Google | `google/gemini-3.8-flash` | `GEMINI_API_KEY` |
| OpenRouter | `openrouter/x-ai/grok-4.7` | `OPENROUTER_API_KEY` |
| A gateway that speaks OpenAI's API | `gateway/<its name for the model>` | `OPENAI_API_BASE`, `OPENAI_API_KEY`; see [`models.ts`](models.ts) for its headers and prices |

All providers of [Pi AI](https://github.com/earendil-works/pi/tree/main/packages/ai) work. A wrong name lists what there is.
Restart with `mise run down` and `mise run up`. Then start a new conversation: one keeps the model it was begun with.

Without Temporal, `pnpm run dev` runs everything in one process.

## The files

| File | What it is |
| --- | --- |
| [`agents.ts`](agents.ts) | **All agents, defined once.** `on: "workers"` marks those that run on workers |
| [`harbor.ts`](harbor.ts) | The database, the limits and those agents: what the server and the workers share |
| [`server.ts`](server.ts) | Runs the assistant, and gives the others to Temporal |
| [`worker.ts`](worker.ts) | Runs what Temporal gives it. It names no agent |
| [`wikipedia.ts`](wikipedia.ts) | A tool |
| [`models.ts`](models.ts) | The real model, and the scripted one |
| [`telemetry.ts`](telemetry.ts) | Starts OpenTelemetry, if `OTEL_EXPORTER_OTLP_ENDPOINT` is set: `mise` sets it to the dashboard |

## What happens

```
you ──▶ server.ts: assistant ──▶ Postgres ──▶ Temporal ──▶ worker.ts: researcher
                    ▲            (the task)   (a workflow)        │ asks, and stops working meanwhile
                    │                                             ├──▶ Postgres ──▶ Temporal ──▶ worker.ts: checker
                    └──────────────── Postgres ◀──────────────────┘
                                     (the report, as a message in your chat)
```

1. `Research Rotterdam, Singapore`: the assistant calls `delegate` twice, and its turn ends. You can go on chatting.
2. Each task is a row in Postgres. The server sees that it is for a worker and starts a workflow for it.
3. A worker runs the researcher. When that asks the checker, it is let go: no workflow, no worker, until the answer is there.
4. Its report arrives in your chat as a message, which the assistant answers.

## Agents the assistant makes up

`Make Poet to write four lines about harbors`: nobody defined a poet. The assistant calls `create_agent` with a name,
instructions, the tools it picked and the task. That is stored with the task, so any worker can run it:

```ts
// what such agents run on, and all they may be given
const specialist = dynamicAgent({ name: "specialist", models, model, tools: [wikipedia] });
harbor.defineAgent(specialist.name, specialist.definition, { on: "workers" });

// in the assistant's tools
createAgentTool(session, specialist, { background: "always" });
```

## Try

- Kill the worker while it is at work (`kill -9`) and watch another attempt go on in Temporal's page.
- Start a second one: `node example/worker.ts`.
- Cancel a workflow in Temporal's page: its agent stops, and the chat hears of it.
- Stop the worker (`pitchfork stop worker`), ask for research, and start it again.
