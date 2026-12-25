import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { createRegistry, defineDoc, Harness } from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, it } from "vitest";
import { importSqlite, verifyImport } from "../src/import-sqlite.ts";
import { PgJournalStorage } from "../src/storage.ts";
import { closeTestPool, newSessionId, testPool } from "./helpers.ts";

const context = BACKGROUND_CONTEXT;
afterAll(closeTestPool);

const common = { version: 1, fork: "current", initial: () => ({ lines: [] as string[] }), checkpointWhen: (value: { lines: string[] }) => value.lines.length === 2 } as const;
const Latest = defineDoc<{ lines: string[] }>({ kind: "test.latest", scope: "conversation", history: "latest", ...common });
const Rewindable = defineDoc<{ lines: string[] }>({ kind: "test.rewindable", scope: "conversation", history: "rewindable", ...common });
const options = () => ({ models: createModels(), registry: createRegistry() });

describe("importSqlite", () => {
	it("copies a SQLite store into an empty session, which then continues from it", async () => {
		const pool = await testPool();
		const directory = await mkdtemp(join(tmpdir(), "pw-import-"));
		const file = join(directory, "store.sqlite");
		try {
			const sqlite = await openNodeSqliteStorage(file);
			const before = await Harness.open(sqlite, options(), context);
			const root = await before.root(context);
			for (const text of ["one", "two", "three"]) {
				await root.commit(async (tx) => {
					await tx.appendEntry(root.id, { kind: "test.note", data: { text } });
					(await tx.doc(Latest, root.id)).lines.push(text);
					(await tx.doc(Rewindable, root.id)).lines.push(text);
				}, context);
			}
			const last = (await root.entries({ order: "descending" }, 1, undefined, context)).items[0]!;
			const fork = await root.fork(last.id, { ownership: { kind: "ownerless" } }, context);
			await fork.commit((tx) => tx.appendEntry(fork.id, { kind: "test.note", data: { text: "forked" } }), context);
			await before.close(context);

			const sessionId = newSessionId();
			const imported = await importSqlite(pool, sessionId, file);
			expect(imported.conversations).toBe(2);
			expect(await verifyImport(pool, sessionId, file)).toEqual([]);
			await expect(importSqlite(pool, sessionId, file)).rejects.toThrow(/already has a journal/);

			const after = await Harness.open(await PgJournalStorage.open(pool, sessionId), options(), context);
			const again = await after.root(context);
			expect(again.id).toBe(root.id);
			await again.commit(async (tx) => {
				await tx.appendEntry(again.id, { kind: "test.note", data: { text: "four" } });
				(await tx.doc(Rewindable, again.id)).lines.push("four");
			}, context);
			expect((await after.snapshot(Rewindable, again.id, context))?.lines).toEqual(["one", "two", "three", "four"]);
			const page = await again.entries({ order: "ascending" }, 100, undefined, context);
			expect(page.items.filter((entry) => entry.kind === "test.note").map((entry) => (entry.data as { text: string }).text)).toEqual(["one", "two", "three", "four"]);
			await after.close(context);
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
});
