import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { registerStorageConformance } from "@earendil-works/pi-durable/testing";
import { afterAll, describe, expect, it } from "vitest";
import { PgStorage } from "../src/pg-storage.ts";
import { PgJournalStorage } from "../src/storage.ts";
import { closeTestPool, newSessionId, testPool } from "./helpers.ts";

afterAll(closeTestPool);

registerStorageConformance({ describe, expect, it }, "PgJournalStorage", async (use) => {
	const storage = await PgJournalStorage.open(await testPool(), newSessionId());
	try {
		await use(storage);
	} finally {
		await storage.close(BACKGROUND_CONTEXT).catch(() => {});
	}
});

registerStorageConformance({ describe, expect, it }, "PgStorage", async (use) => {
	const storage = await PgStorage.open(await testPool(), newSessionId());
	try {
		await use(storage);
	} finally {
		await storage.close(BACKGROUND_CONTEXT).catch(() => {});
	}
});
