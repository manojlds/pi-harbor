import { defineConfig } from "vitest/config";

// Most tests start servers of their own against the one Postgres, and several check how long something took.
// A worker per core has them wait on each other until those checks fail, so fewer run at once.
export default defineConfig({
	test: { maxWorkers: 4, testTimeout: 15_000 },
});
