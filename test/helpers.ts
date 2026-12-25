import { randomUUID } from "node:crypto";
import pg from "pg";
import { migrate } from "../src/storage.ts";

export const DATABASE_URL = process.env.PI_HARBOR_DATABASE_URL ?? "postgres://harbor:harbor@127.0.0.1:55450/harbor";

let pool: pg.Pool | undefined;

/** One pool for the test file, with the tables made. */
export async function testPool(): Promise<pg.Pool> {
	if (pool === undefined) {
		pool = new pg.Pool({ connectionString: DATABASE_URL });
		await migrate(pool);
	}
	return pool;
}

export async function closeTestPool(): Promise<void> {
	await pool?.end();
	pool = undefined;
}

export const newSessionId = (): string => `test-${randomUUID()}`;
