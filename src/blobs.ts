import { createHash } from "node:crypto";
import type { Pool } from "pg";

/** What `put` returns, and all a record needs to keep: the key names the content. */
export interface BlobRef {
	/** `sha256:<hex>` of the bytes. */
	readonly key: string;
	readonly size: number;
	readonly contentType: string | undefined;
}

/**
 * Immutable files every server can read: a source snapshot, an attachment, a tool's large result. Content-addressed,
 * so putting the same bytes twice stores them once and a tool that runs again after a crash gets the same key.
 */
export interface Blobs {
	put(bytes: Uint8Array | string, options?: { contentType?: string }): Promise<BlobRef>;
	get(key: string): Promise<{ bytes: Uint8Array; contentType: string | undefined } | undefined>;
	has(key: string): Promise<boolean>;
	delete(key: string): Promise<void>;
}

export const BLOBS_SCHEMA = `
CREATE TABLE IF NOT EXISTS pw_blobs (
	key text PRIMARY KEY,
	bytes bytea NOT NULL,
	content_type text,
	at timestamptz NOT NULL DEFAULT now()
);
`;

/**
 * Blobs in the harbor's own Postgres: nothing more to run. Right for files up to some tens of megabytes; larger
 * ones, or many gigabytes in total, belong in an object store behind the same interface.
 */
export function postgresBlobs(pool: Pool): Blobs {
	return {
		async put(content, options = {}) {
			const bytes = typeof content === "string" ? Buffer.from(content, "utf8") : Buffer.from(content);
			const key = `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
			await pool.query("INSERT INTO pw_blobs (key, bytes, content_type) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", [
				key,
				bytes,
				options.contentType ?? null,
			]);
			return { key, size: bytes.length, contentType: options.contentType };
		},
		async get(key) {
			const row = await pool.query<{ bytes: Buffer; content_type: string | null }>(
				"SELECT bytes, content_type FROM pw_blobs WHERE key = $1",
				[key],
			);
			const blob = row.rows[0];
			return blob === undefined ? undefined : { bytes: blob.bytes, contentType: blob.content_type ?? undefined };
		},
		async has(key) {
			return ((await pool.query("SELECT 1 FROM pw_blobs WHERE key = $1", [key])).rowCount ?? 0) > 0;
		},
		async delete(key) {
			await pool.query("DELETE FROM pw_blobs WHERE key = $1", [key]);
		},
	};
}
