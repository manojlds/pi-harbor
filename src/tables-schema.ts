/** The tables of `PgStorage`: a Pi Durable session as rows, every row under its session id. */
export const TABLES_SCHEMA = `
CREATE TABLE IF NOT EXISTS ph_meta (
	session_id text PRIMARY KEY,
	next_id bigint NOT NULL DEFAULT 2,
	next_seq bigint NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS ph_record_ids (
	session_id text NOT NULL,
	id bigint NOT NULL,
	record_type text NOT NULL,
	PRIMARY KEY (session_id, id)
);
CREATE TABLE IF NOT EXISTS ph_conversations (
	session_id text NOT NULL,
	id bigint NOT NULL,
	owner_conversation_id bigint,
	owner_task_id bigint,
	record text NOT NULL,
	PRIMARY KEY (session_id, id)
);
CREATE INDEX IF NOT EXISTS ph_conversations_owner_conversation ON ph_conversations (session_id, owner_conversation_id, id) WHERE owner_conversation_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS ph_conversations_owner_task ON ph_conversations (session_id, owner_task_id, id) WHERE owner_task_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS ph_entries (
	session_id text NOT NULL,
	id bigint NOT NULL,
	conversation_id bigint NOT NULL,
	head bigint,
	commit_seq bigint NOT NULL,
	record text NOT NULL,
	PRIMARY KEY (session_id, id)
);
CREATE INDEX IF NOT EXISTS ph_entries_conversation ON ph_entries (session_id, conversation_id, id DESC);
CREATE INDEX IF NOT EXISTS ph_entries_heads ON ph_entries (session_id, conversation_id, id DESC) WHERE head IS NOT NULL;
CREATE TABLE IF NOT EXISTS ph_tasks (
	session_id text NOT NULL,
	id bigint NOT NULL,
	conversation_id bigint NOT NULL,
	kind text NOT NULL,
	status text NOT NULL,
	abort_requested boolean NOT NULL,
	background boolean NOT NULL,
	record text NOT NULL,
	PRIMARY KEY (session_id, id)
);
CREATE INDEX IF NOT EXISTS ph_tasks_status ON ph_tasks (session_id, status, id);
CREATE INDEX IF NOT EXISTS ph_tasks_conversation ON ph_tasks (session_id, conversation_id, id);
CREATE INDEX IF NOT EXISTS ph_tasks_kind ON ph_tasks (session_id, kind, id);
CREATE INDEX IF NOT EXISTS ph_tasks_abort ON ph_tasks (session_id, id) WHERE abort_requested;
CREATE INDEX IF NOT EXISTS ph_tasks_background ON ph_tasks (session_id, id) WHERE background;
CREATE TABLE IF NOT EXISTS ph_submissions (
	session_id text NOT NULL,
	id bigint NOT NULL,
	conversation_id bigint NOT NULL,
	request_id text,
	status text NOT NULL,
	record text NOT NULL,
	PRIMARY KEY (session_id, id)
);
CREATE INDEX IF NOT EXISTS ph_submissions_request ON ph_submissions (session_id, conversation_id, request_id);
CREATE INDEX IF NOT EXISTS ph_submissions_conversation ON ph_submissions (session_id, conversation_id, id);
CREATE INDEX IF NOT EXISTS ph_submissions_status ON ph_submissions (session_id, status, id);
CREATE TABLE IF NOT EXISTS ph_documents (
	session_id text NOT NULL,
	id bigint NOT NULL,
	kind text NOT NULL,
	family smallint NOT NULL,
	key_value text NOT NULL,
	scope_kind text NOT NULL,
	owner_id bigint NOT NULL,
	created_at bigint NOT NULL,
	retired_at bigint,
	record text NOT NULL,
	PRIMARY KEY (session_id, id)
);
CREATE INDEX IF NOT EXISTS ph_documents_address ON ph_documents (session_id, kind, scope_kind, owner_id, family, key_value, created_at DESC);
CREATE INDEX IF NOT EXISTS ph_documents_scope ON ph_documents (session_id, scope_kind, owner_id, id);
CREATE TABLE IF NOT EXISTS ph_revisions (
	session_id text NOT NULL,
	document_id bigint NOT NULL,
	seq bigint NOT NULL,
	kind text NOT NULL,
	version integer NOT NULL,
	content text NOT NULL,
	PRIMARY KEY (session_id, document_id, seq)
);
CREATE INDEX IF NOT EXISTS ph_revisions_base ON ph_revisions (session_id, document_id, seq DESC) WHERE kind = 'base';
`;
