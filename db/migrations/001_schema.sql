-- PostgreSQL 16+; apply once using migration owner.
BEGIN;
CREATE SCHEMA stt;
REVOKE ALL ON SCHEMA stt FROM PUBLIC;
CREATE TYPE stt.task_status AS ENUM ('INIT','PENDING','COMPLETED','FAILED');
CREATE TABLE stt.task (
 id uuid PRIMARY KEY, idempotency_key uuid UNIQUE NOT NULL,
 client_id text NOT NULL, bucket text NOT NULL, file_path text NOT NULL CHECK(octet_length(file_path) BETWEEN 1 AND 1024),
 original_file_name text NOT NULL, source_size_bytes bigint NOT NULL CHECK(source_size_bytes BETWEEN 1 AND 500000000),
 source_version_id text CHECK(source_version_id NOT IN ('','null')),
 source_sha256 text CHECK(source_sha256 ~ '^[0-9a-f]{64}$'),
 CHECK(source_version_id IS NOT NULL OR source_sha256 IS NOT NULL),
 status stt.task_status NOT NULL DEFAULT 'INIT', stage text,
 config_snapshot jsonb, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 admitted_at timestamptz, started_at timestamptz, completed_at timestamptz, failed_at timestamptz,
 next_attempt_at timestamptz, worker_id text, claim_token uuid UNIQUE, heartbeat_at timestamptz,
 lease_expires_at timestamptz, attempt_deadline_at timestamptz, attempt_count int NOT NULL DEFAULT 0,
 max_attempts int NOT NULL DEFAULT 3, manual_retry_count int NOT NULL DEFAULT 0,
 text_result text, result_sha256 text CHECK(result_sha256 ~ '^[0-9a-f]{64}$'),
 language text, language_probability double precision CHECK(language_probability BETWEEN 0 AND 1),
 diagnostic_code text, error_code text, error_message text, error_retryable boolean,
 result_metadata jsonb, purged_at timestamptz,
 CHECK(attempt_count BETWEEN 0 AND max_attempts AND max_attempts BETWEEN 3 AND 9 AND manual_retry_count BETWEEN 0 AND 2),
 CHECK(max_attempts=3+3*manual_retry_count),
 CHECK(num_nonnulls(worker_id,claim_token,heartbeat_at,lease_expires_at,attempt_deadline_at) IN (0,5)),
 CHECK(claim_token IS NULL OR (lease_expires_at>heartbeat_at AND lease_expires_at<=attempt_deadline_at)),
 CHECK(text_result IS NULL OR octet_length(text_result)<=8000000),
 CHECK(purged_at IS NULL OR (status IN ('COMPLETED','FAILED') AND text_result IS NULL)),
 CHECK(((status='INIT' AND admitted_at IS NULL AND attempt_count=0 AND stage IS NULL AND next_attempt_at IS NULL AND claim_token IS NULL AND text_result IS NULL AND completed_at IS NULL AND failed_at IS NULL AND config_snapshot IS NULL)
 OR (status='PENDING' AND admitted_at IS NOT NULL AND config_snapshot IS NOT NULL AND text_result IS NULL AND completed_at IS NULL AND failed_at IS NULL AND
 ((claim_token IS NULL AND next_attempt_at IS NOT NULL AND stage IN ('QUEUED','RETRY_WAIT') AND attempt_count<max_attempts)
 OR (claim_token IS NOT NULL AND next_attempt_at IS NULL AND stage IN ('CLAIMED','DOWNLOADING','ANALYZING_MEDIA','VALIDATING_SOURCE','EXTRACTING_AUDIO','CONVERTING_AUDIO','NORMALIZING_AUDIO','VALIDATING_PREPARED_AUDIO','DETECTING_LANGUAGE','TRANSCRIBING','PERSISTING'))))
 OR (status='COMPLETED' AND completed_at IS NOT NULL AND failed_at IS NULL AND claim_token IS NULL AND stage IS NULL AND next_attempt_at IS NULL AND error_code IS NULL AND
 ((purged_at IS NOT NULL AND text_result IS NULL) OR (purged_at IS NULL AND text_result IS NOT NULL AND result_sha256 IS NOT NULL AND (text_result<>'' OR diagnostic_code IS NOT DISTINCT FROM 'NO_SPEECH'))))
 OR (status='FAILED' AND failed_at IS NOT NULL AND completed_at IS NULL AND claim_token IS NULL AND stage IS NULL AND next_attempt_at IS NULL AND text_result IS NULL AND error_code IS NOT NULL)) IS TRUE),
 CHECK(status<>'PENDING' OR stage IS NOT NULL)
);
CREATE INDEX task_queue ON stt.task(next_attempt_at,created_at,id) WHERE status='PENDING' AND claim_token IS NULL;
CREATE INDEX task_lease ON stt.task(lease_expires_at) WHERE status='PENDING' AND claim_token IS NOT NULL;
CREATE INDEX task_client ON stt.task(client_id,status);
CREATE TABLE stt.attempt (
 task_id uuid NOT NULL REFERENCES stt.task(id), number int NOT NULL CHECK(number>0),
 token uuid UNIQUE NOT NULL, worker_id text NOT NULL,
 status text NOT NULL CHECK(status IN ('STARTED','COMPLETED','FAILED','EXPIRED')),
 started_at timestamptz NOT NULL, finished_at timestamptz, error_code text,
 PRIMARY KEY(task_id,number), CHECK((status='STARTED')=(finished_at IS NULL))
);
CREATE UNIQUE INDEX attempt_one_started ON stt.attempt(task_id) WHERE status='STARTED';
CREATE TABLE stt.retry_command (
 task_id uuid NOT NULL REFERENCES stt.task(id), client_id text NOT NULL, command_key uuid NOT NULL,
 actor text NOT NULL, reason text NOT NULL, response jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(task_id,client_id,command_key)
);
CREATE TABLE stt.quota (
 scope text PRIMARY KEY, pending_count int NOT NULL DEFAULT 0 CHECK(pending_count>=0),
 active_count int NOT NULL DEFAULT 0 CHECK(active_count>=0 AND active_count<=pending_count),
 pending_limit int NOT NULL CHECK(pending_limit>0), active_limit int NOT NULL CHECK(active_limit>0)
);
CREATE TABLE stt.registration_principal (
 principal name PRIMARY KEY, client_id text NOT NULL, bucket text NOT NULL, prefix text NOT NULL CHECK(prefix<>'')
);
CREATE TABLE stt.audit (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, task_id uuid, client_id text NOT NULL,
 actor text NOT NULL, action text NOT NULL, outcome text NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Cross-table invariants, transitions, quota counters and role grants are required
-- through restricted routines in PACK-01/05; this DDL alone is NOT deployable.
ALTER TABLE stt.task ADD CHECK (stage IS NULL OR status='PENDING');
ALTER TABLE stt.task ADD CHECK (status<>'FAILED' OR error_retryable IS NOT NULL);
ALTER TABLE stt.task ADD CHECK (status<>'COMPLETED' OR error_message IS NULL AND error_retryable IS NULL);
ALTER TABLE stt.quota ADD CHECK (pending_count<=pending_limit AND active_count<=active_limit);
INSERT INTO stt.quota(scope,pending_limit,active_limit) VALUES ('global',1000,1000);
COMMIT;
