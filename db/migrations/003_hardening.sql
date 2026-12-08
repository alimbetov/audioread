BEGIN;
-- Provisioned by privileged migration runner, never by application runtime.
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='stt_owner') THEN
  CREATE ROLE stt_owner NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
 END IF;
 IF EXISTS(SELECT 1 FROM pg_roles WHERE rolname='stt_owner' AND (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)) THEN
  RAISE EXCEPTION 'UNSAFE_SCHEMA_OWNER';
 END IF;
END $$;
CREATE FUNCTION stt.valid_config(p jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,stt AS $$
 SELECT coalesce(jsonb_typeof(p)='object'
 AND p ?& ARRAY['schemaVersion','model','modelRevision','modelSha256','device','computeType','language','preparationProfile','engineVersion']
 AND p->'schemaVersion'='1'::jsonb
 AND jsonb_typeof(p->'model')='string' AND length(p->>'model') BETWEEN 1 AND 128
 AND jsonb_typeof(p->'modelRevision')='string' AND length(p->>'modelRevision') BETWEEN 1 AND 128
 AND jsonb_typeof(p->'modelSha256')='string' AND p->>'modelSha256' ~ '^[0-9a-f]{64}$'
 AND p->>'device' IN ('cpu','cuda') AND p->>'computeType' IN ('int8','float16','float32')
 AND p->>'language'='auto' AND p->>'preparationProfile'='standard'
 AND jsonb_typeof(p->'engineVersion')='string' AND length(p->>'engineVersion') BETWEEN 1 AND 128
 AND NOT EXISTS (SELECT 1 FROM jsonb_object_keys(CASE WHEN jsonb_typeof(p)='object' THEN p ELSE '{}'::jsonb END) k WHERE k NOT IN ('schemaVersion','model','modelRevision','modelSha256','device','computeType','language','preparationProfile','engineVersion')),false)
$$;
CREATE FUNCTION stt.valid_metadata(p jsonb,c jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,stt AS $$
 SELECT coalesce(jsonb_typeof(p)='object' AND p ?& ARRAY['schemaVersion','model','modelRevision','modelSha256','engineVersion','ffmpegVersion','sourceFormat','sourceCodec','audioDurationSeconds','processingDurationSeconds','preparedSampleRate','preparedChannels','preparedCodec','conversionPerformed']
 AND p->'schemaVersion'='1'::jsonb AND p->'model'=c->'model' AND p->'modelRevision'=c->'modelRevision' AND p->'modelSha256'=c->'modelSha256' AND p->'engineVersion'=c->'engineVersion'
 AND jsonb_typeof(p->'ffmpegVersion')='string' AND length(p->>'ffmpegVersion') BETWEEN 1 AND 128
 AND jsonb_typeof(p->'sourceFormat')='string' AND length(p->>'sourceFormat') BETWEEN 1 AND 64
 AND jsonb_typeof(p->'sourceCodec')='string' AND length(p->>'sourceCodec') BETWEEN 1 AND 64
 AND CASE WHEN jsonb_typeof(p->'audioDurationSeconds')='number' THEN (p->>'audioDurationSeconds')::numeric BETWEEN 0 AND 10800 ELSE false END
 AND CASE WHEN jsonb_typeof(p->'processingDurationSeconds')='number' THEN (p->>'processingDurationSeconds')::numeric BETWEEN 0 AND 14400 ELSE false END
 AND p->'preparedSampleRate'='16000'::jsonb AND p->'preparedChannels'='1'::jsonb AND p->>'preparedCodec'='pcm_s16le'
 AND jsonb_typeof(p->'conversionPerformed')='boolean'
 AND NOT EXISTS (SELECT 1 FROM jsonb_object_keys(CASE WHEN jsonb_typeof(p)='object' THEN p ELSE '{}'::jsonb END) k WHERE k NOT IN ('schemaVersion','model','modelRevision','modelSha256','engineVersion','ffmpegVersion','sourceFormat','sourceCodec','audioDurationSeconds','processingDurationSeconds','preparedSampleRate','preparedChannels','preparedCodec','conversionPerformed')),false)
$$;
ALTER TABLE stt.task ADD CONSTRAINT task_config_v1 CHECK(config_snapshot IS NULL OR stt.valid_config(config_snapshot));
ALTER TABLE stt.task ADD CONSTRAINT task_result_metadata_v1 CHECK(result_metadata IS NULL OR stt.valid_metadata(result_metadata,config_snapshot));
ALTER TABLE stt.task ADD CONSTRAINT task_completed_metadata CHECK(status<>'COMPLETED' OR purged_at IS NOT NULL OR result_metadata IS NOT NULL);
-- Tombstones retain only internal id, key, client, status, purge time and structural counters/timestamps.
-- Nullable source columns are allowed exclusively for purged tasks.
ALTER TABLE stt.task ALTER COLUMN bucket DROP NOT NULL, ALTER COLUMN file_path DROP NOT NULL,
 ALTER COLUMN original_file_name DROP NOT NULL, ALTER COLUMN source_size_bytes DROP NOT NULL;
DO $$ DECLARE n name; BEGIN
 SELECT conname INTO n FROM pg_constraint WHERE conrelid='stt.task'::regclass AND contype='c'
 AND pg_get_constraintdef(oid) LIKE '%source_version_id IS NOT NULL%source_sha256 IS NOT NULL%';
 IF n IS NULL THEN RAISE EXCEPTION 'SOURCE_IDENTITY_CONSTRAINT_NOT_FOUND'; END IF;
 EXECUTE format('ALTER TABLE stt.task DROP CONSTRAINT %I',n);
END $$;
ALTER TABLE stt.task ADD CONSTRAINT task_source_or_tombstone CHECK(
 (purged_at IS NULL AND bucket IS NOT NULL AND file_path IS NOT NULL AND original_file_name IS NOT NULL AND source_size_bytes IS NOT NULL AND (source_version_id IS NOT NULL OR source_sha256 IS NOT NULL))
 OR (purged_at IS NOT NULL AND bucket IS NULL AND file_path IS NULL AND original_file_name IS NULL AND source_size_bytes IS NULL AND source_version_id IS NULL AND source_sha256 IS NULL AND config_snapshot IS NULL AND result_metadata IS NULL AND result_sha256 IS NULL));
-- Round-robin fairness among eligible clients; FIFO within client.
ALTER TABLE stt.quota ADD COLUMN last_claim_at timestamptz;
CREATE OR REPLACE FUNCTION stt.claim(p_worker text) RETURNS SETOF stt.task LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz; tok uuid;
BEGIN
 IF p_worker IS NULL OR p_worker='' THEN RAISE EXCEPTION 'INVALID_WORKER'; END IF;
 PERFORM 1 FROM stt.quota WHERE scope='global' FOR UPDATE;
 IF NOT FOUND OR EXISTS(SELECT 1 FROM stt.quota WHERE scope='global' AND active_count>=active_limit) THEN RETURN; END IF;
 SELECT a.* INTO t FROM stt.task a JOIN stt.quota q ON q.scope='client:'||a.client_id
 WHERE a.status='PENDING' AND a.claim_token IS NULL AND a.next_attempt_at<=clock_timestamp() AND q.active_count<q.active_limit
 ORDER BY q.last_claim_at NULLS FIRST,a.next_attempt_at,a.created_at,a.id LIMIT 1;
 IF NOT FOUND THEN RETURN; END IF;
 PERFORM stt.lock_quota(t.client_id);
 SELECT * INTO t FROM stt.task WHERE id=t.id FOR UPDATE;
 n:=clock_timestamp();
 IF t.status<>'PENDING' OR t.claim_token IS NOT NULL OR t.next_attempt_at>n THEN RETURN; END IF;
 tok:=gen_random_uuid();
 UPDATE stt.task SET worker_id=p_worker,claim_token=tok,heartbeat_at=n,lease_expires_at=n+interval '120 seconds',
 attempt_deadline_at=n+interval '4 hours',attempt_count=attempt_count+1,stage='CLAIMED',next_attempt_at=NULL,started_at=coalesce(started_at,n)
 WHERE id=t.id RETURNING * INTO t;
 INSERT INTO stt.attempt(task_id,number,token,worker_id,status,started_at) VALUES(t.id,t.attempt_count,tok,p_worker,'STARTED',n);
 PERFORM stt.adjust_quota(t.client_id,0,1);
 UPDATE stt.quota SET last_claim_at=n WHERE scope='client:'||t.client_id;
 RETURN NEXT t;
END $$;
CREATE OR REPLACE FUNCTION stt.erase(p_id uuid,p_actor text) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz;
BEGIN
 IF p_actor IS NULL OR p_actor='' THEN RAISE EXCEPTION 'INVALID_ACTOR'; END IF;
 t:=stt.lock_task(p_id); n:=clock_timestamp();
 IF t.id IS NULL THEN RETURN false; END IF;
 IF t.purged_at IS NOT NULL THEN RETURN true; END IF;
 IF t.status='PENDING' THEN PERFORM stt.adjust_quota(t.client_id,-1,CASE WHEN t.claim_token IS NULL THEN 0 ELSE -1 END); END IF;
 DELETE FROM stt.retry_command WHERE task_id=p_id;
 DELETE FROM stt.attempt WHERE task_id=p_id;
 DELETE FROM stt.audit WHERE task_id=p_id;
 UPDATE stt.task SET status=CASE WHEN t.status='COMPLETED' THEN 'COMPLETED'::stt.task_status ELSE 'FAILED'::stt.task_status END,
 stage=NULL,next_attempt_at=NULL,worker_id=NULL,claim_token=NULL,heartbeat_at=NULL,lease_expires_at=NULL,attempt_deadline_at=NULL,
 failed_at=CASE WHEN t.status<>'COMPLETED' THEN n END,purged_at=n,text_result=NULL,result_sha256=NULL,result_metadata=NULL,language=NULL,language_probability=NULL,diagnostic_code=NULL,
 bucket=NULL,file_path=NULL,original_file_name=NULL,source_size_bytes=NULL,source_version_id=NULL,source_sha256=NULL,config_snapshot=NULL,
 error_code=CASE WHEN t.status<>'COMPLETED' THEN 'DATA_ERASURE_REQUESTED' END,error_message=NULL,error_retryable=CASE WHEN t.status<>'COMPLETED' THEN false END WHERE id=p_id;
 INSERT INTO stt.audit(task_id,client_id,actor,action,outcome) VALUES(p_id,t.client_id,p_actor,'ERASE','ACCEPTED'); RETURN true;
END $$;
-- Ensure ownership of all schema objects is a non-login, non-superuser role.
ALTER SCHEMA stt OWNER TO stt_owner;
ALTER TYPE stt.task_status OWNER TO stt_owner;
DO $$ DECLARE r record; BEGIN
 FOR r IN SELECT tablename FROM pg_tables WHERE schemaname='stt' LOOP EXECUTE format('ALTER TABLE stt.%I OWNER TO stt_owner',r.tablename); END LOOP;
 FOR r IN SELECT p.oid::regprocedure AS sig FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='stt' LOOP EXECUTE format('ALTER FUNCTION %s OWNER TO stt_owner',r.sig); END LOOP;
END $$;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA stt FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE stt_owner IN SCHEMA stt REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
COMMIT;
