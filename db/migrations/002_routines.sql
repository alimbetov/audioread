BEGIN;
-- Runtime principals are group roles; deployment provisions LOGIN members separately.
DO $$ DECLARE r text; BEGIN
 FOREACH r IN ARRAY ARRAY['stt_registrar','stt_api','stt_worker','stt_recovery','stt_retention'] LOOP
 IF NOT EXISTS(SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=r) THEN
 EXECUTE format('CREATE ROLE %I NOLOGIN',r); END IF;
 END LOOP;
END $$;
-- All mutation routines serialize on global quota first. This deliberately favors correctness.
CREATE FUNCTION stt.lock_quota(p_client text) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,stt AS $$
BEGIN
 PERFORM 1 FROM stt.quota WHERE scope='global' FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION 'QUOTA_CONFIGURATION'; END IF;
 PERFORM 1 FROM stt.quota WHERE scope='client:'||p_client FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION 'QUOTA_CONFIGURATION'; END IF;
END $$;
CREATE FUNCTION stt.adjust_quota(p_client text,p_pending int,p_active int) RETURNS void LANGUAGE sql SET search_path=pg_catalog,stt AS $$
 UPDATE stt.quota SET pending_count=pending_count+p_pending,active_count=active_count+p_active
 WHERE scope IN ('global','client:'||p_client)
$$;
CREATE FUNCTION stt.register_task(p_key uuid,p_bucket text,p_path text,p_name text,p_size bigint,p_version text,p_hash text)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE m stt.registration_principal; t stt.task;
BEGIN
 SELECT * INTO m FROM stt.registration_principal WHERE principal=session_user;
 IF NOT FOUND OR p_bucket IS DISTINCT FROM m.bucket OR p_path IS NULL OR NOT starts_with(p_path,m.prefix)
 OR p_path ~ '[[:cntrl:]]' OR p_path ~ '(^|/)\.{1,2}(/|$)' OR p_path LIKE '%//%' OR p_path LIKE '/%'
 OR position(chr(92) in p_path)>0 OR p_path ~* '%(2f|5c|2e)' OR p_path ~ '^[A-Za-z][A-Za-z0-9+.-]*:'
 THEN RAISE EXCEPTION 'REGISTRATION_DENIED' USING ERRCODE='42501'; END IF;
 PERFORM stt.lock_quota(m.client_id);
 INSERT INTO stt.task(id,idempotency_key,client_id,bucket,file_path,original_file_name,source_size_bytes,source_version_id,source_sha256)
 VALUES(gen_random_uuid(),p_key,m.client_id,p_bucket,p_path,p_name,p_size,p_version,p_hash)
 ON CONFLICT(idempotency_key) DO NOTHING;
 SELECT * INTO t FROM stt.task WHERE idempotency_key=p_key FOR UPDATE;
 IF t.purged_at IS NOT NULL OR ROW(t.client_id,t.bucket,t.file_path,t.original_file_name,t.source_size_bytes,t.source_version_id,t.source_sha256)
 IS DISTINCT FROM ROW(m.client_id,p_bucket,p_path,p_name,p_size,p_version,p_hash)
 THEN RAISE EXCEPTION 'REGISTRATION_CONFLICT'; END IF;
 RETURN t.id;
END $$;
CREATE FUNCTION stt.admit(p_client text,p_key uuid,p_bucket text,p_path text,p_config jsonb)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz;
BEGIN
 PERFORM stt.lock_quota(p_client);
 SELECT * INTO t FROM stt.task WHERE client_id=p_client AND idempotency_key=p_key FOR UPDATE;
 IF NOT FOUND THEN RETURN 'NOT_FOUND'; END IF;
 IF t.purged_at IS NOT NULL THEN RETURN 'GONE'; END IF;
 IF t.bucket IS DISTINCT FROM p_bucket OR t.file_path IS DISTINCT FROM p_path THEN RETURN 'CONFLICT'; END IF;
 IF t.status<>'INIT' THEN RETURN t.status::text; END IF;
 IF EXISTS(SELECT 1 FROM stt.quota WHERE scope='client:'||p_client AND pending_count>=pending_limit) THEN RETURN 'CLIENT_QUOTA'; END IF;
 IF EXISTS(SELECT 1 FROM stt.quota WHERE scope='global' AND pending_count>=pending_limit) THEN RETURN 'GLOBAL_QUOTA'; END IF;
 IF jsonb_typeof(p_config) IS DISTINCT FROM 'object' OR p_config='{}'::jsonb THEN RAISE EXCEPTION 'INVALID_CONFIG'; END IF;
 n:=clock_timestamp();
 UPDATE stt.task SET status='PENDING',stage='QUEUED',config_snapshot=p_config,admitted_at=n,next_attempt_at=n WHERE id=t.id;
 PERFORM stt.adjust_quota(p_client,1,0);
 RETURN 'PENDING';
END $$;
CREATE FUNCTION stt.read_task(p_client text,p_key uuid) RETURNS SETOF stt.task
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
 SELECT * FROM stt.task WHERE client_id=p_client AND idempotency_key=p_key
$$;
CREATE FUNCTION stt.claim(p_worker text) RETURNS SETOF stt.task LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz; tok uuid;
BEGIN
 IF p_worker IS NULL OR p_worker='' THEN RAISE EXCEPTION 'INVALID_WORKER'; END IF;
 PERFORM 1 FROM stt.quota WHERE scope='global' FOR UPDATE;
 IF NOT FOUND OR EXISTS(SELECT 1 FROM stt.quota WHERE scope='global' AND active_count>=active_limit) THEN RETURN; END IF;
 SELECT a.* INTO t FROM stt.task a JOIN stt.quota q ON q.scope='client:'||a.client_id
 WHERE a.status='PENDING' AND a.claim_token IS NULL AND a.next_attempt_at<=clock_timestamp() AND q.active_count<q.active_limit
 ORDER BY a.next_attempt_at,a.created_at,a.id LIMIT 1;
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
 RETURN NEXT t;
END $$;
-- Lock ordering: global, client, task. The private helper returns locked row.
CREATE FUNCTION stt.lock_task(p_id uuid) RETURNS stt.task LANGUAGE plpgsql SET search_path=pg_catalog,stt AS $$
DECLARE c text; t stt.task;
BEGIN
 SELECT client_id INTO c FROM stt.task WHERE id=p_id;
 IF NOT FOUND THEN RETURN NULL; END IF;
 PERFORM stt.lock_quota(c);
 SELECT * INTO t FROM stt.task WHERE id=p_id FOR UPDATE;
 RETURN t;
END $$;
CREATE FUNCTION stt.valid_claim(t stt.task,p_token uuid,n timestamptz) RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,stt AS $$
 SELECT coalesce(t.status='PENDING' AND t.claim_token=p_token AND t.lease_expires_at>n AND t.attempt_deadline_at>n,false)
$$;
CREATE FUNCTION stt.heartbeat(p_id uuid,p_token uuid) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz;
BEGIN
 t:=stt.lock_task(p_id); n:=clock_timestamp();
 IF NOT stt.valid_claim(t,p_token,n) THEN RETURN false; END IF;
 UPDATE stt.task SET heartbeat_at=n,lease_expires_at=least(n+interval '120 seconds',attempt_deadline_at) WHERE id=p_id;
 RETURN true;
END $$;
CREATE FUNCTION stt.set_stage(p_id uuid,p_token uuid,p_stage text) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz; stages text[]:=ARRAY['CLAIMED','DOWNLOADING','ANALYZING_MEDIA','VALIDATING_SOURCE','EXTRACTING_AUDIO','CONVERTING_AUDIO','NORMALIZING_AUDIO','VALIDATING_PREPARED_AUDIO','DETECTING_LANGUAGE','TRANSCRIBING','PERSISTING'];
BEGIN
 t:=stt.lock_task(p_id); n:=clock_timestamp();
 IF NOT stt.valid_claim(t,p_token,n) THEN RETURN false; END IF;
 IF array_position(stages,p_stage) IS NULL OR array_position(stages,p_stage)<array_position(stages,t.stage) THEN RAISE EXCEPTION 'INVALID_STAGE'; END IF;
 UPDATE stt.task SET stage=p_stage WHERE id=p_id; RETURN true;
END $$;
CREATE FUNCTION stt.complete(p_id uuid,p_token uuid,p_text text,p_language text,p_probability double precision,p_diagnostic text,p_metadata jsonb)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz;
BEGIN
 t:=stt.lock_task(p_id); n:=clock_timestamp();
 IF NOT stt.valid_claim(t,p_token,n) THEN RETURN false; END IF;
 IF p_text IS NULL OR (p_text='' AND p_diagnostic IS DISTINCT FROM 'NO_SPEECH') OR (p_text<>'' AND (p_language IS NULL OR p_probability IS NULL OR p_diagnostic='NO_SPEECH'))
 OR jsonb_typeof(p_metadata) IS DISTINCT FROM 'object' THEN RAISE EXCEPTION 'INVALID_RESULT'; END IF;
 UPDATE stt.attempt SET status='COMPLETED',finished_at=n WHERE task_id=p_id AND token=p_token AND status='STARTED';
 IF NOT FOUND THEN RAISE EXCEPTION 'ATTEMPT_INVARIANT'; END IF;
 UPDATE stt.task SET status='COMPLETED',stage=NULL,completed_at=n,text_result=p_text,result_sha256=encode(sha256(convert_to(p_text,'UTF8')),'hex'),
 language=p_language,language_probability=p_probability,diagnostic_code=p_diagnostic,result_metadata=p_metadata,
 worker_id=NULL,claim_token=NULL,heartbeat_at=NULL,lease_expires_at=NULL,attempt_deadline_at=NULL,next_attempt_at=NULL,error_code=NULL,error_message=NULL,error_retryable=NULL WHERE id=p_id;
 PERFORM stt.adjust_quota(t.client_id,-1,-1); RETURN true;
END $$;
CREATE FUNCTION stt.finish_failure(t stt.task,n timestamptz,p_code text,p_retryable boolean,p_expired boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,stt AS $$
DECLARE again boolean; delay_seconds double precision;
BEGIN
 IF p_code IS NULL OR p_code !~ '^[A-Z0-9_]{1,64}$' OR p_retryable IS NULL THEN RAISE EXCEPTION 'INVALID_ERROR'; END IF;
 again:=p_retryable AND t.attempt_count<t.max_attempts;
 delay_seconds:=(CASE WHEN (t.attempt_count-1)%3=0 THEN 60 ELSE 300 END)*(1+random()*0.2);
 UPDATE stt.attempt SET status=CASE WHEN p_expired THEN 'EXPIRED' ELSE 'FAILED' END,finished_at=n,error_code=p_code WHERE task_id=t.id AND token=t.claim_token AND status='STARTED';
 IF NOT FOUND THEN RAISE EXCEPTION 'ATTEMPT_INVARIANT'; END IF;
 UPDATE stt.task SET status=CASE WHEN again THEN 'PENDING'::stt.task_status ELSE 'FAILED'::stt.task_status END,
 stage=CASE WHEN again THEN 'RETRY_WAIT' END,next_attempt_at=CASE WHEN again THEN n+make_interval(secs=>delay_seconds) END,
 failed_at=CASE WHEN NOT again THEN n END,worker_id=NULL,claim_token=NULL,heartbeat_at=NULL,lease_expires_at=NULL,attempt_deadline_at=NULL,
 error_code=p_code,error_message=p_code,error_retryable=p_retryable WHERE id=t.id;
 PERFORM stt.adjust_quota(t.client_id,CASE WHEN again THEN 0 ELSE -1 END,-1);
END $$;
CREATE FUNCTION stt.fail(p_id uuid,p_token uuid,p_code text,p_retryable boolean) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz;
BEGIN
 t:=stt.lock_task(p_id); n:=clock_timestamp();
 IF NOT stt.valid_claim(t,p_token,n) THEN RETURN false; END IF;
 PERFORM stt.finish_failure(t,n,p_code,p_retryable,false); RETURN true;
END $$;
CREATE FUNCTION stt.recover(p_id uuid,p_token uuid) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz;
BEGIN
 t:=stt.lock_task(p_id); n:=clock_timestamp();
 IF t.id IS NULL OR t.status<>'PENDING' OR t.claim_token IS NULL OR t.claim_token IS DISTINCT FROM p_token
 OR (t.lease_expires_at>n AND t.attempt_deadline_at>n) THEN RETURN false; END IF;
 PERFORM stt.finish_failure(t,n,'WORKER_LEASE_EXPIRED',true,true); RETURN true;
END $$;
CREATE FUNCTION stt.expired_claims(p_limit int) RETURNS TABLE(task_id uuid,token uuid)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
 SELECT id,claim_token FROM stt.task WHERE status='PENDING' AND claim_token IS NOT NULL AND (lease_expires_at<=clock_timestamp() OR attempt_deadline_at<=clock_timestamp())
 ORDER BY lease_expires_at LIMIT least(greatest(coalesce(p_limit,1),1),100)
$$;
CREATE FUNCTION stt.manual_retry(p_client text,p_key uuid,p_command uuid,p_actor text,p_reason text) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; cmd stt.retry_command; n timestamptz;
BEGIN
 PERFORM stt.lock_quota(p_client);
 SELECT * INTO t FROM stt.task WHERE client_id=p_client AND idempotency_key=p_key FOR UPDATE;
 IF NOT FOUND THEN RETURN 'NOT_FOUND'; END IF;
 IF t.purged_at IS NOT NULL THEN RETURN 'GONE'; END IF;
 SELECT * INTO cmd FROM stt.retry_command WHERE task_id=t.id AND client_id=p_client AND command_key=p_command;
 IF FOUND THEN RETURN CASE WHEN cmd.reason IS NOT DISTINCT FROM p_reason THEN 'PENDING' ELSE 'CONFLICT' END; END IF;
 IF t.status<>'FAILED' OR t.error_retryable IS DISTINCT FROM true OR t.manual_retry_count>=2 THEN RETURN 'CONFLICT'; END IF;
 IF p_command IS NULL OR p_actor IS NULL OR p_actor='' OR p_reason IS NULL OR char_length(p_reason) NOT BETWEEN 1 AND 256 THEN RAISE EXCEPTION 'INVALID_RETRY'; END IF;
 IF EXISTS(SELECT 1 FROM stt.quota WHERE scope='client:'||p_client AND pending_count>=pending_limit) THEN RETURN 'CLIENT_QUOTA'; END IF;
 IF EXISTS(SELECT 1 FROM stt.quota WHERE scope='global' AND pending_count>=pending_limit) THEN RETURN 'GLOBAL_QUOTA'; END IF;
 n:=clock_timestamp();
 UPDATE stt.task SET status='PENDING',stage='QUEUED',next_attempt_at=n,failed_at=NULL,error_code=NULL,error_message=NULL,error_retryable=NULL,
 max_attempts=max_attempts+3,manual_retry_count=manual_retry_count+1 WHERE id=t.id;
 INSERT INTO stt.retry_command(task_id,client_id,command_key,actor,reason,response) VALUES(t.id,p_client,p_command,p_actor,p_reason,jsonb_build_object('status','PENDING'));
 INSERT INTO stt.audit(task_id,client_id,actor,action,outcome) VALUES(t.id,p_client,p_actor,'RETRY','ACCEPTED');
 PERFORM stt.adjust_quota(p_client,1,0); RETURN 'PENDING';
END $$;
-- Erasure is logical tombstoning; source identity is retained for now.
CREATE FUNCTION stt.erase(p_id uuid,p_actor text) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,stt AS $$
DECLARE t stt.task; n timestamptz;
BEGIN
 t:=stt.lock_task(p_id); n:=clock_timestamp();
 IF t.id IS NULL THEN RETURN false; END IF;
 IF t.purged_at IS NOT NULL THEN RETURN true; END IF;
 IF t.claim_token IS NOT NULL THEN
 UPDATE stt.attempt SET status='FAILED',finished_at=n,error_code='DATA_ERASURE_REQUESTED' WHERE task_id=p_id AND token=t.claim_token AND status='STARTED';
 IF NOT FOUND THEN RAISE EXCEPTION 'ATTEMPT_INVARIANT'; END IF;
 END IF;
 IF t.status='PENDING' THEN PERFORM stt.adjust_quota(t.client_id,-1,CASE WHEN t.claim_token IS NULL THEN 0 ELSE -1 END); END IF;
 UPDATE stt.task SET status=CASE WHEN t.status='COMPLETED' THEN 'COMPLETED'::stt.task_status ELSE 'FAILED'::stt.task_status END,
 stage=NULL,next_attempt_at=NULL,worker_id=NULL,claim_token=NULL,heartbeat_at=NULL,lease_expires_at=NULL,attempt_deadline_at=NULL,
 failed_at=CASE WHEN t.status<>'COMPLETED' THEN n END,purged_at=n,text_result=NULL,result_sha256=NULL,result_metadata=NULL,language=NULL,language_probability=NULL,diagnostic_code=NULL,
 error_code=CASE WHEN t.status<>'COMPLETED' THEN 'DATA_ERASURE_REQUESTED' END,error_message=NULL,error_retryable=CASE WHEN t.status<>'COMPLETED' THEN false END WHERE id=p_id;
 INSERT INTO stt.audit(task_id,client_id,actor,action,outcome) VALUES(p_id,t.client_id,p_actor,'ERASE','ACCEPTED'); RETURN true;
END $$;
REVOKE ALL ON ALL TABLES IN SCHEMA stt FROM PUBLIC,stt_registrar,stt_api,stt_worker,stt_recovery,stt_retention;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA stt FROM PUBLIC;
GRANT USAGE ON SCHEMA stt TO stt_registrar,stt_api,stt_worker,stt_recovery,stt_retention;
GRANT EXECUTE ON FUNCTION stt.register_task(uuid,text,text,text,bigint,text,text) TO stt_registrar;
GRANT EXECUTE ON FUNCTION stt.admit(text,uuid,text,text,jsonb),stt.read_task(text,uuid),stt.manual_retry(text,uuid,uuid,text,text) TO stt_api;
GRANT EXECUTE ON FUNCTION stt.claim(text),stt.heartbeat(uuid,uuid),stt.set_stage(uuid,uuid,text),stt.complete(uuid,uuid,text,text,double precision,text,jsonb),stt.fail(uuid,uuid,text,boolean) TO stt_worker;
GRANT EXECUTE ON FUNCTION stt.recover(uuid,uuid),stt.expired_claims(int) TO stt_recovery;
GRANT EXECUTE ON FUNCTION stt.erase(uuid,text) TO stt_retention;
ALTER DEFAULT PRIVILEGES IN SCHEMA stt REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
COMMIT;
