\set ON_ERROR_STOP on
BEGIN;
INSERT INTO stt.quota(scope,pending_limit,active_limit) VALUES ('client:test',100,2);
INSERT INTO stt.registration_principal VALUES(session_user,'test','audio','test/');
DO $$
DECLARE k uuid:=gen_random_uuid(); id1 uuid; id2 uuid; t stt.task; n int;
BEGIN
 id1:=stt.register_task(k,'audio','test/a.mp3','a.mp3',10,NULL,repeat('a',64));
 id2:=stt.register_task(k,'audio','test/a.mp3','a.mp3',10,NULL,repeat('a',64));
 IF id1 IS DISTINCT FROM id2 THEN RAISE EXCEPTION 'register replay'; END IF;
 IF stt.admit('test',k,'audio','test/b.mp3','{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","device":"cpu","computeType":"int8","language":"auto","preparationProfile":"standard","engineVersion":"ci-test"}')<>'CONFLICT' THEN RAISE EXCEPTION 'path mismatch'; END IF;
 IF stt.admit('test',k,'audio','test/a.mp3','{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","device":"cpu","computeType":"int8","language":"auto","preparationProfile":"standard","engineVersion":"ci-test"}')<>'PENDING' THEN RAISE EXCEPTION 'admission'; END IF;
 IF stt.admit('test',k,'audio','test/a.mp3','{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","device":"cpu","computeType":"int8","language":"auto","preparationProfile":"standard","engineVersion":"ci-test"}')<>'PENDING' THEN RAISE EXCEPTION 'replay'; END IF;
 SELECT * INTO t FROM stt.claim('w1');
 IF t.id IS DISTINCT FROM id1 OR t.claim_token IS NULL THEN RAISE EXCEPTION 'claim'; END IF;
 IF EXISTS(SELECT 1 FROM stt.claim('w2')) THEN RAISE EXCEPTION 'duplicate claim'; END IF;
 IF stt.heartbeat(id1,gen_random_uuid()) THEN RAISE EXCEPTION 'stale heartbeat'; END IF;
 IF NOT stt.heartbeat(id1,t.claim_token) THEN RAISE EXCEPTION 'heartbeat'; END IF;
 IF stt.complete(id1,gen_random_uuid(),'wrong','ru',0.9,NULL,'{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}') THEN RAISE EXCEPTION 'stale complete'; END IF;
 IF NOT stt.complete(id1,t.claim_token,'Привет','ru',0.9,NULL,'{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}') THEN RAISE EXCEPTION 'complete'; END IF;
 IF stt.complete(id1,t.claim_token,'overwrite','ru',0.9,NULL,'{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}') THEN RAISE EXCEPTION 'double publish'; END IF;
 IF NOT EXISTS(SELECT 1 FROM stt.task WHERE id=id1 AND status='COMPLETED' AND text_result='Привет') THEN RAISE EXCEPTION 'result'; END IF;
 IF EXISTS(SELECT 1 FROM stt.quota WHERE pending_count<>0 OR active_count<>0) THEN RAISE EXCEPTION 'quota drift'; END IF;
 IF NOT stt.erase(id1,'test') THEN RAISE EXCEPTION 'erase'; END IF;
 IF EXISTS(SELECT 1 FROM stt.task WHERE id=id1 AND (text_result IS NOT NULL OR purged_at IS NULL)) THEN RAISE EXCEPTION 'purge'; END IF;
END $$;
DO $$ BEGIN
 IF has_table_privilege('stt_api','stt.task','UPDATE') OR has_table_privilege('stt_worker','stt.task','INSERT') OR has_function_privilege('stt_api','stt.complete(uuid,uuid,text,text,double precision,text,jsonb)','EXECUTE') OR has_function_privilege('stt_registrar','stt.admit(text,uuid,text,text,jsonb)','EXECUTE') THEN RAISE EXCEPTION 'role separation'; END IF;
END $$;
ROLLBACK;
