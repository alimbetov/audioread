"""Real PostgreSQL multi-session qualification. Run only against disposable CI DB."""
import concurrent.futures as cf
import json
import os
import time
import uuid
import psycopg

def connect(**kw):
    return psycopg.connect(autocommit=True, **kw)

def sql(q, args=(), **kw):
    with connect(**kw) as c:
        cur = c.execute(q,args)
        return cur.fetchall() if cur.description is not None else []

def one(q,args=(),**kw):
    return sql(q,args,**kw)[0][0]

def check(cond,msg):
    if not cond:
        raise AssertionError(msg)

def parallel(n,fn):
    with cf.ThreadPoolExecutor(max_workers=16) as ex:
        return list(ex.map(fn,range(n)))

def denied(q,args=(),**kw):
    try:
        sql(q,args,**kw)
    except psycopg.errors.InsufficientPrivilege:
        return
    raise AssertionError("expected permission denial")

def reset():
    sql("TRUNCATE stt.audit,stt.retry_command,stt.attempt,stt.task")
    sql("UPDATE stt.quota SET pending_count=0,active_count=0")

def register():
    k=uuid.uuid4()
    tid=one("SELECT stt.register_task(%s,'audio',%s,'a.mp3',10,NULL,%s)",(k,f"test/{k}.mp3","a"*64),user="ci_reg",password="ci_reg")
    return k,tid

def admit(k):
    return one("SELECT stt.admit('test',%s,'audio',%s,%s::jsonb)",(k,f"test/{k}.mp3",json.dumps({"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","device":"cpu","computeType":"int8","language":"auto","preparationProfile":"standard","engineVersion":"ci-test"})),user="ci_api",password="ci_api")

def claim():
    rows=sql("SELECT id,claim_token FROM stt.claim('ci-worker')",user="ci_worker",password="ci_worker")
    return rows[0] if rows else None

def worker(q,args=()):
    return one(q,args,user="ci_worker",password="ci_worker")

def quota():
    rows=sql("SELECT pending_count,active_count FROM stt.quota WHERE scope IN ('global','client:test') ORDER BY scope")
    actual=sql("SELECT count(*) FILTER(WHERE status='PENDING'),count(*) FILTER(WHERE claim_token IS NOT NULL) FROM stt.task")[0]
    check(all(r==actual for r in rows),f"quota mismatch {rows} {actual}")

def due(tid):
    sql("UPDATE stt.task SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE id=%s",(tid,))

def expire(tid):
    sql("UPDATE stt.task SET heartbeat_at=clock_timestamp()-interval '3 minutes',lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=%s",(tid,))

def test_concurrency():
    reset()
    k,tid=register()
    check(parallel(100,lambda _:admit(k))==["PENDING"]*100,"admission replay")
    quota()
    claims=[x for x in parallel(32,lambda _:claim()) if x]
    check(len(claims)==1 and claims[0][0]==tid,"one claim")
    check(one("SELECT count(*) FROM stt.attempt")==1,"one attempt")
    check(worker("SELECT stt.complete(%s,%s,'Привет','ru',0.9,NULL,'{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}')",claims[0]),"complete")
    quota()
    reset()
    sql("UPDATE stt.quota SET pending_limit=3 WHERE scope='client:test'")
    keys=[register()[0] for _ in range(12)]
    results=parallel(len(keys),lambda i:admit(keys[i]))
    check(results.count("PENDING")==3 and results.count("CLIENT_QUOTA")==9,"quota saturation")
    claims=[x for x in parallel(12,lambda _:claim()) if x]
    check(len(claims)==2 and len(set(claims))==2,"active cap")
    quota()
    reset()
    sql("UPDATE stt.quota SET pending_limit=100 WHERE scope='client:test'")

def test_retry():
    reset()
    k,tid=register(); admit(k)
    _,token=claim()
    check(worker("SELECT stt.fail(%s,%s,'STORAGE_TIMEOUT',true)",(tid,token)),"failure")
    check(one("SELECT stage FROM stt.task WHERE id=%s",(tid,))=="RETRY_WAIT","retry stage")
    check(claim() is None,"backoff")
    due(tid); _,token2=claim()
    expire(tid)
    check(not worker("SELECT stt.heartbeat(%s,%s)",(tid,token2)),"expired heartbeat")
    check(not worker("SELECT stt.complete(%s,%s,'bad','ru',0.9,NULL,'{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}')",(tid,token2)),"expired completion")
    recover=lambda _:one("SELECT stt.recover(%s,%s)",(tid,token2),user="ci_recovery",password="ci_recovery")
    check(parallel(16,recover).count(True)==1,"exactly one recovery")
    due(tid); _,token3=claim()
    check(worker("SELECT stt.fail(%s,%s,'STORAGE_TIMEOUT',true)",(tid,token3)),"final fail")
    check(one("SELECT status::text FROM stt.task WHERE id=%s",(tid,))=="FAILED","budget exhausted")
    cmd=uuid.uuid4()
    retry=lambda _:one("SELECT stt.manual_retry('test',%s,%s,'operator','retry')",(k,cmd),user="ci_api",password="ci_api")
    check(parallel(24,retry)==["PENDING"]*24,"retry replay")
    check(sql("SELECT max_attempts,manual_retry_count,attempt_count FROM stt.task WHERE id=%s",(tid,))[0]==(6,1,3),"retry budget once")
    quota()

def test_roles():
    reset()
    k,tid=register()
    denied("UPDATE stt.task SET status='FAILED'",user="ci_api",password="ci_api")
    denied("SELECT * FROM stt.task",user="ci_worker",password="ci_worker")
    denied("SELECT stt.admit('test',%s,'audio','x','{}')",(k,),user="ci_reg",password="ci_reg")
    denied("SELECT stt.erase(%s,'x')",(tid,),user="ci_worker",password="ci_worker")
    denied("SELECT stt.register_task(%s,'audio','foreign/a','a',1,NULL,%s)",(uuid.uuid4(),"a"*64),user="ci_reg",password="ci_reg")
    check(sql("SELECT * FROM stt.read_task('foreign',%s)",(k,),user="ci_api",password="ci_api")==[],"foreign read")
    admit(k); _,token=claim()
    check(one("SELECT stt.erase(%s,'retention')",(tid,),user="ci_retention",password="ci_retention"),"erase active")
    check(not worker("SELECT stt.complete(%s,%s,'late','ru',0.9,NULL,'{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}')",(tid,token)),"erasure fence")
    quota()

def test_atomicity():
    reset()
    k,tid=register(); admit(k); _,token=claim()
    # Force a failure after attempt update: the complete routine must roll back.
    try:
        worker("SELECT stt.complete(%s,%s,'bad','ru',2.0,NULL,'{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}')",(tid,token))
    except psycopg.errors.CheckViolation:
        pass
    else:
        raise AssertionError("invalid probability accepted")
    check(sql("SELECT status::text,text_result FROM stt.task WHERE id=%s",(tid,))[0]==("PENDING",None),"task rollback")
    check(one("SELECT status FROM stt.attempt WHERE task_id=%s",(tid,))=="STARTED","attempt rollback")
    quota()
    # Expiry while waiting on the global lock must be checked after acquisition.
    sql("UPDATE stt.task SET heartbeat_at=clock_timestamp()-interval '1 second',lease_expires_at=clock_timestamp()+interval '2 seconds' WHERE id=%s",(tid,))
    with connect() as lock:
        lock.execute("BEGIN")
        lock.execute("SELECT 1 FROM stt.quota WHERE scope='global' FOR UPDATE")
        with cf.ThreadPoolExecutor(max_workers=1) as ex:
            f=ex.submit(worker,"SELECT stt.complete(%s,%s,'late','ru',0.9,NULL,'{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}')",(tid,token))
            time.sleep(3)
            lock.execute("COMMIT")
            check(f.result(timeout=10) is False,"post-lock fence")
    quota()

def main():
    for name,group in [("reg","registrar"),("api","api"),("worker","worker"),("recovery","recovery"),("retention","retention")]:
        sql(f"CREATE ROLE ci_{name} LOGIN PASSWORD 'ci_{name}'")
        sql(f"GRANT stt_{group} TO ci_{name}")
    sql("INSERT INTO stt.quota(scope,pending_limit,active_limit) VALUES('client:test',100,2),('client:foreign',100,2)")
    sql("INSERT INTO stt.registration_principal VALUES('ci_reg','test','audio','test/')")
    # The foreign quota remains zero; quota check compares only active test/global scopes.
    evidence=[]
    for fn,ids in [(test_concurrency,["DB-Q04","DB-Q05","DB-Q06"]),(test_retry,["DB-Q07","DB-Q08","DB-Q09"]),(test_roles,["DB-Q03","DB-Q12"]),(test_atomicity,["DB-Q10","DB-Q11"])]:
        fn()
        evidence.append({"test":fn.__name__,"dbChecks":ids,"status":"PASS"})
        print(fn.__name__,"PASS",flush=True)
    with open("db-evidence.json","w",encoding="utf-8") as out:
        json.dump({"commitSha":os.environ.get("GITHUB_SHA"),"workflowRunId":os.environ.get("GITHUB_RUN_ID"),"checks":evidence,"scope":"database only; no integrated FAS acceptance"},out,indent=2)
if __name__=="__main__":
    main()
