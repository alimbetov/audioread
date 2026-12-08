"""Additional real PostgreSQL checks; run after deep.py."""
import uuid
import json
import psycopg
from deep import sql,one,check,reset,register,admit,claim,worker,parallel,connect
CONFIG=json.loads('''{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","device":"cpu","computeType":"int8","language":"auto","preparationProfile":"standard","engineVersion":"ci-test"}''')
META=json.loads('''{"schemaVersion":1,"model":"tiny","modelRevision":"ci-test","modelSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engineVersion":"ci-test","ffmpegVersion":"ci-test","sourceFormat":"mp3","sourceCodec":"mp3","audioDurationSeconds":1,"processingDurationSeconds":1,"preparedSampleRate":16000,"preparedChannels":1,"preparedCodec":"pcm_s16le","conversionPerformed":true}''')
def run():
    reset()
    check(one("SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname='stt'")=="stt_owner","schema owner")
    check(one("SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='stt' AND pg_get_userbyid(p.proowner)<>'stt_owner'")==0,"routine ownership")
    check(not one("SELECT rolcanlogin OR rolsuper FROM pg_roles WHERE rolname='stt_owner'"),"owner privileges")
    k,tid=register()
    try:
        one("SELECT stt.admit('test',%s,'audio',%s,'{}')",(k,f"test/{k}.mp3"),user="ci_api",password="ci_api")
    except psycopg.Error:
        pass
    else:
        raise AssertionError("invalid config accepted")
    check(one("SELECT status::text FROM stt.task WHERE id=%s",(tid,))=="INIT","invalid config rollback")
    admit(k); _,token=claim()
    try:
        worker("SELECT stt.complete(%s,%s,'bad','ru',0.9,NULL,'{}')",(tid,token))
    except psycopg.errors.CheckViolation:
        pass
    else:
        raise AssertionError("invalid metadata accepted")
    check(one("SELECT status FROM stt.attempt WHERE task_id=%s",(tid,))=="STARTED","metadata rollback")
    check(worker("SELECT stt.complete(%s,%s,'text','ru',0.9,NULL,%s::jsonb)",(tid,token,json.dumps(META))),"valid metadata")
    check(one("SELECT stt.erase(%s,'retention')",(tid,),user="ci_retention",password="ci_retention"),"erase")
    check(one("SELECT purged_at IS NOT NULL AND file_path IS NULL AND source_sha256 IS NULL AND config_snapshot IS NULL AND result_metadata IS NULL AND text_result IS NULL FROM stt.task WHERE id=%s",(tid,)),"tombstone")
    check(one("SELECT count(*) FROM stt.attempt WHERE task_id=%s",(tid,))==0,"attempt erasure")
    reset()
    sql("CREATE ROLE ci_reg2 LOGIN PASSWORD 'ci_reg2'")
    sql("GRANT stt_registrar TO ci_reg2")
    sql("INSERT INTO stt.registration_principal VALUES('ci_reg2','foreign','audio','foreign/')")
    sql("UPDATE stt.quota SET pending_limit=4,active_limit=4,last_claim_at=NULL WHERE scope='global'")
    sql("UPDATE stt.quota SET last_claim_at=NULL WHERE scope<>'global'")
    keys=[register()[0] for _ in range(6)]
    others=[]
    for _ in range(6):
        x=uuid.uuid4()
        one("SELECT stt.register_task(%s,'audio',%s,'a.mp3',10,NULL,%s)",(x,f"foreign/{x}.mp3","b"*64),user="ci_reg2",password="ci_reg2")
        others.append(x)
    def submit_other(x):
        return one("SELECT stt.admit('foreign',%s,'audio',%s,%s::jsonb)",(x,f"foreign/{x}.mp3",json.dumps(CONFIG)),user="ci_api",password="ci_api")
    # Establish eligible work for both clients before saturating global capacity.
    check(admit(keys[0])=="PENDING" and submit_other(others[0])=="PENDING","both tenants")
    res=parallel(10,lambda i:admit(keys[1+i//2]) if i%2==0 else submit_other(others[1+i//2]))
    check(res.count("PENDING")==2 and res.count("GLOBAL_QUOTA")==8,"global cap")
    a=claim(); b=claim()
    check(a and b,"two claims")
    clients=[one("SELECT client_id FROM stt.task WHERE id=%s",(x[0],)) for x in (a,b)]
    check(len(set(clients))==2,"fair first claims")
    check(one("SELECT pending_count FROM stt.quota WHERE scope='global'")==4,"global pending")
    print("R4 metadata, owner, tombstone, global quota and fairness PASS")
    import os
    with open("db-final-evidence.json","w") as f:
        json.dump({"commitSha":os.environ.get("GITHUB_SHA"),"workflowRunId":os.environ.get("GITHUB_RUN_ID"),"checks":["typed metadata","owner","tombstone","global quota","fairness"],"status":"PASS"},f,indent=2)
if __name__=="__main__":run()
