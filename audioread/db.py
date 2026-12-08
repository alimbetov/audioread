import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

class Repository:
    def __init__(self, dsn):
        self.dsn = dsn
    def query(self, sql, params=(), *, rows=False):
        with psycopg.connect(self.dsn, row_factory=dict_row, connect_timeout=5,
                             options="-c lock_timeout=2000 -c statement_timeout=5000") as conn:
            cur = conn.execute(sql, params)
            if rows:
                return cur.fetchall()
            row = cur.fetchone()
            return next(iter(row.values())) if row else None
    def admit(self, client, key, bucket, path, config):
        return self.query("SELECT stt.admit(%s,%s,%s,%s,%s)", (client,key,bucket,path,Jsonb(config)))
    def read(self, client, key):
        rows = self.query("SELECT * FROM stt.read_task(%s,%s)", (client,key),rows=True)
        return rows[0] if rows else None
    def retry(self, client, key, command, actor, reason):
        return self.query("SELECT stt.manual_retry(%s,%s,%s,%s,%s)", (client,key,command,actor,reason))
    def claim(self, worker):
        rows = self.query("SELECT * FROM stt.claim(%s)", (worker,), rows=True)
        return rows[0] if rows else None
    def heartbeat(self, task):
        return self.query("SELECT stt.heartbeat(%s,%s)", (task["id"],task["claim_token"]))
    def stage(self, task, stage):
        return self.query("SELECT stt.set_stage(%s,%s,%s)", (task["id"],task["claim_token"],stage))
    def complete(self, task, text, language, probability, diagnostic, metadata):
        return self.query("SELECT stt.complete(%s,%s,%s,%s,%s,%s,%s)",
                          (task["id"],task["claim_token"],text,language,probability,diagnostic,Jsonb(metadata)))
    def fail(self, task, code, retryable):
        return self.query("SELECT stt.fail(%s,%s,%s,%s)", (task["id"],task["claim_token"],code,retryable))
    def ready(self):
        # Verify runtime role can call the actual scoped read function.
        self.read("__readiness__", "00000000-0000-0000-0000-000000000000")
        return True
    def recover(self):
        rows = self.query("SELECT * FROM stt.expired_claims(100)", rows=True)
        return sum(bool(self.query("SELECT stt.recover(%s,%s)", (r["task_id"],r["token"]))) for r in rows)
