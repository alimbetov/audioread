import logging
import shutil
import tempfile
import threading
import time
import uuid
from pathlib import Path
from .settings import Settings
from .db import Repository
from .storage import Storage,TaskError
from .media import prepare
from .engine import Engine

class LostClaim(Exception):pass

def execute(db,storage,engine,s,t):
    lost=threading.Event()
    stop=threading.Event()
    started=time.monotonic()
    def alive():
        if lost.is_set():raise LostClaim()
        if time.monotonic()-started>=14400:raise TaskError("INFERENCE_TIMEOUT",True)
    def renew():
        while not stop.wait(s.heartbeat_seconds):
            try:
                if not db.heartbeat(t):lost.set();return
            except Exception:lost.set();return
    def stage(name):
        alive()
        if not db.stage(t,name):raise LostClaim()
    thread=threading.Thread(target=renew,daemon=True);thread.start()
    try:
        if t["config_snapshot"]!=s.snapshot():raise TaskError("MODEL_UNAVAILABLE",True)
        with tempfile.TemporaryDirectory(prefix=str(t["claim_token"])+"-",dir=s.temp_dir) as tmp:
            src=Path(tmp)/"source.audio";dst=Path(tmp)/"prepared.wav"
            stage("DOWNLOADING");storage.download(t,src,alive)
            metadata=prepare(src,dst,alive,stage)
            stage("TRANSCRIBING")
            text,language,prob,diagnostic=engine.transcribe(dst,alive)
            stage("PERSISTING")
            metadata.update({k:s.snapshot()[k] for k in ("schemaVersion","model","modelRevision","modelSha256","engineVersion")})
            metadata["processingDurationSeconds"]=time.monotonic()-started
            alive()
            if not db.complete(t,text,language,prob,diagnostic,metadata):raise LostClaim()
    except LostClaim:
        logging.warning("claim_lost")
    except TaskError as e:
        if not lost.is_set():db.fail(t,e.code,e.retryable)
    except Exception:
        # Never log raw media, credentials, paths or transcript.
        logging.error("task_execution_failed")
        if not lost.is_set():db.fail(t,"INTERNAL_ERROR",True)
    finally:
        stop.set();thread.join(timeout=6)

def main():
    s=Settings();db=Repository(s.db_dsn);storage=Storage(s);engine=Engine(s)
    s.temp_dir.mkdir(mode=0o700,parents=True,exist_ok=True)
    worker=str(uuid.uuid4())
    while True:
        try:
            if shutil.disk_usage(s.temp_dir).free<1100000000:
                time.sleep(s.poll_seconds);continue
            t=db.claim(worker)
            if t:execute(db,storage,engine,s,t)
            else:time.sleep(s.poll_seconds)
        except Exception:
            logging.error("worker_iteration_failed");time.sleep(s.poll_seconds)
if __name__=="__main__":main()
