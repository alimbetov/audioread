import hashlib
import math
from pathlib import Path
from .storage import TaskError

def model_digest(root):
    h=hashlib.sha256()
    for p in sorted(root.rglob("*")):
        if p.is_symlink():raise ValueError("symlink in model")
        if p.is_file():
            h.update(p.relative_to(root).as_posix().encode()+b"\0")
            d=hashlib.sha256()
            with p.open("rb") as f:
                for chunk in iter(lambda:f.read(1024*1024),b""):d.update(chunk)
            h.update(d.digest())
    return h.hexdigest()

class Engine:
    def __init__(self,s):
        from faster_whisper import WhisperModel
        from importlib.metadata import version
        if not s.model_path.is_dir() or model_digest(s.model_path)!=s.model_sha256 or version("faster-whisper")!=s.engine_version:
            raise RuntimeError("MODEL_IDENTITY_MISMATCH")
        self.model=WhisperModel(str(s.model_path),device=s.device,compute_type=s.compute_type,local_files_only=True,cpu_threads=4,num_workers=1)
    def transcribe(self,path,alive):
        segments,info=self.model.transcribe(str(path),language=None,task="transcribe",beam_size=5,vad_filter=True)
        parts=[];size=0
        for seg in segments:
            alive()
            text=seg.text.strip()
            if text:
                size+=len(text.encode("utf-8"))+1
                if size>8000000:raise TaskError("RESULT_TOO_LARGE")
                parts.append(text)
        if not parts:
            # Until silence calibration, do not label arbitrary empty output as success.
            raise TaskError("NO_TRANSCRIPT")
        p=info.language_probability
        if not math.isfinite(p) or not 0<=p<=1:raise TaskError("INVALID_RESULT")
        return "\n".join(parts),info.language,p,None
