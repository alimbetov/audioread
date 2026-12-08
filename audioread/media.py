import json
import os
import subprocess
import time
import wave
from .storage import TaskError

# Local-only protocol is necessary but NOT a full OS sandbox. See deployment gates.
ALLOWED={"wav":{"pcm_s16le","pcm_s24le","pcm_f32le"},"mp3":{"mp3"},"mov":{"aac","pcm_s16le"},
         "aac":{"aac"},"ogg":{"vorbis","opus"},"flac":{"flac"},"asf":{"wmav2"},
         "amr":{"amr_nb","amr_wb"},"matroska":{"opus","vorbis"}}
DEMUXERS="wav,mp3,mov,aac,ogg,flac,asf,amr,matroska,webm"
def run(args,timeout,alive,code,output=None):
    # Bounded stdout/stderr on disk; kill subprocess on lease loss or limit.
    import tempfile
    with tempfile.TemporaryFile() as out:
        with subprocess.Popen(args,stdin=subprocess.DEVNULL,stdout=out,stderr=subprocess.DEVNULL,
                              env={"PATH":os.environ.get("PATH","/usr/bin:/bin"),"LANG":"C"},start_new_session=True) as p:
            try:
                deadline=time.monotonic()+timeout
                while p.poll() is None:
                    alive()
                    if time.monotonic()>deadline:raise TaskError("AUDIO_CONVERSION_TIMEOUT",True)
                    if os.fstat(out.fileno()).st_size>1048576 or (output and output.exists() and output.stat().st_size>400000000):
                        raise TaskError("PREPARED_FILE_TOO_LARGE")
                    time.sleep(.05)
                if p.returncode:raise TaskError(code)
                if os.fstat(out.fileno()).st_size>1048576:raise TaskError(code)
                out.seek(0);return out.read()
            finally:
                if p.poll() is None:
                    p.kill();p.wait()
def prepare(source,target,alive,stage):
    common=["-protocol_whitelist","file,pipe","-format_whitelist",DEMUXERS]
    stage("ANALYZING_MEDIA")
    raw=run(["ffprobe","-v","error",*common,"-show_format","-show_streams","-of","json",str(source)],30,alive,"MEDIA_PROBE_FAILED")
    try:
        m=json.loads(raw);f=m["format"]["format_name"].split(",")[0]
        a=next(x for x in m["streams"] if x["codec_type"]=="audio")
    except StopIteration:raise TaskError("NO_AUDIO_STREAM")
    except (ValueError,KeyError,TypeError):raise TaskError("MEDIA_PROBE_FAILED")
    stage("VALIDATING_SOURCE")
    codec=a.get("codec_name")
    if codec not in ALLOWED.get(f,set()):raise TaskError("UNSUPPORTED_FORMAT")
    stage("CONVERTING_AUDIO")
    # Always convert in initial vertical slice; compatible bypass remains a gate.
    run(["ffmpeg","-nostdin","-hide_banner","-loglevel","error","-xerror",*common,"-i",str(source),
         "-map","0:a:0","-vn","-sn","-dn","-ac","1","-ar","16000","-c:a","pcm_s16le","-f","wav","-n",str(target)],600,alive,"AUDIO_CONVERSION_FAILED",target)
    stage("VALIDATING_PREPARED_AUDIO")
    try:
        with wave.open(str(target),"rb") as w:
            frames=w.getnframes()
            if (w.getnchannels(),w.getsampwidth(),w.getframerate())!=(1,2,16000):raise TaskError("AUDIO_VALIDATION_FAILED")
            if frames>172800000:raise TaskError("AUDIO_TOO_LONG")
            if frames<=0:raise TaskError("AUDIO_VALIDATION_FAILED")
            actual=0
            while data:=w.readframes(16000*30):
                alive();actual+=len(data)//2
            if actual!=frames:raise TaskError("AUDIO_VALIDATION_FAILED")
    except (wave.Error,EOFError):raise TaskError("AUDIO_VALIDATION_FAILED")
    return dict(sourceFormat=f,sourceCodec=codec,audioDurationSeconds=frames/16000,
                preparedSampleRate=16000,preparedChannels=1,preparedCodec="pcm_s16le",conversionPerformed=True,
                ffmpegVersion=run(["ffmpeg","-version"],10,alive,"FFMPEG_UNAVAILABLE").decode().splitlines()[0][:128])
