import json
import re
import uuid
from pathlib import Path
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
import jwt
import psycopg
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
from .settings import Settings
from .db import Repository

class Submit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    idempotencyKey: uuid.UUID
    filePath: str = Field(min_length=1,max_length=1024)
    @field_validator("filePath")
    @classmethod
    def valid_path(cls,v):
        if len(v.encode("utf-8"))>1024 or any(ord(c)<32 or ord(c)==127 for c in v) or "\\" in v or any(s in ("",".","..") for s in v.split("/")) or re.search(r"^[A-Za-z][A-Za-z0-9+.-]*:|%(?:2f|5c|2e)",v,re.I):
            raise ValueError("invalid object key")
        return v

class Retry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str = Field(min_length=1,max_length=256)

class Problem(Exception):
    def __init__(self,status,code):
        self.status,self.code=status,code

def status_dto(t):
    def date(k):
        return t[k].isoformat() if t.get(k) else None
    erased = t.get("purged_at") is not None
    return dict(idempotencyKey=str(t["idempotency_key"]),status=t["status"],
                processingStage=t.get("stage"),attemptCount=t["attempt_count"],
                retryCount=max(0,t["attempt_count"]-1),createdAt=date("created_at"),
                admittedAt=date("admitted_at"),startedAt=date("started_at"),completedAt=date("completed_at"),
                failedAt=date("failed_at"),nextAttemptAt=date("next_attempt_at"),
                diagnosticCode=None if erased else t.get("diagnostic_code"),
                error=None if erased or not t.get("error_code") else dict(code=t["error_code"],message=t["error_code"],retryable=bool(t.get("error_retryable"))),
                resultAvailable=t["status"]=="COMPLETED" and not erased)

def result_dto(t):
    d=status_dto(t)
    m=t.get("result_metadata") or {}
    d.update(originalFileName=t.get("original_file_name"),filePath=t.get("file_path"),
             language=t.get("language"),languageProbability=t.get("language_probability"),
             modelName=m.get("model"),modelRevision=m.get("modelRevision"),
             audioDurationSeconds=m.get("audioDurationSeconds"),processingDurationSeconds=m.get("processingDurationSeconds"),
             text=t.get("text_result") if d["resultAvailable"] else None)
    return d

def create_app(settings=None,repo=None):
    s=settings or Settings()
    db=repo or Repository(s.db_dsn)
    public_key=s.jwt_public_key_file.read_text()
    app=FastAPI(title="AudioRead",docs_url=None,redoc_url=None,openapi_url=None)
    @app.middleware("http")
    async def headers(request,call_next):
        request.state.request_id=str(uuid.uuid4())
        response=await call_next(request)
        response.headers["X-Request-Id"]=request.state.request_id
        response.headers["Cache-Control"]="no-store"
        return response
    def problem(request,status,code):
        h={}
        if status==401:h["WWW-Authenticate"]="Bearer"
        if status in (429,503):h["Retry-After"]="5"
        return JSONResponse(dict(type="about:blank",title=code,status=status,code=code,detail=code,requestId=request.state.request_id),
                            status_code=status,media_type="application/problem+json",headers=h)
    @app.exception_handler(Problem)
    async def handle(request,exc):
        return problem(request,exc.status,exc.code)
    @app.exception_handler(RequestValidationError)
    async def validation(request,exc):
        return problem(request,422,"VALIDATION_FAILED")
    @app.exception_handler(psycopg.Error)
    async def database_error(request,exc):
        return problem(request,503,"DATABASE_UNAVAILABLE")
    @app.exception_handler(Exception)
    async def unexpected(request,exc):
        return problem(request,500,"INTERNAL_ERROR")
    def auth(request,role):
        h=request.headers.get("Authorization","")
        if not h.startswith("Bearer "):raise Problem(401,"AUTH_REQUIRED")
        try:
            p=jwt.decode(h[7:],public_key,algorithms=["RS256"],issuer=s.jwt_issuer,audience=s.jwt_audience,
                         options={"require":["exp","iss","aud","sub","client_id"]})
        except jwt.PyJWTError:raise Problem(401,"INVALID_TOKEN")
        client=p.get("client_id")
        if not isinstance(client,str) or not client or len(client)>128:raise Problem(401,"INVALID_TOKEN")
        roles=p.get("roles",[])
        if not isinstance(roles,list) or role not in roles:raise Problem(403,"FORBIDDEN")
        return client,p["sub"]
    async def body(request,cls):
        if request.headers.get("content-type","").split(";")[0].strip().lower()!="application/json":raise Problem(415,"UNSUPPORTED_MEDIA_TYPE")
        buf=bytearray()
        async for chunk in request.stream():
            buf.extend(chunk)
            if len(buf)>8192:raise Problem(413,"BODY_TOO_LARGE")
        def pairs(items):
            d={}
            for k,v in items:
                if k in d:raise ValueError("duplicate")
                d[k]=v
            return d
        try: data=json.loads(buf,object_pairs_hook=pairs)
        except (ValueError,UnicodeError):raise Problem(400,"MALFORMED_JSON")
        try:return cls.model_validate(data)
        except ValidationError:raise Problem(422,"VALIDATION_FAILED")
    def admission(key,state):
        errors={"NOT_FOUND":404,"CONFLICT":409,"GONE":410,"CLIENT_QUOTA":429,"GLOBAL_QUOTA":503}
        if state in errors:raise Problem(errors[state],state)
        if state not in ("PENDING","COMPLETED","FAILED"):raise Problem(500,"UNKNOWN_STATE")
        url=f"/api/v1/transcriptions/{key}/status"
        return JSONResponse(dict(idempotencyKey=str(key),status=state,statusUrl=url),status_code=202 if state=="PENDING" else 200,headers={"Location":url} if state=="PENDING" else {})
    def read(request,key,*,retained=False):
        c,_=auth(request,"STT_READ")
        t=db.read(c,key)
        if not t:raise Problem(404,"NOT_FOUND")
        if retained and t.get("purged_at"):raise Problem(410,"GONE")
        return t
    from starlette.concurrency import run_in_threadpool
    @app.post("/api/v1/transcriptions")
    async def submit(request:Request):
        c,_=auth(request,"STT_SUBMIT")
        d=await body(request,Submit)
        state=await run_in_threadpool(db.admit,c,d.idempotencyKey,s.bucket,d.filePath,s.snapshot())
        return admission(d.idempotencyKey,state)
    @app.get("/api/v1/transcriptions/{key}/status")
    def status(request:Request,key:uuid.UUID):
        return status_dto(read(request,key))
    @app.get("/api/v1/transcriptions/{key}")
    def result(request:Request,key:uuid.UUID):
        return result_dto(read(request,key,retained=True))
    @app.get("/api/v1/transcriptions/{key}/file")
    def txt(request:Request,key:uuid.UUID):
        t=read(request,key,retained=True)
        if t["status"]!="COMPLETED":raise Problem(409,"NOT_COMPLETED")
        return Response(t["text_result"].encode("utf-8"),media_type="text/plain",headers={"Content-Disposition":f'attachment; filename="{key}.txt"'})
    @app.post("/api/v1/transcriptions/{key}/retry")
    async def retry(request:Request,key:uuid.UUID):
        c,actor=auth(request,"STT_RETRY")
        try:command=uuid.UUID(request.headers.get("Idempotency-Key",""))
        except ValueError:raise Problem(422,"INVALID_COMMAND_KEY")
        d=await body(request,Retry)
        return admission(key,await run_in_threadpool(db.retry,c,key,command,actor,d.reason))
    @app.get("/health/live")
    def live():return {"status":"UP"}
    @app.get("/health/ready")
    def ready():
        db.ready()
        return {"status":"UP"}
    @app.get("/metrics")
    def metrics(request:Request):
        auth(request,"STT_MONITOR")
        return Response(generate_latest(),media_type=CONTENT_TYPE_LATEST)
    return app
