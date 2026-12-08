from datetime import datetime,timezone,timedelta
from types import SimpleNamespace
from uuid import uuid4
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization
from fastapi.testclient import TestClient
from audioread.api import create_app

def test_db_first_api(tmp_path):
    private=rsa.generate_private_key(public_exponent=65537,key_size=2048)
    pub=tmp_path/"public.pem"
    pub.write_bytes(private.public_key().public_bytes(serialization.Encoding.PEM,serialization.PublicFormat.SubjectPublicKeyInfo))
    s=SimpleNamespace(jwt_public_key_file=pub,jwt_issuer="test",jwt_audience="stt",bucket="audio",snapshot=lambda:{})
    key=uuid4()
    row=dict(idempotency_key=key,status="INIT",attempt_count=0,created_at=datetime.now(timezone.utc),original_file_name="a.mp3",file_path="test/a.mp3")
    class DB:
        def admit(self,c,k,b,p,config):
            if c!="test" or k!=key:return "NOT_FOUND"
            if p!=row["file_path"]:return "CONFLICT"
            if row["status"]=="INIT":row["status"]="PENDING"
            return row["status"]
        def read(self,c,k):return row if c=="test" and k==key else None
    client=TestClient(create_app(s,DB()))
    def auth(c="test",roles=None):
        token=jwt.encode(dict(sub="user",client_id=c,roles=roles or ["STT_SUBMIT","STT_READ"],iss="test",aud="stt",exp=datetime.now(timezone.utc)+timedelta(minutes=5)),private,algorithm="RS256")
        return {"Authorization":"Bearer "+token}
    url="/api/v1/transcriptions"
    payload=dict(idempotencyKey=str(key),filePath="test/a.mp3")
    assert client.post(url,json=payload).status_code==401
    assert client.post(url,json=payload,headers=auth()).status_code==202
    assert client.post(url,json=payload,headers=auth()).status_code==202
    assert client.post(url,json=dict(payload,filePath="../a"),headers=auth()).status_code==422
    assert client.get(f"{url}/{key}/file",headers=auth()).status_code==409
    assert client.get(f"{url}/{key}",headers=auth("foreign")).status_code==404
    row.update(status="COMPLETED",text_result="Привет, әлем!",language="ru",language_probability=.9,completed_at=datetime.now(timezone.utc))
    assert client.get(f"{url}/{key}",headers=auth()).json()["text"]==row["text_result"]
    assert client.get(f"{url}/{key}/file",headers=auth()).content==row["text_result"].encode()
    assert client.post(url,json=payload,headers=auth()).status_code==200
    row.update(purged_at=datetime.now(timezone.utc),text_result=None)
    assert client.get(f"{url}/{key}",headers=auth()).status_code==410
