import hashlib
import time
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, BotoCoreError

class TaskError(Exception):
    def __init__(self,code,retryable=False):
        super().__init__(code)
        self.code,self.retryable=code,retryable

class Storage:
    def __init__(self,s):
        self.bucket=s.bucket
        self.client=boto3.client("s3",endpoint_url=s.rustfs_endpoint,
            aws_access_key_id=s.rustfs_access_key_file.read_text().strip(),
            aws_secret_access_key=s.rustfs_secret_key_file.read_text().strip(),
            region_name="us-east-1",verify=str(s.rustfs_ca_file) if s.rustfs_ca_file else True,
            config=Config(connect_timeout=10,read_timeout=60,retries={"total_max_attempts":2},s3={"addressing_style":"path"}))
    def download(self,t,path,alive):
        if t["bucket"]!=self.bucket:raise TaskError("SOURCE_VERSION_MISMATCH")
        args={"Bucket":self.bucket,"Key":t["file_path"]}
        if t.get("source_version_id"):args["VersionId"]=t["source_version_id"]
        digest=hashlib.sha256()
        count=0
        deadline=time.monotonic()+300
        try:
            r=self.client.get_object(**args)
            with r["Body"] as body:
                if t.get("source_version_id") and r.get("VersionId")!=t["source_version_id"]:raise TaskError("SOURCE_VERSION_MISMATCH")
                if r["ContentLength"]!=t["source_size_bytes"]:raise TaskError("SOURCE_VERSION_MISMATCH")
                with path.open("xb") as f:
                    for chunk in body.iter_chunks(1024*1024):
                        alive()
                        if time.monotonic()>deadline:raise TaskError("STORAGE_TIMEOUT",True)
                        count+=len(chunk)
                        if count>500000000 or count>t["source_size_bytes"]:raise TaskError("FILE_TOO_LARGE")
                        digest.update(chunk);f.write(chunk)
            if count!=t["source_size_bytes"]:raise TaskError("STORAGE_TIMEOUT",True)
            if t.get("source_sha256") and digest.hexdigest()!=t["source_sha256"]:raise TaskError("SOURCE_VERSION_MISMATCH")
        except ClientError as e:
            status=e.response.get("ResponseMetadata",{}).get("HTTPStatusCode")
            if status==404:raise TaskError("SOURCE_NOT_FOUND") from None
            if status==403:raise TaskError("STORAGE_ACCESS_DENIED") from None
            raise TaskError("STORAGE_UNAVAILABLE",True) from None
        except BotoCoreError:raise TaskError("STORAGE_UNAVAILABLE",True) from None
