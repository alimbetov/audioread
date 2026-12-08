from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field, model_validator
from pathlib import Path
import re

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="STT_", extra="ignore")
    db_dsn: str
    bucket: str = "school-audio"
    jwt_public_key_file: Path
    jwt_issuer: str
    jwt_audience: str
    model_name: str = "tiny"
    model_revision: str
    model_sha256: str
    engine_version: str = "1.1.1"
    model_path: Path = Path("/models/tiny")
    device: str = "cpu"
    compute_type: str = "int8"
    rustfs_endpoint: str = "https://rustfs.internal:9000"
    rustfs_access_key_file: Path = Path("/run/secrets/rustfs_access_key")
    rustfs_secret_key_file: Path = Path("/run/secrets/rustfs_secret_key")
    rustfs_ca_file: Path | None = None
    allow_insecure_dev_storage: bool = False
    temp_dir: Path = Path("/tmp/stt")
    poll_seconds: float = Field(default=2, gt=0)
    heartbeat_seconds: float = Field(default=20, gt=0, lt=40)
    @model_validator(mode="after")
    def validate_runtime(self):
        if not re.fullmatch("[0-9a-f]{64}", self.model_sha256):
            raise ValueError("invalid model digest")
        if self.device not in ("cpu","cuda") or self.compute_type not in ("int8","float16","float32"):
            raise ValueError("invalid compute profile")
        if not self.rustfs_endpoint.startswith("https://") and not (self.allow_insecure_dev_storage and self.rustfs_endpoint.startswith("http://")):
            raise ValueError("TLS required for storage")
        return self
    def snapshot(self):
        return dict(schemaVersion=1, model=self.model_name, modelRevision=self.model_revision,
                    modelSha256=self.model_sha256, device=self.device, computeType=self.compute_type,
                    language="auto", preparationProfile="standard", engineVersion=self.engine_version)
