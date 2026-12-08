# AudioRead / SCHOOL-STT-SERVICE — консолидированное ТЗ v2.0

Дата: 2026-12-08. Статус: кандидат архитектурного baseline, требует утверждения владельцем; не подтверждение реализации. Разделы 23–34 нормативно уточняют разделы 1–22; при конфликте применяются более конкретные правила v2.0. Репозиторий: alimbetov/audioread.

## 1. Цель и границы
Автономный сервис преобразует аудио и аудиодорожки видео из RustFS в текст на исходном языке с помощью локального Faster-Whisper. School Web App загружает исходник, генерирует UUID idempotencyKey, регистрирует запись INIT и вызывает API. STT не принимает бинарные файлы через HTTP, не изменяет RustFS, не переводит, не пересказывает и не генерирует конспекты. PostgreSQL хранит задачу, очередь и результат. TXT формируется по запросу из БД (P1), имя <idempotencyKey>.txt, UTF-8.

## 2. Архитектура и стек
Python 3.12, FastAPI/Uvicorn, Pydantic Settings, Psycopg 3, Alembic, Boto3, FFmpeg/FFprobe, PyAV, Faster-Whisper/CTranslate2, Prometheus, Pytest/Testcontainers, Docker Compose CPU/GPU, GitHub Actions, OpenAPI 3.1. Версии фиксируются после проверки совместимости. Упрощённая hexagonal architecture: domain, application, ports, infrastructure, api, worker. API и Worker — отдельные процессы; API не загружает ML-модель. PostgreSQL persistent queue; RabbitMQ/Kafka не нужны для MVP. Модель загружается один раз на Worker, offline model cache, фиксированная ревизия.

```mermaid
sequenceDiagram
 participant APP as School Web App
 participant S3 as RustFS
 participant DB as PostgreSQL
 participant API as STT API
 participant W as Worker
 participant AI as Whisper
 APP->>S3: Upload immutable audio
 APP->>DB: Register INIT
 APP->>API: POST idempotencyKey + filePath
 API->>DB: Atomic INIT to PENDING
 API-->>APP: 202 Accepted
 W->>DB: Claim + lease
 W->>S3: GetObject
 S3-->>W: Original media
 W->>W: Probe, validate, prepare WAV
 W->>AI: Detect language and transcribe
 AI-->>W: Text + metadata
 W->>DB: Atomic text + COMPLETED
 APP->>API: GET status/result
 API-->>APP: Result
```

## 3. REST contract
Bearer JWT / service account. Client identity from verified token, not JSON. Fixed bucket from configuration; filePath is exact S3 object key, not URL. UUID required; path 1–1024 UTF-8 bytes. No arbitrary hostname, credentials, traversal or remote protocols.

| OperationId | Method | Path | Priority |
|---|---|---|---|
| submitTranscription | POST | /api/v1/transcriptions | P0 |
| getTranscriptionStatus | GET | /api/v1/transcriptions/{key}/status | P0 |
| getTranscriptionResult | GET | /api/v1/transcriptions/{key} | P0 |
| downloadTranscription | GET | /api/v1/transcriptions/{key}/file | P1 |
| retryTranscription | POST | /api/v1/transcriptions/{key}/retry | P0 |
| getLiveness | GET | /health/live | P0 |
| getReadiness | GET | /health/ready | P0 |
| getMetrics | GET | /metrics | P0 |

POST request:
```json
{"idempotencyKey":"550e8400-e29b-41d4-a716-446655440000","filePath":"lessons/2026/12/08/lesson-001.mp3"}
```
202 after committed admission:
```json
{"idempotencyKey":"550e8400-e29b-41d4-a716-446655440000","status":"PENDING","statusUrl":"/api/v1/transcriptions/550e8400-e29b-41d4-a716-446655440000/status"}
```
GET status: key, status, processingStage, retryCount, createdAt, startedAt, completedAt, error; never full text. GET result: same plus originalFileName, filePath, language, languageProbability, modelName, audioDurationSeconds, processingDurationSeconds, text (null before COMPLETED). Dates ISO-8601 UTC. TXT: text/plain; charset=UTF-8, Content-Disposition attachment; filename="<key>.txt"; non-completed returns 409. POST retry authorized FAILED only, bounded new retry budget explicitly audited; no retry of COMPLETED.

HTTP: 200 for reads and existing terminal task, 202 for accepted/pending, 400 malformed request, 401 unauthenticated, 403 missing role, 404 missing/foreign key, 409 path mismatch or invalid transition, 413 request size, 422 DTO validation, 429 rate limit, 500 unexpected, 503 DB/admission unavailable. Async failures recorded in DB, not original response. Stable error code and sanitized message.

## 4. State machine and idempotency
INIT → PENDING → COMPLETED or FAILED. PENDING → PENDING for retry. FAILED → PENDING only via authorized manual retry. COMPLETED immutable. Processing stages: QUEUED, CLAIMED, DOWNLOADING, ANALYZING_MEDIA, VALIDATING_SOURCE, EXTRACTING_AUDIO, CONVERTING_AUDIO, NORMALIZING_AUDIO, VALIDATING_PREPARED_AUDIO, DETECTING_LANGUAGE, TRANSCRIBING, PERSISTING, RETRY_WAIT. Stages only when actually observable. Duplicate POST same key/path returns current state, no new processing; different path 409; foreign key 404. API commits before returning 202.
```sql
UPDATE stt.transcription_task
SET status='PENDING', processing_stage='QUEUED',
    next_attempt_at=now(), updated_at=now()
WHERE idempotency_key=:key AND client_id=:client
  AND bucket=:configured_bucket AND file_path=:path AND status='INIT'
RETURNING id, idempotency_key, status;
```
Zero rows: reread scoped record and classify. Source identity is immutable (version ID or registered SHA-256); ETag alone not content hash. At-least-once computation under crash; exactly one valid publication via fencing. Never claim exactly-once inference.

## 5. PostgreSQL schema baseline
```sql
CREATE SCHEMA IF NOT EXISTS stt;
CREATE TABLE stt.transcription_task (
 id UUID PRIMARY KEY,
 idempotency_key UUID NOT NULL UNIQUE,
 client_id VARCHAR(128) NOT NULL,
 bucket VARCHAR(128) NOT NULL,
 file_path TEXT NOT NULL CHECK(octet_length(file_path) BETWEEN 1 AND 1024),
 original_file_name TEXT NOT NULL,
 source_version_id TEXT, source_etag TEXT, source_sha256 VARCHAR(64),
 source_size_bytes BIGINT,
 status VARCHAR(16) NOT NULL DEFAULT 'INIT'
   CHECK(status IN ('INIT','PENDING','COMPLETED','FAILED')),
 processing_stage VARCHAR(32),
 requested_language VARCHAR(16), language VARCHAR(16),
 language_probability DOUBLE PRECISION CHECK(language_probability BETWEEN 0 AND 1),
 transcription_text TEXT, diagnostic_code VARCHAR(64),
 model_name VARCHAR(64), model_revision VARCHAR(128), engine_version VARCHAR(64),
 audio_duration_seconds DOUBLE PRECISION, processing_duration_seconds DOUBLE PRECISION,
 retry_count INTEGER NOT NULL DEFAULT 0 CHECK(retry_count>=0),
 attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count>=0),
 max_attempts INTEGER NOT NULL DEFAULT 3 CHECK(max_attempts>0),
 next_attempt_at TIMESTAMPTZ,
 worker_id VARCHAR(128), claim_token UUID,
 heartbeat_at TIMESTAMPTZ, lease_expires_at TIMESTAMPTZ,
 error_code VARCHAR(64), error_message TEXT,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 started_at TIMESTAMPTZ, completed_at TIMESTAMPTZ, failed_at TIMESTAMPTZ,
 source_format VARCHAR(64), source_codec VARCHAR(64),
 source_sample_rate INTEGER, source_channels INTEGER, source_bitrate BIGINT,
 prepared_format VARCHAR(32), prepared_codec VARCHAR(32),
 prepared_sample_rate INTEGER, prepared_channels INTEGER, prepared_size_bytes BIGINT,
 conversion_required BOOLEAN, conversion_performed BOOLEAN,
 conversion_duration_seconds DOUBLE PRECISION,
 preprocessing_profile VARCHAR(32), audio_preparation_version VARCHAR(64),
 audio_prepared_at TIMESTAMPTZ,
 CHECK(status<>'COMPLETED' OR
   (transcription_text IS NOT NULL AND completed_at IS NOT NULL AND claim_token IS NULL))
);
CREATE INDEX idx_stt_pending_queue ON stt.transcription_task(next_attempt_at,created_at,id)
 WHERE status='PENDING' AND claim_token IS NULL;
CREATE INDEX idx_stt_expired_lease ON stt.transcription_task(lease_expires_at)
 WHERE status='PENDING' AND claim_token IS NOT NULL;
CREATE INDEX idx_stt_client_created ON stt.transcription_task(client_id,created_at DESC);
CREATE TABLE stt.transcription_attempt (
 id UUID PRIMARY KEY, task_id UUID NOT NULL REFERENCES stt.transcription_task(id),
 attempt_number INTEGER NOT NULL, claim_token UUID NOT NULL UNIQUE,
 worker_id VARCHAR(128) NOT NULL,
 status VARCHAR(16) NOT NULL CHECK(status IN ('STARTED','COMPLETED','FAILED','EXPIRED')),
 started_at TIMESTAMPTZ NOT NULL DEFAULT now(), completed_at TIMESTAMPTZ,
 processing_duration_seconds DOUBLE PRECISION, error_code VARCHAR(64), error_message TEXT,
 UNIQUE(task_id,attempt_number)
);
```
Migration ownership STT; external registration via restricted DB function/interface; no arbitrary writes by main app. Source fields immutable after registration. Enforce lease consistency, nonnegative durations and size constraints in implementation. Manual retry extends authorized attempt budget without resetting monotonic attempt numbering.

## 6. Worker, concurrency and recovery
```sql
WITH candidate AS (
 SELECT id FROM stt.transcription_task
 WHERE status='PENDING' AND claim_token IS NULL
   AND next_attempt_at<=now() AND attempt_count<max_attempts
 ORDER BY next_attempt_at,created_at,id
 FOR UPDATE SKIP LOCKED LIMIT 1
)
UPDATE stt.transcription_task t
SET worker_id=:worker, claim_token=:token, heartbeat_at=now(),
 lease_expires_at=now()+interval '120 seconds',
 started_at=coalesce(started_at,now()), attempt_count=attempt_count+1,
 processing_stage='CLAIMED', updated_at=now()
FROM candidate WHERE t.id=candidate.id RETURNING t.*;
```
Create attempt STARTED in same transaction. Short transactions only; no DB transaction during download, conversion or inference. Heartbeat independent of ML, every 20s, conditional on matching token, PENDING and unexpired lease. Zero updated rows means lost ownership; stop/discard output. Poll every 2s; recovery every 30s; lease 120s; concurrency one task per Worker initially; graceful shutdown 60s. Recovery atomically expires old attempt, releases claim and schedules retry or FAILED. All stage updates and finalization fenced. Completion transaction:
```sql
UPDATE stt.transcription_task SET
 transcription_text=:text, language=:language, language_probability=:probability,
 model_name=:model, model_revision=:revision, engine_version=:engine,
 audio_duration_seconds=:duration, processing_duration_seconds=:processing,
 status='COMPLETED', processing_stage=NULL, completed_at=now(), updated_at=now(),
 worker_id=NULL, claim_token=NULL, heartbeat_at=NULL, lease_expires_at=NULL,
 next_attempt_at=NULL,error_code=NULL,error_message=NULL
WHERE id=:id AND status='PENDING' AND claim_token=:token AND lease_expires_at>now()
RETURNING id;
```
Persist preparation metadata and attempt COMPLETED in same transaction; rollback on any failure. Recovery covers crash after claim/download/decode/inference/before commit and after commit; concurrent recoverers cannot double release. Automatic max 3 attempts including first, delays 1min and 5min + jitter; temporary errors keep PENDING with RETRY_WAIT. Permanent/exhausted → FAILED. Uncertain commit outcome reread database, do not blindly overwrite.

## 7. RustFS integration
GetObject/HeadObject and versioned read if required, fixed bucket; deny PutObject/DeleteObject/CreateBucket/DeleteBucket; no ListObjects needed. Scope to authorized prefix. Verify TLS, configured endpoint only, credentials via secret files; connection timeout 10s, read timeout 60s. Stream to private unique directory /tmp/stt/{claimToken}/source.audio; bound actual bytes as well as reported size. Verify registered SHA-256 or version ID. Object must not change; no original writes. Clean temp files after success/failure and reclaim abandoned directories only after verifying no active owner. No original filename as local filesystem path.

## 8. Audio Preparation & Normalization Engine (P0)
Mandatory independent Media Probe → Validation → Extraction/Conversion if needed → Output validation → Whisper. Detect actual format and codec using ffprobe, never trust extension or MIME. Canonical intermediate WAV PCM signed 16-bit little-endian, mono, 16000 Hz, 256 kbps (32000 bytes/s). If already compatible and valid, reuse source without encoding. Check entire audio is decodable; probe alone is insufficient. Default first audio stream; explicit track selection P1. No audio stream → FAILED. Source remains unchanged.

P0 input: WAV, MP3, M4A, AAC, OGG, OPUS, FLAC, WMA, AMR, WebM, MP4, MOV. P1: MKV, AVI, 3GP, MPEG, AIFF. Each container/codec combination needs runtime evidence.
```bash
ffprobe -v error -show_format -show_streams -of json source.audio
ffmpeg -nostdin -hide_banner -loglevel error -xerror \
 -i source.audio -map 0:a:0 -vn -sn -dn -ac 1 -ar 16000 \
 -c:a pcm_s16le -f wav -y prepared.wav
```
Illustrative command; production must use argument arrays without shell, restricted allowed demuxers/protocols, no external URLs or playlists, isolated filesystem/network, bounded subprocess output, deadline, process termination, resource/disk quotas and actual decoded duration limits. Validate output with ffprobe and decoding, reject partial files; check audio duration before and during decode (metadata untrusted). Do not silently truncate. Temporary paths isolated per token. Source 500 MB, output 400 MB, duration 10800s, probe 30s, conversion 600s, temp quota 10240 MB (configurable). 180min WAV ~345.6 MB. Reserve source + prepared + overhead per active worker.
Profiles: STANDARD P0 (no aggressive filtering); ENHANCED, CLASSROOM, TELEPHONY P1 (loudness/noise reduction only after measured quality improvement). Persist source/prepared format, codec, sample rate, channels, bitrate, size, conversion flags/time/profile/version. No redundant conversion for compatible audio.

## 9. Whisper engine
Default auto language, task=transcribe, beam_size=5, VAD=true. RU/KK/EN P0, ZH and mixed speech P1. Save original-language text in UTF-8, no semantic rewriting. Silence: empty string and diagnostic NO_SPEECH, no invented speech. Iterate segments to completion before publication; language confidence is model estimate. Model load once; CPU int8 and CUDA float16 profiles, local model files only, pinned revisions. Development tiny; CPU small/medium/large-v3; GPU large-v3-turbo or large-v3. Production model chosen by benchmark, not assumed quality.
```python
segments, info = model.transcribe(str(prepared_path), language=None,
    task="transcribe", beam_size=5, vad_filter=True)
text = "\n".join(s.text.strip() for s in segments if s.text.strip())
```

## 10. Error classification
Permanent: TASK_NOT_FOUND, IDEMPOTENCY_CONFLICT, SOURCE_NOT_FOUND, SOURCE_VERSION_MISMATCH, STORAGE_ACCESS_DENIED, FILE_TOO_LARGE, AUDIO_TOO_LONG, UNSUPPORTED_FORMAT, AUDIO_CORRUPTED, AUDIO_DECODE_FAILED, NO_AUDIO_STREAM, UNSUPPORTED_CODEC, UNSUPPORTED_CONTAINER, AUDIO_VALIDATION_FAILED, PREPARED_FILE_TOO_LARGE.
Retryable: STORAGE_UNAVAILABLE, STORAGE_TIMEOUT, MODEL_UNAVAILABLE, INFERENCE_TIMEOUT, DATABASE_UNAVAILABLE, WORKER_LEASE_EXPIRED, AUDIO_CONVERSION_TIMEOUT, TEMP_STORAGE_EXHAUSTED, FFMPEG_UNAVAILABLE, FFPROBE_UNAVAILABLE.
Classify by cause and bounded policy: MEDIA_PROBE_FAILED, AUDIO_CONVERSION_FAILED, AUDIO_NORMALIZATION_FAILED, GPU_OUT_OF_MEMORY, TRANSCRIPTION_FAILED, INTERNAL_ERROR. No secret/raw media/text in error details.

## 11. Security and privacy
JWT signature/issuer/audience/expiry validation; roles STT_SUBMIT, STT_READ, STT_RETRY, STT_MONITOR, STT_WORKER, STT_ADMIN; verify client ownership on every operation including retry/export. TLS, scoped DB grants, read-only RustFS, secrets outside repo, parameterized SQL, traversal/SSRF protection, resource limits, nonroot containers, dependency/image scanning, restricted Worker egress. No transcript/audio in logs; no external AI providers. School recordings may contain minors' personal data; retention, deletion, access policy and lawful recording must be agreed before production. Public repository contains specifications only, no real data or secrets.

## 12. NFR and benchmark
Provisional targets: admission p95 <=200ms, status <=100ms, result <=500ms for <=1MB, dispatch <=5s if worker free; 100 concurrent API requests; attempt timeout 4h; no lost accepted task; horizontally scalable Worker. RTF = processing time/audio time. WER=(substitutions+deletions+insertions)/reference words. Dataset: RU/KK/EN 60min each, mixed RU/KK 30min, classroom noise 30min, silence 10min. Set WER thresholds after benchmark before release; quality is not inferred from language support. Indicative sizing: dev 4vCPU/8GB RAM; CPU prod 8–16vCPU/32GB; GPU 8+vCPU/32GB RAM, NVIDIA 12–24GB VRAM; model cache 10–20GB; temp storage 10–50GB. Qualify actual hardware, memory and disk pressure; no performance guarantees yet.

## 13. Configuration baseline
```dotenv
RUSTFS_ENDPOINT=https://rustfs.internal:9000
RUSTFS_BUCKET=school-audio
RUSTFS_REGION=us-east-1
RUSTFS_ADDRESSING_STYLE=path
RUSTFS_ACCESS_KEY_FILE=/run/secrets/rustfs_access_key
RUSTFS_SECRET_KEY_FILE=/run/secrets/rustfs_secret_key
RUSTFS_TLS_VERIFY=true
RUSTFS_CONNECT_TIMEOUT_SECONDS=10
RUSTFS_READ_TIMEOUT_SECONDS=60
WHISPER_MODEL=large-v3
WHISPER_DEVICE=cpu
WHISPER_COMPUTE_TYPE=int8
WHISPER_LANGUAGE=auto
WHISPER_TASK=transcribe
WHISPER_BEAM_SIZE=5
WHISPER_VAD_ENABLED=true
WHISPER_CPU_THREADS=4
WHISPER_NUM_WORKERS=1
WHISPER_MODEL_CACHE=/models
WHISPER_LOCAL_FILES_ONLY=true
AUDIO_PREPARATION_ENABLED=true
AUDIO_PREPARATION_PROFILE=standard
AUDIO_TARGET_FORMAT=wav
AUDIO_TARGET_CODEC=pcm_s16le
AUDIO_TARGET_SAMPLE_RATE=16000
AUDIO_TARGET_CHANNELS=1
AUDIO_MAX_SOURCE_SIZE_MB=500
AUDIO_MAX_PREPARED_SIZE_MB=400
AUDIO_MAX_DURATION_SECONDS=10800
AUDIO_PROBE_TIMEOUT_SECONDS=30
AUDIO_CONVERSION_TIMEOUT_SECONDS=600
AUDIO_SKIP_COMPATIBLE=true
AUDIO_EXTRACT_FROM_VIDEO=true
AUDIO_NOISE_REDUCTION_ENABLED=false
AUDIO_LOUDNESS_NORMALIZATION_ENABLED=false
FFMPEG_BINARY=/usr/bin/ffmpeg
FFPROBE_BINARY=/usr/bin/ffprobe
STT_TEMP_DIRECTORY=/tmp/stt
STT_TEMP_STORAGE_LIMIT_MB=10240
```
No production secrets in source. P0 preparation cannot be disabled in a way that bypasses canonical validation.

## 14. Observability and deployment
Structured logs: timestamp, event, task correlation, worker, attempt, language, model, elapsed time, status; sanitized. Prometheus counters stt_tasks_submitted_total, completed, failed, retried, recovered; gauges stt_queue_depth, stt_queue_oldest_age_seconds, stt_workers_active; histograms stt_audio_duration_seconds, stt_processing_duration_seconds, stt_download_duration_seconds, stt_inference_duration_seconds, stt_real_time_factor; counters stt_storage_errors_total, stt_lease_expired_total, stt_stale_result_rejected_total; add preparation duration/failure metrics. No UUID/path/user labels. Liveness process-only; API readiness DB/admission; Worker readiness DB and loaded model. Dependency outages should not create restart loops.
Containers stt-api, stt-worker, stt-migration; local test PostgreSQL/RustFS/Prometheus. Profiles dev/test/cpu/gpu/benchmark/offline. Dockerfile.cpu, Dockerfile.gpu, compose.yaml; independent scale API/Worker, persistent model cache.

## 15. Functional requirements (44 baseline + 16 hardening; см. §32)
| ID | Requirement | Priority |
|---|---|---|
| FR-001 | Приём idempotencyKey UUID | P0 |
| FR-002 | Приём filePath | P0 |
| FR-003 | Поиск существующей записи PostgreSQL | P0 |
| FR-004 | Проверка соответствия файла записи | P0 |
| FR-005 | Атомарный INIT → PENDING | P0 |
| FR-006 | Идемпотентность повторного POST | P0 |
| FR-007 | Асинхронная обработка | P0 |
| FR-008 | Получение файла RustFS | P0 |
| FR-009 | Декодирование аудио | P0 |
| FR-010 | Автоопределение языка | P0 |
| FR-011 | Распознавание речи | P0 |
| FR-012 | Сохранение текста PostgreSQL | P0 |
| FR-013 | Сохранение языка | P0 |
| FR-014 | Атомарный COMPLETED | P0 |
| FR-015 | Регистрация ошибок | P0 |
| FR-016 | Автоматический retry временных ошибок | P0 |
| FR-017 | Recovery зависших задач | P0 |
| FR-018 | Параллельные Worker | P0 |
| FR-019 | Получение статуса | P0 |
| FR-020 | Получение текста | P0 |
| FR-021 | TXT export | P1 |
| FR-022 | CPU/GPU профили | P0 |
| FR-023 | Конфигурируемая модель | P0 |
| FR-024 | Принудительный язык | P1 |
| FR-025 | Смешанная речь | P1 |
| FR-026 | Сегменты и timestamps | P1 |
| FR-027 | Speaker diarization | P2 |
| FR-028 | SRT/VTT | P2 |
| FR-029 | Определение фактического формата | P0 |
| FR-030 | Определение кодека | P0 |
| FR-031 | Определение параметров дорожки | P0 |
| FR-032 | Конвертация в единый стандарт | P0 |
| FR-033 | Извлечение аудио из видео | P0 |
| FR-034 | Stereo → Mono | P0 |
| FR-035 | Resampling 16 kHz | P0 |
| FR-036 | Пропуск ненужной конвертации | P0 |
| FR-037 | Валидация подготовленного файла | P0 |
| FR-038 | Сохранение метаданных подготовки | P0 |
| FR-039 | Управление временным хранилищем | P0 |
| FR-040 | Лимиты ресурсов FFmpeg | P0 |
| FR-041 | Нормализация громкости | P1 |
| FR-042 | Шумоподавление | P1 |
| FR-043 | Профили подготовки | P1 |
| FR-044 | Выбор дорожки | P1 |

## 16. FAS registry (74 baseline + 32 hardening; см. §32)
All initial statuses NOT_EXECUTED. P0 required except FAS-027 (P1); additional scenarios in §32. Each test needs actual assertion and exact-SHA evidence. FAS-073 must record separate results per format.
| FAS ID | Scenario / expected result | Priority |
|---|---|---|
| FAS-001 | Валидный POST → 202 | P0 |
| FAS-002 | Невалидный UUID → 422 | P0 |
| FAS-003 | Неизвестный ключ → 404 | P0 |
| FAS-004 | Атомарный INIT → PENDING | P0 |
| FAS-005 | Повторный POST не создаёт задачу | P0 |
| FAS-006 | Другой путь с тем же ключом → 409 | P0 |
| FAS-007 | 100 конкурентных POST → один переход | P0 |
| FAS-008 | MP3 из RustFS | P0 |
| FAS-009 | WAV из RustFS | P0 |
| FAS-010 | M4A из RustFS | P0 |
| FAS-011 | OGG/Opus из RustFS | P0 |
| FAS-012 | WebM/Opus из RustFS | P0 |
| FAS-013 | FLAC из RustFS | P0 |
| FAS-014 | Отсутствующий объект → FAILED | P0 |
| FAS-015 | Повреждённый файл → FAILED | P0 |
| FAS-016 | Неподдерживаемый формат → FAILED | P0 |
| FAS-017 | Лимит размера → FAILED | P0 |
| FAS-018 | Лимит длительности → FAILED | P0 |
| FAS-019 | Реальный Whisper RU → ru | P0 |
| FAS-020 | Реальный Whisper KK → kk | P0 |
| FAS-021 | Реальный Whisper EN → en | P0 |
| FAS-022 | Нет речи → COMPLETED, пустой текст, NO_SPEECH | P0 |
| FAS-023 | UTF-8 без повреждения | P0 |
| FAS-024 | Атомарный text + COMPLETED | P0 |
| FAS-025 | GET status → 200 | P0 |
| FAS-026 | GET result → 200 | P0 |
| FAS-027 | TXT: корректные имя и содержимое | P1 |
| FAS-028 | Несколько Worker захватывают разные задачи | P0 |
| FAS-029 | Один действующий claim на задачу | P0 |
| FAS-030 | Heartbeat продлевает lease | P0 |
| FAS-031 | Истечение lease → recovery | P0 |
| FAS-032 | Crash Worker → восстановление | P0 |
| FAS-033 | Stale claim не публикует результат | P0 |
| FAS-034 | RustFS временно недоступен → retry | P0 |
| FAS-035 | PostgreSQL временно недоступен → recovery | P0 |
| FAS-036 | Исчерпан бюджет попыток → FAILED | P0 |
| FAS-037 | Ручной retry FAILED → PENDING | P0 |
| FAS-038 | Retry COMPLETED → 409 | P0 |
| FAS-039 | Нет JWT → 401 | P0 |
| FAS-040 | Недостаточно прав → 403 | P0 |
| FAS-041 | Чужая задача → 404 | P0 |
| FAS-042 | Запись в RustFS запрещена | P0 |
| FAS-043 | Path traversal отклонён | P0 |
| FAS-044 | SSRF отклонён | P0 |
| FAS-045 | Изменение версии объекта → FAILED | P0 |
| FAS-046 | Очистка временных файлов | P0 |
| FAS-047 | Перезапуск API не теряет задачи | P0 |
| FAS-048 | Метрики корректны | P0 |
| FAS-049 | OpenAPI соответствует HTTP | P0 |
| FAS-050 | Golden Journey | P0 |
| FAS-051 | MP3 → WAV | P0 |
| FAS-052 | M4A → WAV | P0 |
| FAS-053 | OGG/Opus → WAV | P0 |
| FAS-054 | WebM → WAV | P0 |
| FAS-055 | MP4 → WAV | P0 |
| FAS-056 | MOV → WAV | P0 |
| FAS-057 | Stereo → Mono | P0 |
| FAS-058 | 48 kHz → 16 kHz | P0 |
| FAS-059 | 44.1 kHz → 16 kHz | P0 |
| FAS-060 | Совместимый WAV без конвертации | P0 |
| FAS-061 | Неверное расширение: формат по содержимому | P0 |
| FAS-062 | Видео без аудио → FAILED | P0 |
| FAS-063 | Повреждённый контейнер → FAILED | P0 |
| FAS-064 | Timeout FFmpeg → retry | P0 |
| FAS-065 | Недостаточно диска → retry | P0 |
| FAS-066 | Лимит длительности → FAILED | P0 |
| FAS-067 | Валидация выходного WAV | P0 |
| FAS-068 | Очистка после ошибки конвертации | P0 |
| FAS-069 | Очистка после аварии Worker | P0 |
| FAS-070 | Исходный объект неизменён | P0 |
| FAS-071 | Конвертация → реальный Whisper → PostgreSQL | P0 |
| FAS-072 | Параллельная конвертация изолирована | P0 |
| FAS-073 | AAC, WMA, AMR, FLAC — каждый отдельно | P0 |
| FAS-074 | Внешний URL в FFmpeg запрещён | P0 |

## 17. Test strategy and CI
Unit, real PostgreSQL migrations/repository, real RustFS integration, contract, concurrency, recovery, security, CPU/GPU runtime and benchmark, FAS. Deterministic fake engine for fast tests plus mandatory real Whisper tests. Golden Journey: upload → INIT → POST 202 → PENDING → claim → RustFS → FFprobe/FFmpeg → real Whisper → atomic COMPLETED → GET text verified. CI Q1 static Ruff/format/MyPy/dependencies; Q2 unit; Q3 PostgreSQL; Q4 RustFS; Q5 real AI; Q6 concurrency; Q7 security/recovery; Q8 OpenAPI; Q9 integrated FAS; Q10 release exact SHA. No skipped failing tests to obtain GREEN; no SQLite substitution; no mock evidence for real inference. Evidence records fasId, operationId (where applicable), commitSha, environment, testCase, status, workflowRunId, artifactUrl, executedAt. Prior SHA evidence not automatically accepted. Every P0 endpoint including retry, health and metrics must be qualified, with negative cases; expand FAS as needed.

## 18. Implementation roadmap
| Package | Deliverable |
|---|---|
| PACK-00 | Repository and consolidated specification |
| PACK-01 | Foundation, migrations, REST, atomic admission |
| PACK-02 | RustFS read-only and source identity |
| PACK-03 | Audio preparation, format qualification, limits |
| PACK-04 | Real Whisper, language detection, persistence, GET result |
| PACK-05 | Persistent queue, lease, retry, recovery, concurrency |
| PACK-06 | JWT/RBAC, isolation, resource hardening, observability |
| PACK-07 | CPU/GPU Docker, offline runtime, quality and benchmark |
| PACK-08 | OpenAPI closure, integrated FAS, exact-SHA release |
P1 TXT, timestamps, multilingual, advanced preparation and track selection. P2 diarization/subtitles. Implement minimal durable claim/fence before first integrated transcription in PACK-04; PACK-05 completes full qualification. Proposed development branch base_dev; main stable releases.

## 19. Repository structure
app/api, app/application, app/domain/{models,enums,ports,exceptions}, app/infrastructure/{database,storage,audio,engine,security}, app/worker, app/observability, app/config, app/main.py, app/worker_main.py; migrations/versions; tests/{unit,integration,contract,concurrency,security,recovery,benchmark,fas}; docs/{requirements,architecture,adr,api,acceptance,roadmap}; deployment/{docker,kubernetes}; .github/workflows; pyproject.toml, alembic.ini, Dockerfile.cpu, Dockerfile.gpu, compose.yaml, .env.example, README.md, AGENTS.md.
Audio modules: media_probe, media_validator, format_detector, audio_extractor, audio_converter, audio_normalizer, audio_preparation_service, preprocessing_profile, temporary_storage_manager. Engine: whisper_engine, language_detector, transcription_result.

## 20. ADR registry
ADR-001 Python native ML; 002 Faster-Whisper; 003 PostgreSQL queue; 004 no broker MVP; 005 RustFS read-only; 006 text in PostgreSQL; 007 TXT on demand; 008 four business statuses; 009 lease + claim fencing; 010 independent API and Worker; 011 preloaded offline model; 012 at-least-once + fenced publication; 013 exact-SHA FAS; 014 fixed bucket; 015 immutable source identity; 016 FFmpeg/FFprobe independent preparation; 017 canonical WAV and bypass compatible media.

## 21. Definition of Done
All P0 FR and FAS (105 of 106, including §32) verified; real PostgreSQL and RustFS; actual Whisper RU/KK/EN quality benchmark and approved thresholds; concurrency/lease/retry/crash recovery; JWT and isolation; resource qualification; CPU/GPU profiles; health/metrics; OpenAPI per-operation; Golden Journey; exact-SHA CI and corresponding container build; deployment docs; no critical defects. No production acceptance solely from unit tests.

## 22. Open decisions and limitations
Registration via limited DB function vs Registration API; actual bucket and identity provider; source versioning and retention/deletion; audio recording policy; production model and hardware; benchmark WER limits; exact dependency versions and codec support. Preliminary numeric limits and retry values require qualification. This document consolidates v1.0 and audio preparation v1.1; latter takes precedence on P0 AAC/MP4 and extended formats. SQL and commands are design baseline, not executed migrations or production-ready code. TXT remains P1 per prior specification. No implementation or FAS execution claimed.


## 23. Нормативные правила и границы доверия v2.0
MUST — обязательное требование; SHOULD — рекомендация с документируемым исключением. P0 — обязательное условие релиза, P1/P2 — вне обязательного scope. Все численные параметры ниже — предлагаемый baseline, не измеренный SLA. Запрещено расширять функциональность до LLM, OCR, переводчика или сервиса загрузки. PostgreSQL — единственный источник истины; локальные файлы и логи не являются результатом. REST API и Worker раздельно масштабируются, FFmpeg является изолированным subprocess, не отдельным сетевым микросервисом.

### 23.1. Регистрация INIT и ownership
Для P0 фиксируется интеграция через ограниченную PostgreSQL-функцию stt.register_task (не новый REST endpoint). Вход: UUID key, bucket, exact object key, original name, size bytes, version ID либо SHA-256. client_id получается из доверенного сопоставления DB principal → client, не из произвольного аргумента. Отдельная DB роль для каждого доверенного регистрирующего клиента; при shared account требуется утверждённая модель делегирования. SECURITY DEFINER только при необходимости, фиксированный search_path, полностью квалифицированные имена, REVOKE EXECUTE FROM PUBLIC, owner NOLOGIN, параметризованные запросы. Регистрация после подтверждённой загрузки; повтор регистрации идентичного immutable tuple возвращает existing id без изменения; конфликт того же UUID — безопасная ошибка. INSERT direct и изменение статуса регистратором запрещены. Администратор миграций отдельно от runtime roles. Разрешённый prefix определяется client_id из server-side mapping. Не доверять совпадению key с именем файла. Бакет и mapping хранятся в конфигурации/контролируемом реестре. Обязательны размер и хотя бы один strong identity; version ID must be concrete (not null-version sentinel). source fields и client_id immutable. Bucket mismatch для существующей собственной задачи 409; чужая задача 404 до проверки пути. Регистрация не запускает inference. Периодическая сверка INIT старше 24h только алерт; автоматическое admission запрещено.

### 23.2. Transaction boundaries and SQL constraints
Уровень READ COMMITTED, короткие транзакции. DB clock единственный источник времени lease: после получения row lock использовать clock_timestamp(), не transaction-start NOW() при ожидании lock. Set lock_timeout/statement_timeout (предлагается 2s/5s для коротких транзакций), bounded retry serialization/deadlock. Admission, claim, retry, finalize, recover используют CAS и ровно один affected row либо определённый no-op. Все записи попыток и изменения task — одна транзакция, включая аудит retry. При конфликте/timeout повторно читается committed state. Не делать сеть/ML внутри транзакций.

Дополнить DDL §5 следующими обязательными инвариантами; точные миграции проектируются в PACK-01:
- INIT: text, claim tuple, next_attempt_at, started_at, completed_at, failed_at, stage отсутствуют; attempt_count=0.
- PENDING queued: next_attempt_at NOT NULL, all claim fields NULL; stage QUEUED или RETRY_WAIT; attempt_count < max_attempts.
- PENDING active: worker_id, claim_token, heartbeat_at, lease_expires_at NOT NULL, next_attempt_at NULL; stage активный; lease_expires_at > heartbeat_at. В SQL claim обязательно очистить next_attempt_at.
- COMPLETED: text NOT NULL (пустой только NO_SPEECH), completed_at NOT NULL, failed_at NULL, stage, claim tuple, next_attempt_at, error fields NULL.
- FAILED: failed_at и error_code NOT NULL, text, completed_at, stage, claim tuple, next_attempt_at NULL.
- attempt_count монотонный, 0 <= attempt_count <= max_attempts; retry_count = max(0, attempt_count-1), увеличивается при claim, не при scheduling. Один STARTED attempt на task через partial unique index; attempt.number совпадает с task.attempt_count для текущего claim. claim_token unique when non-null. Все размеры/длительности неотрицательны и finite; language_probability finite в [0,1]. Source size positive, SHA-256 exactly 64 lowercase hex.
- No mutation COMPLETED, кроме отдельной контролируемой процедуры retention (§30). No hard delete обычными API/Worker ролями. Enforce transition/immutable fields by restricted procedures or trigger + grants, not only Python.
- Add registered_at (alias created_at), admitted_at, first_started_at (alias started_at), last_attempt_started_at, attempt_deadline_at, manual_retry_count, config_revision, result_sha256, result_size_bytes, diagnostic_code. Terminal fields reset при разрешённом retry; старые attempt records сохраняются.
- Snapshot effective model/profile/revision and limits at admission; same task retries use same snapshot. If unavailable, do not silently substitute a different model. Config changes affect new admissions only.

### 23.3. Retry semantics
Автоматический budget = 3 total attempts, backoff 60s/300s + jitter 0–20%. Manual retry максимум 2 команды на задачу, каждая открывает до 3 новых попыток (общий максимум 9). POST retry только FAILED и retryable/remediated operational cause; malformed media/source identity mismatch не retriable под тем же ключом. Require Idempotency-Key header UUID for retry command, dedicated command registry unique(client_id, task_id, command_key), same command returns original admission result without budget increment. Distinct command while PENDING/INIT/COMPLETED → 409. Actor, reason, old/new budget recorded in audit (no raw text). Initial submit remains exactly two JSON fields. retryCount is started retries, not future retries. Retry command does not increment attempt_count until claim.

## 24. REST API normative details
All bodies JSON UTF-8 except TXT and Prometheus. Strict DTO: unknown fields 422; canonical UUID accepted case-insensitively and serialized lowercase. filePath is exact case-sensitive UTF-8 key, no Unicode normalization/URL decoding; reject NUL, controls, backslash, URI schemes, absolute path, empty/dot/dot-dot segments, percent-encoded separators/traversal; never use as filesystem path. Bound body 8 KiB; accept application/json, unsupported media type 415. Reject duplicate JSON keys 400. JWT authentication before resource lookup; authorization before disclosure; role and client scoping on each operation. No cache of transcript/status at intermediary (Cache-Control: no-store). Request ID generated/validated and echoed, max 128 safe chars. All errors use application/problem+json with type, title, status, code, detail (sanitized), requestId; no trace/SQL/token/path leaks. 503 and 429 include Retry-After where applicable. 401 includes WWW-Authenticate. HTTP DTO errors never return internal validation objects verbatim.

| Operation | State / condition | Response |
|---|---|---|
| submitTranscription | INIT, matching identity/path and quota | 202, committed PENDING, Location status URL |
| submitTranscription | PENDING same path | 202, no mutation |
| submitTranscription | COMPLETED or FAILED same path | 200, current status only, no restart |
| submitTranscription | Unknown/foreign key | 404 |
| submitTranscription | Own key, different path/bucket | 409 |
| getTranscriptionStatus | Any own existing state | 200, no transcript |
| getTranscriptionResult | INIT/PENDING/FAILED | 200, text null |
| getTranscriptionResult | COMPLETED | 200, text string (may be empty for NO_SPEECH) |
| retryTranscription | FAILED eligible; new command | 202 |
| retryTranscription | same command already accepted | 202 original admission response |
| retryTranscription | ineligible state/cause/budget | 409 |
| downloadTranscription (P1) | COMPLETED and retained | 200 |
| downloadTranscription (P1) | own non-COMPLETED | 409 |
| getLiveness | process responds | 200, no dependency checks |
| getReadiness | admission DB/schema/auth available | 200, otherwise 503 |
| getMetrics | authorized internal monitor | 200, Prometheus format |

All resource endpoints missing/foreign → 404, auth errors 401/403. Status DTO includes key, status, processingStage, attemptCount, retryCount, createdAt, admittedAt, startedAt, completedAt, failedAt, nextAttemptAt, diagnosticCode, error (nullable object code/message/retryable). Result extends status DTO with originalFileName, filePath, language, languageProbability, modelName, modelRevision, audioDurationSeconds, processingDurationSeconds, text. No claim tokens, credentials or internal paths. Poll 2s then exponential backoff up to 15s with jitter, stop on terminal; client honors Retry-After and uses same key after timeout. OpenAPI schema required before implementation, response/status matrix executable. Retained result maximum UTF-8 8 MB provisional; exceed → FAILED RESULT_TOO_LARGE rather than truncation. TXT P1 stays deferred pending owner confirmation (original concept requested TXT).

## 25. Queue capacity, scheduling and isolation
Initial configurable admission limits: 1000 global nonterminal PENDING, 100 per client, 60 submit requests/min/client, API concurrency 100; validate on actual deployment. Admission quota applies only to new INIT→PENDING and manual retry, not duplicate reads/submissions. Atomically serialize quota check + transition via locked global/client quota rows in fixed order or equivalent transactional counter; terminal transitions decrement counts atomically, periodic reconciliation verifies against task table. No unbounded in-memory queue. If tenant quota reached → 429; global saturation → 503; INIT unchanged. Pending rows durable while workers offline, readiness is not falsely coupled to free Worker. Scheduler FIFO by next_attempt_at, created_at, id, with per-client active cap (default 2) enforced atomically, no starvation in sustained mixed load. Worker only claims when execution slot and temp reservation available; do not claim batches that wait in RAM. Worker concurrency default one; CPU thread limits and GPU placement explicitly configured. Reject startup settings where heartbeat >= lease/3 or impossible resource/deadline combination. Autoscaling based on oldest eligible age, queue depth, RTF and measured resources (Kubernetes optional); no external broker required.

## 26. End-to-end execution deadline and fencing
Attempt deadline 4h from DB claim, immutable; heartbeat may not extend beyond deadline. Each download/probe/convert/decode/inference has wall-clock deadline <= remaining attempt budget. heartbeat supervision independent from native ML; supervisor detects dead child/timeout, terminates process group, reaps children, releases resources; failed ownership means no further writes. If process cannot stop promptly, terminate isolated Worker container/process; stale worker cannot publish. No per-task model reload in healthy execution; use persistent supervised inference process. Native memory growth monitored; controlled restart after task if threshold exceeded. Stage writes, fail and retry transitions also require active token and unexpired lease/deadline. Recovery locks task and checks expiry under lock; one transaction expires STARTED attempt, clears ownership, sets next_attempt_at or FAILED and updates quota if terminal. On DB loss stop renewing, never assume ownership; on uncertain commit read authoritative state; if completed, do not run again. Distinguish retryable transport timeout from permanent data error. Backoff deadlines use DB time. Retry terminal attempt and task update atomic. Graceful shutdown: stop claims immediately, bounded drain 60s then terminate child; release claim only after stop or allow lease expiration. Worker heartbeat is not evidence of progress, maintain lastProgressAt; alert stalled stage. Execution is at-least-once, publication single per key.

## 27. RustFS immutable retrieval protocol
Registration records object identity after successful upload: bucket, exact key, byte length, concrete VersionId if supported and/or SHA-256 calculated on uploaded content. Worker always GET exact VersionId when registered, verifies response version/length, computes streaming SHA-256 when registered. HEAD optional for size/metadata optimization; never rely on HEAD then unqualified GET as proof of identity. Without version ID, hash comparison of actual downloaded bytes is mandatory before processing; ETag conditional GET optional optimization, not a substitute. If both supplied verify both. Require no redirects outside configured endpoint, no dynamic bucket/endpoint, restricted network and TLS CA validation. Bound SDK retry attempts and total download deadline (proposed 300s), stream chunks, close bodies on all exits. Distinguish 404/403/5xx; if store masks 404 as 403, do not infer missing. Partial content/length mismatch rejected; transient disconnect retry from scratch. No presigned URL accepted. Read-only policy qualified on actual RustFS deployment including denied writes and reads outside allowed prefixes. No real object paths or secrets in CI artifacts.

## 28. Media preparation hardening
Input matrix (minimum accepted combinations, P0): WAV/PCM S16LE,S24LE,F32LE; MP3/MP3; M4A/AAC; raw AAC/ADTS; OGG/Vorbis or Opus; raw .opus means Ogg Opus; FLAC/FLAC; ASF/WMA v2; AMR-NB/AMR-WB; WebM/Opus or Vorbis; MP4/AAC; MOV/AAC or PCM. Other codec combinations not implied by extension; explicit allowlist verified against pinned build, unsupported → FAILED. For multitrack select first audio by stream index deterministically, persist selected index; no audio → NO_AUDIO_STREAM. Never auto-select by language metadata. Reject playlist/manifest/concat/remote inputs and nested references, attachments and encrypted/DRM media. FFprobe and FFmpeg run without shell with restricted protocol allowlist (file/pipe only as needed), explicit demuxer allowlist, fixed argument arrays and OS isolation: no network, no credentials, read-only source mount, only per-attempt scratch writable, no host mounts, nonroot, process/thread/pid limits, seccomp/AppArmor where available. Protocol whitelist alone does not stop local file reference attacks. Bound metadata/stdout/stderr (e.g. 1 MiB each), probe limits, output bytes and actual decoded sample count. No silent truncation via -t/-fs: detect overflow and reject. Reject invalid, non-finite, negative duration or reconcile missing duration by bounded decode. Compatible WAV must pass full validation and actual sample count before bypass. Conversion output write temporary then validate and atomically rename; no partial WAV sent to model. Maximum decoded samples = 172800000 for 10800s; prepared PCM bytes <=345600000 plus header, hard 400 MB limit. Source 500 MB decimal; disk reserve >= source limit + prepared limit + overhead (proposed 1.1 GB per active task), enforce container/node quotas and admission before claim. Local path based solely on claim token; private mode 0700, no symlinks, cleanup no traversal; orphan cleanup checks local process termination and DB lease, age threshold, never remove active scratch. Scratch encrypted or on protected ephemeral volume; no transcript/audio in crash dumps. Long recordings require bounded-memory decode, not whole-file float32 + multiple copies without budget. If engine cannot fit 180min under measured memory limit, implement §29 chunking before release or explicitly renegotiate limit.

## 29. Whisper long-audio, quality and reproducibility
P0 supports 180min via bounded resource strategy. Proposed chunking: PCM windows 300s with 10s overlap, deterministic global offsets, speech-aware boundaries when available; language detected from representative speech samples rather than silence, one dominant language for monolingual P0; persist model confidence as estimate. Chunk size/overlap are snapshot config, qualify against unchunked inference. Deduplicate overlap using time alignment and token matching only inside overlapping region; never discard legitimate repeated phrases outside overlap. Preserve order, punctuation and text on source language; no semantic LLM correction. Internal segment metadata may be used for assembly, external timestamps remain P1. Chunk failure fails/retries entire attempt, no partial result publication. No persistent checkpoint requirement P0. Use finite bounded inference outputs, detect non-finite confidence, malformed offsets, output byte overflow. Empty text only after qualified no-speech decision; empty output despite speech → NO_TRANSCRIPT error, not false success. VAD silence fixtures include background noise/music; distinguish unsupported language from valid but low-confidence inference (diagnostic LOW_LANGUAGE_CONFIDENCE, threshold proposed 0.5). No promise to identify speakers or mixed-language accuracy in P0. Save model artifact digest/revision, engine/FFmpeg versions, decoding settings hash, source identity and result SHA-256 UTF-8.

Benchmark candidate acceptance targets (owner must approve before production): clean speech WER RU <=20%, KK <=35%, EN <=20%; classroom noise RU/KK/EN <=45% each; dominant-language accuracy >=95% clean per language, >=85% noise; silence suite no hallucinated text; long-recording suite no missing/duplicated reference segments across chunk boundaries. WER normalized Unicode NFC, casefold, remove punctuation by documented language-specific rule, tokenize by whitespace; no deletion of meaningful words/numbers. Report CER also for KK, raw and normalized scores, sample counts, reference words and per-file distributions. Freeze consented/synthetic/licensed fixtures with SHA and reference transcript; disjoint tuning vs acceptance sets, no real student recordings in public CI. Evaluate min 10 recordings per clean language and total duration §12, noise >=30min per language, long 45/90/180min cases, silence >=10min. Benchmark profiles separately CPU/GPU, report p50/p95 RTF, throughput, peak RSS/VRAM, queue delay, error rate, hardware and image/model digest. RTF target proposed <=1 CPU, <=0.5 GPU on agreed hardware; do not claim until measured. No automatic thresholds relaxation. Model artifacts preloaded, verified SHA, read-only runtime; no remote code/download in Worker.

## 30. Privacy, retention and disaster recovery
Production requires approved lawful recording/data processing policy, owner-defined tenant/school boundaries, consent where required, access audit and retention schedule. Service stores minimal necessary metadata and text. Provisional retention: transcript 90 days, attempt/audit metadata 180 days (owner approval mandatory; no automatic production deletion until configured); source retention owned by School Web App/RustFS. Retention worker separate role; purge transcript only after terminal state and policy deadline, prevent access afterward; retain minimal tombstone (UUID, client, terminal status, purged_at) for idempotency horizon, proposed 365 days; never reuse UUID while tombstone retained. Purged own task status may be returned with resultAvailable=false; result/TXT 410 Gone; foreign remains 404. This is explicit retention exception to COMPLETED immutability; implement purged_at and conditional constraints, no change to four business statuses. For expired INIT register-only records, cleanup policy requires owner approval. Active data deletion request: authorized internal revocation/fencing first, stop access immediately, prevent stale commit, then purge; define cancellation via FAILED with DATA_ERASURE_REQUESTED, not a new external business status. Retention and access audit must not record full transcript. Restrict backup access, encryption at rest, TLS, keys rotated, no secret values in logs. Read audits on status/result/export, submit/retry and purge with actor, action, outcome, timestamp; metrics low cardinality. Backups PostgreSQL + WAL/PITR, proposed RPO 15min/RTO 4h; restore drill before production and periodically. Restore into isolated environment, fence all pre-restore claims before resuming, expire STARTED attempts; reconcile accepted tasks with upstream registration/submit records and immutable RustFS objects, acknowledge RPO gap. Do not restore purged data into service availability; replay deletion ledger held independently. Source object durability is upstream responsibility. Runbook for DB outage, RustFS outage, GPU OOM, model corruption, backlog, disk pressure and credential rotation. No RPO=0 claim across database destruction; no lost committed tasks for ordinary restart.

## 31. Deployment and operational qualification
Pin Python dependency lock with hashes, base image digest, OS FFmpeg package/build and model artifact checksums; SBOM, CVE scan, licenses, reproducible build metadata. API image excludes model and FFmpeg where possible; Worker CPU/GPU separate, no privileged access; GPU only qualified devices. Migration one-shot job before readiness, advisory lock, backup, forward-compatible expand/contract; rollback by compatible image, never destructive automatic down migration. DB roles registration/API/Worker/recovery/retention/migration distinct grants. DB connection pool limits per instance, heartbeat reserve separate pool; no exhaustion by GET requests. Config fail-fast and redact. Health API /live process; /ready DB schema + auth configuration + admission service, not dependency outage of inference; Worker health reflects supervisor progress, model load and DB connectivity; readiness false during drain. Alerts: queue oldest eligible >5min, repeated lease expiry, failure rate >5%/15min with volume floor, disk >80%, model unavailable, DB pool saturation; thresholds candidate. Performance test API 100 concurrent over 15min, representative completed results <=1MB, measure p95 per operation, no cross-tenant leaks. Mixed workload: at least 2 Workers and 2 clients, 100 tasks, fault injection, fairness, no lost/duplicate publication. Security tests include real DB grants, JWT algorithm allowlist/issuer/audience/expiry, key rotation and fail closed, rate limit, hostile media fixtures, process isolation. CI required checks by actual job result, exact SHA/image digest/model digest. P0 release gated by owner-approved WER/SLO/retention/hardware and restore drill. No production audio in public repository.

## 32. Дополнительные требования и FAS v2.0
Сохраняются исходные ID, добавляются следующие P0 требования (всего 60 FR, 48 P0). FAS total 106, 105 P0; all NOT_EXECUTED.
| ID | Requirement | Priority | FAS |
|---|---|---|---|
| FR-045 | Restricted registration, immutable identity, DB roles | P0 | FAS-075–077 |
| FR-046 | Full state invariants and transaction fencing | P0 | FAS-078–080 |
| FR-047 | Idempotent manual retry and bounded budget | P0 | FAS-081–082 |
| FR-048 | Strict HTTP schemas, safe errors, operation coverage | P0 | FAS-083–085 |
| FR-049 | Atomic quota, fairness, backpressure | P0 | FAS-086–087 |
| FR-050 | Deadline and supervised inference | P0 | FAS-088–089 |
| FR-051 | Exact object version/hash verification | P0 | FAS-090–091 |
| FR-052 | FFmpeg sandbox and media allowlist | P0 | FAS-092–093 |
| FR-053 | Bounded decode and scratch reservation | P0 | FAS-094–095 |
| FR-054 | Long audio, deterministic overlap assembly | P0 | FAS-096–097 |
| FR-055 | Quality thresholds and no-speech correctness | P0 | FAS-098–099 |
| FR-056 | Model/config snapshot and provenance | P0 | FAS-100 |
| FR-057 | Retention, erasure, audit | P0 | FAS-101–102 |
| FR-058 | Backup/restore and reconciliation | P0 | FAS-103 |
| FR-059 | Reproducible runtime and migrations | P0 | FAS-104 |
| FR-060 | Capacity, health, operational acceptance | P0 | FAS-105–106 |

| FAS ID | Preconditions/action | Assertion |
|---|---|---|
| FAS-075 | Register uploaded object via restricted role; repeat | One INIT, same ID; no claim |
| FAS-076 | Direct INSERT/UPDATE, spoof client, change source | DB rejects; no mutation |
| FAS-077 | Register same key with different identity | Conflict; original unchanged |
| FAS-078 | Try invalid status/claim tuple via SQL | Constraint/guard rejects |
| FAS-079 | Block row lock beyond lease; attempt finalize | DB wall clock rejects stale completion |
| FAS-080 | Inject failure between task/attempt writes | Both rollback; recovery consistent |
| FAS-081 | Concurrent same retry command | One budget increase, same 202 |
| FAS-082 | Exhaust manual cap or permanent failure retry | 409, no extra claim |
| FAS-083 | Malformed/duplicate/unknown JSON, media type, body size | Exact 400/422/415/413; no state mutation |
| FAS-084 | Token invalid issuer/audience/expiry/algorithm, foreign key | 401/404, no data disclosure |
| FAS-085 | Full HTTP operation matrix incl health/metrics | OpenAPI response/status/header validation |
| FAS-086 | Concurrent admissions at quota boundary | Quota never exceeded, rejected INIT unchanged |
| FAS-087 | Mixed tenants, saturated queue, duplicate submit | No starvation, active cap, duplicate bypass quota |
| FAS-088 | Hung native inference with heartbeat alive | Deadline enforced; child terminated, retry/FAILED |
| FAS-089 | Lease lost during shutdown/DB outage | No stale stage/fail/result writes |
| FAS-090 | Change object between HEAD and GET | Exact version read or mismatch FAILED |
| FAS-091 | Partial download, wrong bytes/length | No inference before integrity pass |
| FAS-092 | Playlist, remote/local reference, hostile media | No network or unintended file access |
| FAS-093 | All P0 container/codec pairs; multitrack | Canonical WAV, deterministic selected stream |
| FAS-094 | False duration, oversized decoded output | Bounded termination, no truncated success |
| FAS-095 | Parallel reservation and orphan cleanup | Quota preserved, active files safe |
| FAS-096 | 45/90/180min real Whisper | Completion within qualified resource/deadline limits |
| FAS-097 | Speech across overlap, intentional repetitions | No boundary loss or unintended deduplication |
| FAS-098 | Frozen RU/KK/EN clean/noise datasets | Approved WER/LID targets achieved per profile |
| FAS-099 | Silence/noise vs speech with empty output | NO_SPEECH only qualified silence; else error |
| FAS-100 | Change config/model while task retries | Same snapshot; recorded verified provenance |
| FAS-101 | Retention/purge incl active task erasure | Access blocked, stale writes rejected, tombstone preserved |
| FAS-102 | Inspect logs/audit/metrics/errors/artifacts | No media/text/secrets, access audit present |
| FAS-103 | Restore backup, replay deletion ledger, reconcile | RPO/RTO measured; no old claim publication |
| FAS-104 | Fresh and upgrade migrations; CPU/GPU image | Pinned artifacts, compatible schema, SBOM/scan |
| FAS-105 | 100 concurrent API, mixed real queue | Approved p95/capacity, zero lost tasks |
| FAS-106 | Dependency outage, drain, alert checks | Correct live/ready, alerts, no restart loop |

### 32.1. Traceability baseline (original FR IDs)
| Requirements | Operations/components | FAS |
|---|---|---|
| FR-001–007 | submitTranscription / registration / queue | 001–007,047,075–087 |
| FR-008–009 | storage / preparation | 008–018,045,051–074,090–095 |
| FR-010–014 | inference / finalize / getTranscriptionResult | 019–024,050,071,096–100 |
| FR-015–018 | retryTranscription / recovery / worker | 028–038,078–082,088–089 |
| FR-019–020 | getTranscriptionStatus / getTranscriptionResult | 025–026,039–041,083–085 |
| FR-021 (P1) | downloadTranscription | 027 |
| FR-022–023 | runtime/config | 019–021,098,100,104–106 |
| FR-024–028 (P1/P2) | future language/timestamp/diarization/subtitle features | future separately scoped FAS |
| FR-029–040 | probe / conversion / temp storage | 051–074,092–095 |
| FR-041–044 (P1) | advanced prep / track selection | future separately scoped FAS |
Before coding, expand range rows into machine-readable individual FR/FAS links with operationId or internal component, expected assertions and pack; no orphan P0 FR/operation/FAS. FAS evidence must include fixture digest, profile, image/model digest where applicable, exact commit SHA, run/job, actual assertion outputs (sanitized). Status enum NOT_EXECUTED/PASS/FAIL/BLOCKED; skipped/blocked never PASS.

## 33. Implementation order and acceptance gates
PACK-01: strict OpenAPI, registration contract, migrations, role isolation, admission and quota with real PostgreSQL. PACK-02: RustFS version/hash, bounded retrieval. PACK-03: isolated probe/conversion/validation and all P0 formats. PACK-04: minimal claim/lease/fence and real inference, long audio, persistence, GET and Golden Journey. PACK-05: full retry/recovery/deadline/concurrent/fair queue. PACK-06: JWT, audit/retention/erasure, metrics and operational security. PACK-07: reproducible CPU/GPU images, performance/quality/restore qualification. PACK-08: traceability and per-operation FAS, exact-SHA release. Each package includes tests and evidence for its own scope; no fake GREEN. Before exposing API outside isolated dev, authentication and resource limits mandatory even if full PACK-06 later. No release with unapproved production decisions. New dependencies only via ADR with reason and acceptance impact.
ADR-018 restricted DB registration; 019 bounded quota; 020 version/hash identity; 021 process-level deadline and isolation; 022 deterministic long-audio assembly; 023 retention tombstone; 024 idempotent retry command; 025 reproducible model/config snapshot; 026 restore fencing.

## 34. Design freeze checklist / owner decisions
Candidate defaults (not user-approved): JWT issuer/audience and principal mapping; registration stored function; fixed client prefixes; quota 1000/100, active cap 2; manual retry cap 2; chunk 300s/10s; WER/LID/RTF targets; retention 90/180/365 days; RPO/RTO 15min/4h; hardware and model revision; TXT P1 vs mandatory P0; accepted codec matrix. Approve or revise before applicable production gate. Security/privacy policy and actual RustFS version support must be confirmed on real environment. DDL snippets in baseline are illustrative and must be reconciled with §23 (e.g. next_attempt_at cleared on claim, clock_timestamp after lock, retention constraint exception) before executable migrations. No code or tests executed by this documentation revision. No claim of perfect accuracy or production readiness.
