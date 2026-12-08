# AudioRead / SCHOOL-STT-SERVICE — консолидированное ТЗ v1.1

Дата: 2026-12-08. Статус: проект требований, не подтверждение реализации. Репозиторий: alimbetov/audioread.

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

## 15. Functional requirements (44)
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

## 16. FAS registry (74 scenarios)
All initial statuses NOT_EXECUTED. P0 required except FAS-027 (P1). Each test needs actual assertion and exact-SHA evidence. FAS-073 must record separate results per format.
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
All P0 FR and FAS (73 of current 74) verified; real PostgreSQL and RustFS; actual Whisper RU/KK/EN quality benchmark and approved thresholds; concurrency/lease/retry/crash recovery; JWT and isolation; resource qualification; CPU/GPU profiles; health/metrics; OpenAPI per-operation; Golden Journey; exact-SHA CI and corresponding container build; deployment docs; no critical defects. No production acceptance solely from unit tests.

## 22. Open decisions and limitations
Registration via limited DB function vs Registration API; actual bucket and identity provider; source versioning and retention/deletion; audio recording policy; production model and hardware; benchmark WER limits; exact dependency versions and codec support. Preliminary numeric limits and retry values require qualification. This document consolidates v1.0 and audio preparation v1.1; latter takes precedence on P0 AAC/MP4 and extended formats. SQL and commands are design baseline, not executed migrations or production-ready code. TXT remains P1 per prior specification. No implementation or FAS execution claimed.
