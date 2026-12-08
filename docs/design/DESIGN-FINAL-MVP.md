# Design reconciliation and vertical MVP
Observed PostgreSQL and OpenAPI GREEN on 177973f2baa7e8f3754f8b93fc2c3ef8ad2cc6cb, runs 48003949917 and 48003950025. No evidence transferred automatically to later SHA. Owner direction: update text in existing DB row by idempotencyKey; TXT derived only. Existing complete routine implements internal-ID + claim-token fenced update, not a new result insert. Preserve all 60 FR / 106 FAS; no integrated scenario accepted yet.
## Vertical implementation order
1. MVP-01 FastAPI/Pydantic/Psycopg, scoped admission/status/result and migration bootstrap; auth required before external exposure.
2. MVP-02 RustFS read-only streamed exact version/hash.
3. MVP-03 FFprobe/FFmpeg bounded isolated preparation; qualify formats.
4. MVP-04 actual Faster-Whisper auto-language, pinned model and bounded processing.
5. MVP-05 Worker claim/heartbeat/supervised inference/fenced completion, retry/recovery.
6. MVP-06 GET result and UTF-8 TXT derived from DB.
7. MVP-07 Golden Journey: register INIT → POST → PENDING → actual media → actual Whisper → same DB row text+COMPLETED → GET/TXT byte equality. No mock substitute for actual engine. Verify stale token, invalid result and rollback; no second row. 
## Freeze status
Contract reconciliation documented; implementation-ready candidate for isolated dev, not unconditional final design or production acceptance. Open: actual HTTP RBAC/state projection, per-FAS semantic review, full codec/runtime qualification, long-audio quality, privacy/retention, production hardware, backup/restore, sustained load, populated migration. No expansion into separate School database without explicit integration agreement.
