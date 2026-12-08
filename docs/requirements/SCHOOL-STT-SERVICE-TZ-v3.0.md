# AudioRead — Design Freeze Candidate v3.0
Date: 2026-12-08. Status: DESIGN BASELINE CANDIDATE / implementation may proceed in isolated development; production approval pending. v2.0 is retained as historical requirements baseline. This document and referenced design contracts supersede conflicting details; not a claim of completed Q1–Q9 runtime qualification.
## Normative contract
Keep two-field submit (idempotencyKey UUID, filePath exact S3 key), pre-registered INIT, atomic PENDING, read-only RustFS, canonical WAV preparation, local Faster-Whisper, atomic PostgreSQL text + COMPLETED in the existing registered row selected by idempotencyKey. PostgreSQL is the sole authoritative result store. TXT export is a derived read-only representation, never a prerequisite for completion. Four business statuses unchanged. No broker, cloud AI, duplicate source upload or physical TXT storage. **TXT export P0** (original user requirement); UTF-8 <key>.txt generated from retained text; 409 non-completed, 410 erased. FR-021/FAS-027 promoted P0. Total 60 FR (51 P0), 106 FAS (106 P0), 8 operations. P1/P2 FRs excluded from P0 FAS.
## Contract index
| Gate | Artifact |
|---|---|
| Q1 | [OpenAPI 3.1 JSON](../api/openapi.json) |
| Q2 | [SQL schema](../design/Q2-postgresql-contract.sql), [transaction protocol](../design/Q2-transaction-protocol.md) |
| Q3 | [RBAC](../design/Q3-rbac.json) |
| Q4 | [State machine](../design/Q4-state-machine.json) |
| Q5 | [Traceability](../design/Q5-traceability.json) |
| Q6 | [Media matrix](../design/Q6-media-matrix.json) |
| Q7 | [Threat/FMEA](../design/Q7-threat-fmea.md) |
| Q8 | [Benchmark](../design/Q8-benchmark.md) |
| Q9 | [Review/remaining gates](../design/Q9-design-review.md) |
All unaffected requirements, limits, security, provenance, recovery, retention and ADR from [v2.0](SCHOOL-STT-SERVICE-TZ-v2.0.md) retained. Q2 schema uses stt.task/stt.attempt; historical SQL snippets illustrative and superseded. JSON config_snapshot and result_metadata must include typed/versioned model, source/preparation, durations and provenance fields from v2.0; formal JSON schema still required. Retry reason body required; Idempotency-Key header separate command UUID, exact replay or 409 on changed reason. Retention exception permits authorized INIT→FAILED and terminal tombstones; resultAvailable false after erasure, no read of erased metadata beyond minimal status. Global quota then client then task then attempt lock order. Health endpoints internal-only without JWT; metrics protected STT_MONITOR. No implicit admin access.
## Freeze and release
Q1–Q9 documents authored, but actual validation not complete. PostgreSQL and OpenAPI contract CI observed GREEN on 177973f; remaining semantic FR mapping, runtime codec tests, benchmark and owner-approved data policies required. Never label unexecuted FAS PASS. PACK-01 begins with executable schema/registration/HTTP contract qualification after design issues reconciled. Main contains database migrations and contract CI; application implementation remains to be added. Exact-SHA acceptance remains mandatory.
## Owner decisions
Approve TXT promotion, shared DB registration principal model, retention/erasure, quota, RPO/RTO, WER/RTF/hardware, codec scope, JWT issuer/audience, and public repository visibility. No personal data or secrets committed. v3.0 is not final until these decisions and Q1–Q9 checks accepted.

## DB-first result publication (owner direction, 2026-12-08)
The API accepts idempotencyKey and filePath only. Existing stt.task row is the authoritative business record. Worker claim returns internal id, idempotency_key and claim_token; all three are bound to the same task. Publish via stt.complete(internal id, claim token, text, language, probability, diagnostic, metadata); internal id is resolved from the registered key, never caller-selected independently. The function verifies the active token and lease after locking and updates the existing row, attempt and quota atomically. No INSERT of a second result row, no unguarded UPDATE WHERE idempotency_key alone, no separate TXT write or RustFS upload. A failed publication must not expose text or COMPLETED. GET status/result uses client scope + idempotencyKey. TXT endpoint streams UTF-8 from the committed row (P0 as already specified); it is not required for the primary DB-first Golden Journey. If School Web App needs its own separate database row updated, that is a distinct integration decision; direct external DB writes by Worker are out of scope.
