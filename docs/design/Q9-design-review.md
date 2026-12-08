# Design qualification register
Q1 OpenAPI JSON authored; structural references checked by generation script, independent OpenAPI validator/runtime not run.
Q2 DDL and transaction protocol authored; PostgreSQL execution and restricted routines not implemented — BLOCKED for PASS.
Q3 RBAC operation matrix authored; grants/JWT integration tests not run.
Q4 transition matrix authored; executable guards not run.
Q5 FR/FAS links and per-operation map authored; structural checks only, independent semantic review pending.
Q6 codec matrix authored; actual pinned decoder not tested.
Q7 threat/FMEA authored; adversarial tests not run.
Q8 benchmark protocol authored; fixtures/hardware/thresholds not approved, no benchmark execution.
Q9 candidate reconciliation: v3.0 precedence, TXT promoted P0; canonical table names, quota lock ordering, retry reason and command replay, erasure transition specified. Historical v2 SQL examples nonnormative. Remaining blockers: SQL three-valued logic/constraint review, restricted routines/grants, independent OpenAPI validation, trace semantic review, real RustFS/FFmpeg/model qualification, owner decisions (retention, hardware, WER, auth). Design freeze candidate only, not approved baseline. No FAS PASS. Do not start production rollout. Exact-SHA evidence required.
