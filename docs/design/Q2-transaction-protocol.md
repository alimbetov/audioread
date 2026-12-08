# Transaction protocol (normative candidate)
Use stt.task/attempt names from Q2 SQL; v2 illustrative table/column names superseded. No runtime direct DML grants until routines implemented. All mutation paths lock global quota then client quota then task then attempt (consistent order). To select claim candidate without inverted locks, read candidate IDs without row locks, acquire quota locks, reselect eligible task FOR UPDATE SKIP LOCKED under client scope; bounded scan/retry. Global quota serializes short mutations; measure contention before optimizing. READ COMMITTED, lock timeout 2s, statement timeout 5s, DB wall clock sampled AFTER locks; use that same instant throughout mutation. No remote operations in transaction.

| Routine | Preconditions under locks | Atomic mutations | Outcome |
|---|---|---|---|
| register | session_user mapped, exact bucket/prefix, immutable identity validated | INSERT INIT or compare existing immutable tuple | existing/new id; conflict no disclosure |
| admit | own INIT, exact path, capacity, config snapshot valid | PENDING/QUEUED, next_attempt_at=clock, admitted_at, snapshot, pending counters++ | 202 after commit |
| claim | eligible queued, active capacity, local reservation | active tuple, next_attempt_at=NULL, attempt_count++, STARTED attempt, active counters++ | token and snapshot |
| heartbeat | current token, unexpired lease AND deadline | heartbeat=clock, lease=min(clock+120s,deadline) | false if lost |
| stage | same fence | stage only, monotonic within attempt (optional skipped stages) | false if lost |
| complete | same fence, valid result, active attempt | attempt COMPLETED, task COMPLETED, clear claim, active/pending counters--, result digest/meta | publish once |
| fail | same fence | attempt FAILED, clear claim, active--, retry wait or terminal FAILED and pending-- | retry or terminal |
| recover | expired lease/deadline and current locked token | attempt EXPIRED, same release rules as fail | exactly one recovery |
| manual retry | own retained FAILED, eligible cause, command not recorded, budget/capacity | command audit + immutable response, max_attempts+3, manual_retry_count++, clear terminal fields, queue, pending++ | replay stored 202 for same command |
| erase | authorized retention principal | fence active, close attempt, decrement applicable counters; terminal tombstone, remove text and result/source metadata per policy | no readable result |
Failure in any step rolls back whole transaction. A replayed retry command with different reason is 409; same command returns original response even if state advanced. Reconcile quota under locks, alert drift. Prevent lost commit by reread authoritative state. Registration SQL signature and grants must be implemented and executed against real PostgreSQL before Q2 PASS. Restrict SECURITY DEFINER search_path to pg_catalog, stt; qualify objects; revoke public EXECUTE. Separate migration/registration/API/worker/recovery/retention roles. DB tests must prove direct writes and impersonation denied. SQL is schema candidate, not a verified migration or full routine implementation.
