# Threat model & FMEA
Trust boundaries: caller→API→DB; registration principal→DB; worker→RustFS; untrusted bytes→sandboxed decoder→inference child; results→authorized reader; backups→restore. Assets: recordings, transcript, identity, secrets, queue integrity, model artifacts.
| Risk | Severity | Mitigation | Evidence |
|---|---|---|---|
| Cross-client access | critical | scoped authorization and role grants | 039–041,076,084 |
| Source substitution | high | version/hash actual bytes | 045,090–091 |
| Hostile media/SSRF/local file disclosure | critical | allowlist, no network, isolated filesystem/process | 074,092–094 |
| Stale worker commit | critical | locked DB clock fence | 033,079,089 |
| Partial DB commit | high | task/attempt/counter transaction | 024,080 |
| Queue overload | high | atomic quota, per-client cap, bounded scratch | 086–087,095 |
| Native hang/OOM | high | supervised child, deadline, bounded retry | 088,096 |
| Secret/text leak | critical | no logs, scoped secrets, protected scratch | 102 |
| Model tamper | high | pinned digest, offline artifacts | 100,104 |
| Restore resurrects erased data | critical | independent deletion ledger, pre-restore fencing | 101,103 |
| False silence/hallucination | high | benchmark/no-speech rules | 098–099 |
| Disk full / RustFS timeout | medium | reservations, bounded retry | 034,064–065 |
| Auth key rotation failure | high | fail closed, verified refresh | 084 |
| Unexpected duplicate retry | high | command registry and atomic budget | 081–082 |
Residual risks: decoder zero-days, model accuracy variability, infrastructure RPO gap, operator privilege misuse. Owner approval and actual threat tests required before production; no severity reduction without evidence.
