# Threat model (portfolio scope)

**Assets**: interaction events (pseudonymous user ids), notification quota state, model artifacts,
the lake, and API availability.

| Threat | Dev profile | Prod-like profile (`docker-compose.prod.yml`) | Still missing |
|---|---|---|---|
| Eavesdropping on Kafka | plaintext | SASL_SSL with SCRAM-SHA-512, ACLs, `allow.everyone=false` | cert rotation, mTLS for clients |
| Default object-store credentials | minioadmin | root password from a Docker secret; separate service creds per app (to do) | per-bucket least-privilege policies |
| Unauthenticated side-effecting API | POST /notify open | bearer token (`PATHRANK_API_TOKEN_FILE`, constant-time compare) | per-user authz, OAuth, token rotation |
| Abuse / resource exhaustion | rate limit 20 rps/client per process; `k` ≤ 100; threshold ∈ [0,1] | the same, plus container CPU/memory limits | shared (gateway) rate limiting across workers |
| Duplicate / replayed requests | Idempotency-Key required | same | key TTL 24 h |
| Prompt injection via telemetry | sanitized and flagged; read-only, allowlisted tools; bounded ranges; no shell or SQL | same | an LLM output classifier |
| High-cardinality / PII in metrics and traces | route templates only, no user ids in labels or span names | same | log redaction review |
| Destructive operations | `--reset` double-guarded, refused on s3 without an env var | same | backups and object versioning on the bucket |
| Supply chain | version ranges in requirements | pin and scan in CI (to do: `pip-audit`, `npm audit` stage) | SBOM |
| Container breakout | root in some dev images | non-root users, `read_only`, internal network | seccomp/AppArmor profiles |

The prod-like profile was validated with `docker compose config` only. It hasn't been started,
because the dev container had no registry access.
