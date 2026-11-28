# Architecture (v2)

```mermaid
flowchart LR
  P[events.parquet<br/>immutable, sha256 = dataset_version] --> J[Java producer<br/>v1 envelope, event_id = version:row]
  J --> K[(Kafka<br/>acks=all, idempotent)]
  K --> B[bronze query<br/>validate → dedup → write-once attempt dir → exclusive manifest]
  K --> W[window queries<br/>valid + dedup within watermark]
  B --> L[(lake: bronze, quarantine, _commits)]
  W --> F[(features 1h, per run_id)]
  L --> R[reconcile<br/>event ids, payloads, offsets, accounting]
  P --> R
  P --> X[independent pandas reference] --> R
  L --> C[recompute: windows from bronze] --> F2[(features *_reconciled)]
  B & W -. listener .-> T[Prometheus + progress JSONL] --> G[Grafana / alerts]
  L & T --> A[analytics API] --> D[React console]
  A --> I[investigator<br/>deterministic stats + evidence check]
```

Modules: `pathrank/streaming/{identity,validation,sink,stream,reconciliation,parity}.py`,
`pathrank/telemetry/`, `pathrank/analytics/{api,queries,regressions,funnels,metric_catalog}.py`,
`pathrank/agent/investigator/`, `pathrank/notify/quota.py`, `pathrank/agent/resilience.py`.
Decisions: `docs/decisions/`. Guarantees: `docs/guarantees.md`.
