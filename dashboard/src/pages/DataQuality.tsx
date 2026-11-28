import { useEffect, useState } from "react";
import { api, type Quality } from "../api/client";

export function DataQuality({ runId }: { runId: string }) {
  const [q, setQ] = useState<Quality | null>(null);
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => { api.quality(runId).then(setQ).catch((e) => setErr(String(e))); }, [runId]);
  if (err) return <p role="alert">{err}</p>;
  if (!q) return <p role="status">Loading…</p>;
  const rec = q.reconciliation;
  const input = q.counts.input ?? 0;
  return (
    <section aria-labelledby="dq-h">
      <h2 id="dq-h">Data quality: {runId}</h2>
      <p>Every input row is accepted, quarantined or deduplicated: {input.toLocaleString()} = {(q.counts.accepted ?? 0).toLocaleString()} + {(q.counts.quarantined ?? 0).toLocaleString()} + {(q.counts.deduplicated ?? 0).toLocaleString()}{" "}
        {input === (q.counts.accepted ?? 0) + (q.counts.quarantined ?? 0) + (q.counts.deduplicated ?? 0) ? "✓" : "✗ accounting mismatch"}</p>
      <h3>Reconciliation</h3>
      {rec ? (
        <table aria-label="reconciliation">
          <tbody>{Object.entries(rec).map(([k, v]) => <tr key={k}><th scope="row">{k}</th><td>{String(v)}</td></tr>)}</tbody>
        </table>
      ) : <p>Not reconciled yet (run <code>scripts/streaming.py reconcile</code>). Unreconciled runs are not shown as passing.</p>}
      <h3>Quarantine reasons</h3>
      <ul>{Object.entries(q.reject_reasons).map(([k, v]) => <li key={k}>{k}: {v.toLocaleString()}</li>)}</ul>
      <p>Late events dropped from windows by the watermark (kept in bronze, fixed by recompute): {q.late_dropped_by_watermark}</p>
    </section>
  );
}
