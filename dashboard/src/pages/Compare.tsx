import { useState } from "react";
import { api, type Comparison, type Run } from "../api/client";

const METRICS = ["write_s", "p95_ms", "accepted", "quarantined"];
export function Compare({ runs }: { runs: Run[] }) {
  const [a, setA] = useState(runs[0]?.run_id ?? "");
  const [b, setB] = useState(runs[1]?.run_id ?? "");
  const [m, setM] = useState("write_s");
  const [res, setRes] = useState<Comparison | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const sel = (v: string, set: (s: string) => void, label: string) => (
    <label>{label} <select aria-label={label} value={v} onChange={(e) => set(e.target.value)}>
      {runs.map((r) => <option key={r.run_id} value={r.run_id}>{r.run_id}</option>)}</select></label>);
  return (
    <section aria-labelledby="cmp-h">
      <h2 id="cmp-h">Regression check</h2>
      {sel(a, setA, "baseline")} {sel(b, setB, "candidate")}{" "}
      <label>metric <select aria-label="metric" value={m} onChange={(e) => setM(e.target.value)}>{METRICS.map((x) => <option key={x}>{x}</option>)}</select></label>{" "}
      <button onClick={() => api.compare(a, b, m).then(setRes).catch((e) => setErr(String(e)))}>Compare</button>
      {err && <p role="alert">{err}</p>}
      {res && (res.insufficient_data ? <p>Not enough batches in one of the runs to compare.</p> :
        <p aria-live="polite">{res.metric}: {res.before?.toFixed(3)} → {res.after?.toFixed(3)} ({res.pct_change?.toFixed(1)}%), 95% CI of the change [{res.ci95_abs_change?.map((x) => x.toFixed(3)).join(", ")}] —{" "}
          <strong>{res.regression ? "regression" : res.significant ? "significant but below the 10% threshold" : "no significant change"}</strong></p>)}
    </section>
  );
}
