import { useEffect, useState } from "react";
import { api, type Cohorts as C, type Funnel } from "../api/client";

export function Cohorts() {
  const [c, setC] = useState<C | null>(null);
  const [f, setF] = useState<Funnel | null>(null);
  const [gap, setGap] = useState(1800);
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => { api.cohorts().then(setC).catch((e) => setErr(String(e))); }, []);
  useEffect(() => { api.funnel(gap).then(setF).catch((e) => setErr(String(e))); }, [gap]);
  if (err) return <p role="alert">{err}</p>;
  return (
    <section aria-labelledby="co-h">
      <h2 id="co-h">Cohorts and funnel</h2>
      {c && (
        <>
          <table aria-label="weekly retention">
            <thead><tr><th>cohort</th>{c.weeks.map((w) => <th key={w}>wk {w}</th>)}</tr></thead>
            <tbody>{c.cohorts.map((r) => (
              <tr key={r.cohort}><th scope="row">{r.cohort}</th>
                {r.retention.map((v, i) => <td key={i} style={{ background: v == null ? "#eee" : `rgba(37,99,235,${v})`, color: v != null && v > 0.5 ? "#fff" : undefined }}>
                  {v == null ? "n/a" : `${(v * 100).toFixed(1)}%`}</td>)}</tr>))}</tbody>
          </table>
          <p>{c.note}. Based on {c.rows_used.toLocaleString()} events.</p>
        </>
      )}
      {f && (
        <>
          <h3>Funnel</h3>
          <label>session gap (s) <input type="number" aria-label="session gap" min={60} max={86400} value={gap} onChange={(e) => setGap(Number(e.target.value) || 1800)} /></label>
          <ol aria-label="funnel steps">{f.steps.map((s) => <li key={s.step}>{s.step}: {s.pairs.toLocaleString()} {s.rate_from_prev != null && s.step !== "click" ? `(${(s.rate_from_prev * 100).toFixed(1)}% of previous)` : ""}</li>)}</ol>
          <p><em>{f.caveat}</em></p>
        </>
      )}
    </section>
  );
}
