import { useState } from "react";
import { api, type Investigation, type Run } from "../api/client";

export function Investigate({ runs }: { runs: Run[] }) {
  const [q, setQ] = useState("Why did p95 latency increase?");
  const [base, setBase] = useState(runs[0]?.run_id ?? "");
  const [cand, setCand] = useState(runs[1]?.run_id ?? "");
  const [r, setR] = useState<Investigation | null>(null);
  const [err, setErr] = useState<string | null>(null);
  return (
    <section aria-labelledby="inv-h">
      <h2 id="inv-h">Investigate</h2>
      <label>Question <input aria-label="question" maxLength={500} value={q} onChange={(e) => setQ(e.target.value)} size={60} /></label>
      <div>
        <label>baseline <select aria-label="baseline run" value={base} onChange={(e) => setBase(e.target.value)}>{runs.map((x) => <option key={x.run_id}>{x.run_id}</option>)}</select></label>{" "}
        <label>candidate <select aria-label="candidate run" value={cand} onChange={(e) => setCand(e.target.value)}>{runs.map((x) => <option key={x.run_id}>{x.run_id}</option>)}</select></label>{" "}
        <button onClick={() => api.investigate(q, cand, base).then(setR).catch((e) => setErr(String(e)))}>Ask</button>
      </div>
      {err && <p role="alert">{err}</p>}
      {r && (
        <article aria-live="polite">
          <p><strong>{r.hypothesis.replace(/_/g, " ")}</strong> (confidence: {r.confidence})</p>
          <p>{r.answer}</p>
          <table aria-label="evidence"><thead><tr><th>metric</th><th>before</th><th>after</th><th>change</th><th>significant</th></tr></thead>
            <tbody>{r.evidence.map((e) => <tr key={e.metric}><td>{e.metric}</td><td>{e.before?.toFixed(3) ?? "–"}</td><td>{e.after?.toFixed(3) ?? "–"}</td>
              <td>{e.pct_change != null ? `${e.pct_change.toFixed(1)}%` : "–"}</td><td>{e.significant == null ? "–" : String(e.significant)}</td></tr>)}</tbody></table>
          {r.missing_metrics.length > 0 && <p>Not checked (no data): {r.missing_metrics.join(", ")}</p>}
        </article>
      )}
    </section>
  );
}
