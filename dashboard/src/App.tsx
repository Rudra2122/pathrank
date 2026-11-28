import { useEffect, useState } from "react";
import { api, freshness, type Run } from "./api/client";
import { Cohorts } from "./pages/Cohorts";
import { Compare } from "./pages/Compare";
import { DataQuality } from "./pages/DataQuality";
import { Investigate } from "./pages/Investigate";
import { Performance } from "./pages/Performance";

const TABS = ["Performance", "Data quality", "Regression check", "Investigate", "Cohorts"] as const;
export function App() {
  const [runs, setRuns] = useState<Run[]>([]);
  const [run, setRun] = useState<string>("");
  const [tab, setTab] = useState<(typeof TABS)[number]>("Performance");
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => { api.runs().then((r) => { setRuns(r); setRun(r[r.length - 1]?.run_id ?? ""); }).catch((e) => setErr(String(e))); }, []);
  const cur = runs.find((r) => r.run_id === run);
  const f = cur ? freshness(cur.updated_at) : null;
  return (
    <main style={{ fontFamily: "system-ui", maxWidth: 960, margin: "0 auto", padding: 16 }}>
      <h1>PathRank analytics</h1>
      {err && <p role="alert">API unreachable: {err}</p>}
      <label>Run <select aria-label="run" value={run} onChange={(e) => setRun(e.target.value)}>{runs.map((r) => <option key={r.run_id}>{r.run_id}</option>)}</select></label>
      {cur && <span style={{ marginLeft: 12 }}>status {cur.status ?? "unknown"} · updated {f!.ageS}s ago {f!.stale && <strong role="status">(stale)</strong>}</span>}
      <nav role="tablist" aria-label="views" style={{ margin: "12px 0" }}>
        {TABS.map((t) => <button key={t} role="tab" aria-selected={tab === t} onClick={() => setTab(t)} style={{ marginRight: 6, fontWeight: tab === t ? 700 : 400 }}>{t}</button>)}
      </nav>
      {run && tab === "Performance" && <Performance runId={run} />}
      {run && tab === "Data quality" && <DataQuality runId={run} />}
      {tab === "Regression check" && runs.length > 1 && <Compare runs={runs} />}
      {tab === "Investigate" && runs.length > 1 && <Investigate runs={runs} />}
      {tab === "Cohorts" && <Cohorts />}
      {(tab === "Regression check" || tab === "Investigate") && runs.length < 2 && <p>Needs at least two runs.</p>}
    </main>
  );
}
