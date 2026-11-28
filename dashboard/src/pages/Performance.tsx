import { useEffect, useState } from "react";
import { api, type Batch, type Latency } from "../api/client";
import { LineChart } from "../components/LineChart";

export function Performance({ runId }: { runId: string }) {
  const [batches, setBatches] = useState<Batch[]>([]);
  const [lat, setLat] = useState<Latency | null>(null);
  const [range, setRange] = useState<{ start?: number; end?: number }>({});
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => { api.batches(runId).then(setBatches).catch((e) => setErr(String(e))); }, [runId]);
  useEffect(() => { api.latency(runId, range.start, range.end).then(setLat).catch((e) => setErr(String(e))); }, [runId, range]);
  if (err) return <p role="alert">{err}</p>;
  const t0 = batches[0]?.commit_ms ?? 0;
  return (
    <section aria-labelledby="perf-h">
      <h2 id="perf-h">Performance: {runId}</h2>
      <fieldset>
        <legend>Time range (ms since first commit)</legend>
        <label>start <input type="number" aria-label="range start" onChange={(e) => setRange((r) => ({ ...r, start: e.target.value ? t0 + Number(e.target.value) : undefined }))} /></label>{" "}
        <label>end <input type="number" aria-label="range end" onChange={(e) => setRange((r) => ({ ...r, end: e.target.value ? t0 + Number(e.target.value) : undefined }))} /></label>
      </fieldset>
      {lat && (
        <table aria-label="latency percentiles">
          <thead><tr><th>batches</th><th>p50</th><th>p90</th><th>p95</th><th>p99</th><th>max</th></tr></thead>
          <tbody><tr><td>{lat.batches}</td>{(["p50", "p90", "p95", "p99", "max"] as const).map((k) => <td key={k}>{lat[k] ?? "–"} ms</td>)}</tr></tbody>
        </table>
      )}
      <p>Percentiles are exact over the merged per-row histograms of the selected batches, not averages of per-batch p95s.</p>
      <LineChart title="Per-batch write time and p95 lag" yLabel="seconds"
        series={[{ name: "write_s", points: batches.map((b) => [b.commit_ms - t0, b.write_s]) },
                 { name: "p95 lag (s)", points: batches.filter((b) => b.p95_ms != null).map((b) => [b.commit_ms - t0, (b.p95_ms ?? 0) / 1000]) }]} />
      <a href={api.exportUrl(runId)} download>Export per-batch CSV</a>
    </section>
  );
}
