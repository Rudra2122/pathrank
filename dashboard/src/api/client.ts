// Typed client for pathrank/analytics/api.py. Every view shows freshness from the response.
export type Run = { run_id: string; status: string | null; events: number | null; batches: number | null;
  lag_ms: Record<string, number> | null; mode?: string; trigger?: string; updated_at: number };
export type Batch = { batch_id: number; commit_ms: number; input: number; accepted: number; quarantined: number;
  deduplicated: number; write_s: number; p95_ms: number | null };
export type Latency = { batches: number; exact?: boolean; note?: string; p50?: number; p90?: number; p95?: number; p99?: number; max?: number };
export type Quality = { counts: Record<string, number>; reject_reasons: Record<string, number>;
  reconciliation: Record<string, number | boolean | null> | null; late_dropped_by_watermark: number };
export type Comparison = { a: string; b: string; metric: string; before?: number; after?: number;
  pct_change?: number | null; ci95_abs_change?: [number, number]; significant?: boolean; regression: boolean | null;
  insufficient_data?: boolean };
export type Evidence = { metric: string; unit?: string; before?: number; after?: number; pct_change?: number | null;
  significant?: boolean; regression?: boolean | null };
export type Investigation = { hypothesis: string; confidence: string; answer: string; evidence: Evidence[];
  missing_metrics: string[]; unsupported_numbers_in_answer: number[] };

const BASE = (import.meta as unknown as { env?: Record<string, string> }).env?.VITE_API ?? "/api";

async function get<T>(path: string, init?: RequestInit): Promise<T> {
  const r = await fetch(BASE + path, init);
  if (!r.ok) throw new Error(`${r.status} ${await r.text()}`);
  return (await r.json()) as T;
}

export type Cohorts = { rows_used: number; users_used?: number; period?: "day" | "week"; periods?: number[];
  time_range?: [string, string]; weeks: number[]; cohorts: { cohort: string; retention: (number | null)[] }[]; note: string };
export type Funnel = { definition: string; steps: { step: string; pairs: number; rate_from_prev: number | null; rate_base?: string | null }[]; caveat: string };

export const api = {
  // whole time range, hash-sampled users, daily (v2.0: the first 2M rows = the first hours of OLX)
  cohorts: (period: "D" | "W" = "D", sampleUsers = 100_000) => get<Cohorts>(`/cohorts?period=${period}&sample_users=${sampleUsers}`),
  funnel: (gapS = 1800) => get<Funnel>(`/funnel?gap_s=${gapS}`),
  runs: () => get<Run[]>("/runs"),
  batches: (id: string) => get<Batch[]>(`/runs/${encodeURIComponent(id)}/batches`),
  latency: (id: string, start?: number, end?: number) =>
    get<Latency>(`/runs/${encodeURIComponent(id)}/latency` + (start || end ? `?${new URLSearchParams({
      ...(start ? { start_ms: String(start) } : {}), ...(end ? { end_ms: String(end) } : {}) })}` : "")),
  quality: (id: string) => get<Quality>(`/runs/${encodeURIComponent(id)}/quality`),
  compare: (a: string, b: string, metric: string) =>
    get<Comparison>(`/compare?${new URLSearchParams({ a, b, metric })}`),
  investigate: (question: string, run_id: string, baseline_run_id: string) =>
    get<Investigation>("/investigate", { method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ question, run_id, baseline_run_id }) }),
  exportUrl: (id: string) => `${BASE}/runs/${encodeURIComponent(id)}/export.csv`,
};

export function freshness(updatedAtS: number, nowMs = Date.now(), staleAfterS = 300) {
  const age = Math.max(0, nowMs / 1000 - updatedAtS);
  return { ageS: Math.round(age), stale: age > staleAfterS };
}
