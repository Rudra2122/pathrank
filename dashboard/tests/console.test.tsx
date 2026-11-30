import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { App } from "../src/App";
import { freshness } from "../src/api/client";

const runs = [{ run_id: "a", status: "complete", events: 10, batches: 2, lag_ms: null, updated_at: Date.now() / 1000 },
              { run_id: "b", status: "complete", events: 10, batches: 2, lag_ms: null, updated_at: Date.now() / 1000 - 900 }];
const routes: Record<string, unknown> = {
  "/api/runs": runs,
  "/api/runs/b/batches": [{ batch_id: 0, commit_ms: 1000, input: 10, accepted: 9, quarantined: 1, deduplicated: 0, write_s: 2, p95_ms: 6000 }],
  "/api/runs/b/latency": { batches: 1, p50: 100, p95: 6000 },
  "/api/cohorts": { rows_used: 100, users_used: 40, period: "day", periods: [0, 1], time_range: ["2020-02-12 00:00:00", "2020-02-25 23:00:00"], weeks: [0, 1], cohorts: [{ cohort: "2020-02-10", retention: [1, 0.2] }, { cohort: "2020-02-17", retention: [1, null] }], note: "null = not observed" },
  "/api/funnel": { definition: "x", steps: [{ step: "click", pairs: 10, rate_from_prev: 1 }, { step: "bookmark", pairs: 2, rate_from_prev: 0.2 }, { step: "contact", pairs: 1, rate_from_prev: 0.1, rate_base: "click" }], caveat: "contact is not an application" },
  "/api/runs/b/quality": { counts: { input: 10, accepted: 9, quarantined: 1, deduplicated: 0 }, reject_reasons: { malformed_json: 1 },
                           reconciliation: null, late_dropped_by_watermark: 0 },
};

beforeEach(() => {
  globalThis.fetch = (async (url: string) => {
    const path = url.split("?")[0];
    const lo = (globalThis as any).__latOverride;
    const body = lo && path.endsWith("/latency") ? lo : routes[path];
    return { ok: body !== undefined, status: body ? 200 : 404, json: async () => body, text: async () => "nf" } as Response;
  }) as typeof fetch;
});

test("freshness flags stale data", () => {
  expect(freshness(0, 400_000).stale).toBe(true);
  expect(freshness(399, 400_000).stale).toBe(false);
});

test("shows exact latency, stale marker and unreconciled state", async () => {
  render(<App />);
  await waitFor(() => expect(screen.getByLabelText("latency percentiles")).toBeTruthy());
  expect(screen.getByText("6.00 s")).toBeTruthy();
  expect(screen.getByText("(stale)")).toBeTruthy();
  fireEvent.click(screen.getByRole("tab", { name: "Data quality" }));
  await waitFor(() => expect(screen.getByText(/Not reconciled yet/)).toBeTruthy());
  expect(screen.getByText(/10 = 9 \+ 1 \+ 0/)).toBeTruthy();
});

test("cohort view marks unobserved days as n/a, not 0, and names the funnel denominator", async () => {
  render(<App />);
  await waitFor(() => screen.getAllByRole("tab"));
  fireEvent.click(screen.getByRole("tab", { name: "Cohorts" }));
  await waitFor(() => expect(screen.getByLabelText("cohort retention")).toBeTruthy());
  expect(screen.getByText("n/a")).toBeTruthy();
  expect(screen.getByText("20.0%")).toBeTruthy();
  expect(screen.getByText("day 1")).toBeTruthy();
  expect(screen.getByText(/2020-02-12 to 2020-02-25/)).toBeTruthy();
  expect(screen.getByText(/10.0% of click/)).toBeTruthy();       // contact rate is of clicks, not bookmarks
  expect(screen.getByText(/contact is not an application/)).toBeTruthy();
});

test("latency says when it is an upper bound from the run summary", async () => {
  (globalThis as any).__latOverride = { batches: 3, exact: false, note: "upper bound: max of per-batch percentiles (no histograms)", p50: 1000, p95: 4000 };
  render(<App />);
  await waitFor(() => expect(screen.getByText(/Approximate: upper bound/)).toBeTruthy());
  delete (globalThis as any).__latOverride;
});

test("chart axes use nice ticks and readable numbers", async () => {
  const { niceTicks, fmt } = await import("../src/components/LineChart");
  expect(niceTicks(87)).toEqual([0, 20, 40, 60, 80, 100]);
  expect(fmt(1_665_920)).toBe("1.7M");
  expect(fmt(0.6147)).toBe("0.61");
});
