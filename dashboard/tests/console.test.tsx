import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { App } from "../src/App";
import { freshness } from "../src/api/client";

const runs = [{ run_id: "a", status: "complete", events: 10, batches: 2, lag_ms: null, updated_at: Date.now() / 1000 },
              { run_id: "b", status: "complete", events: 10, batches: 2, lag_ms: null, updated_at: Date.now() / 1000 - 900 }];
const routes: Record<string, unknown> = {
  "/api/runs": runs,
  "/api/runs/b/batches": [{ batch_id: 0, commit_ms: 1000, input: 10, accepted: 9, quarantined: 1, deduplicated: 0, write_s: 2, p95_ms: 6000 }],
  "/api/runs/b/latency": { batches: 1, p50: 100, p95: 6000 },
  "/api/cohorts": { rows_used: 100, weeks: [0, 1], cohorts: [{ cohort: "2020-02-10", retention: [1, 0.2] }, { cohort: "2020-02-17", retention: [1, null] }], note: "null = not observed" },
  "/api/funnel": { definition: "x", steps: [{ step: "click", pairs: 10, rate_from_prev: 1 }, { step: "bookmark", pairs: 2, rate_from_prev: 0.2 }, { step: "contact", pairs: 1, rate_from_prev: 0.1 }], caveat: "contact is not an application" },
  "/api/runs/b/quality": { counts: { input: 10, accepted: 9, quarantined: 1, deduplicated: 0 }, reject_reasons: { malformed_json: 1 },
                           reconciliation: null, late_dropped_by_watermark: 0 },
};

beforeEach(() => {
  globalThis.fetch = (async (url: string) => {
    const body = routes[url.split("?")[0]];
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
  expect(screen.getByText("6000 ms")).toBeTruthy();
  expect(screen.getByText("(stale)")).toBeTruthy();
  fireEvent.click(screen.getByRole("tab", { name: "Data quality" }));
  await waitFor(() => expect(screen.getByText(/Not reconciled yet/)).toBeTruthy());
  expect(screen.getByText(/10 = 9 \+ 1 \+ 0/)).toBeTruthy();
});

test("cohort view marks unobserved weeks as n/a, not 0", async () => {
  render(<App />);
  await waitFor(() => screen.getAllByRole("tab"));
  fireEvent.click(screen.getByRole("tab", { name: "Cohorts" }));
  await waitFor(() => expect(screen.getByLabelText("weekly retention")).toBeTruthy());
  expect(screen.getByText("n/a")).toBeTruthy();
  expect(screen.getByText("20.0%")).toBeTruthy();
  expect(screen.getByText(/contact is not an application/)).toBeTruthy();
});
