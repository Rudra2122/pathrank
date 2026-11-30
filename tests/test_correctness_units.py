"""Correctness building blocks without Spark: validation rules, commit exclusivity, offset continuity,
and window reconciliation against deliberately corrupted output (a validator that has never seen
bad data is itself unverified)."""
import json
import threading

import numpy as np
import pandas as pd
import pytest

from pathrank.streaming.identity import envelope, event_id
from pathrank.streaming.reconciliation import offset_report, reconcile_windows, reference_windows
from pathrank.streaming.sink import CommitStore, offsets_complete, percentiles
from pathrank.streaming.validation import Rules, validate_record

NOW = 1_700_000_000_000


def env(**kw):
    d = {"event_id": "v:1", "schema_version": 1, "source": "olx", "user": 5, "item": 7, "event": "click",
         "ts": 1_600_000_000, "ingested_at_ms": NOW, "replay_run_id": "r"}
    d.update(kw)
    return json.dumps({k: v for k, v in d.items() if v is not ...}).encode()


CASES = [
    (env(), None),
    (b"", "empty_payload"),
    (None, "empty_payload"),
    (b"x" * 5000, "oversized_payload"),
    (b"{not json", "malformed_json"),
    (b"[1,2]", "malformed_json"),
    (env(schema_version=2), "unsupported_schema_version"),
    (env(schema_version=...), "unsupported_schema_version"),
    (env(event_id=...), "missing_event_id"),
    (env(event_id=""), "missing_event_id"),
    (env(user=...), "missing_user"),
    (env(user=None), "missing_user"),
    (env(item=...), "missing_item"),
    (env(item=0), None),                       # OLX really has item id 0 (21 of the first 5M events)
    (env(user=-1), "invalid_id"),
    (env(item=-3), "invalid_id"),
    (env(user=2**63), "invalid_id"),          # overflows int64
    (env(user=1.5), "invalid_id"),
    (env(user="12"), "invalid_id"),
    (env(event="purchase"), "unsupported_event_type"),
    (env(ts=...), "missing_ts"),
    (env(ts=100), "ts_too_old"),
    (env(ts=NOW // 1000 + 301), "future_ts"),
    (env(ts=NOW // 1000 + 299), None),        # within allowed producer skew
]


@pytest.mark.parametrize("raw,reason", CASES)
def test_validate_record(raw, reason):
    assert validate_record(raw, NOW, Rules()) == reason


def test_envelope_is_stable_and_ids_distinguish_identical_payloads():
    a = envelope(event_id("abc", 1), 5, 7, "click", 10, 0, "r")
    b = envelope(event_id("abc", 2), 5, 7, "click", 10, 0, "r")   # same payload, different event
    assert a != b and json.loads(a)["event_id"] == "abc:1"
    assert a == envelope("abc:1", 5, 7, "click", 10, 0, "r")       # deterministic bytes


def test_commit_store_exclusive_under_concurrency(tmp_path):
    store = CommitStore(tmp_path.as_uri())
    wins = []

    def go(i):
        wins.append(store.put_exclusive("r1", 0, {"writer": i}))
    ts = [threading.Thread(target=go, args=(i,)) for i in range(16)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert sum(wins) == 1                                   # exactly one writer commits
    assert store.get("r1", 0)["writer"] in range(16)
    assert not list((tmp_path / "_commits" / "run_id=r1").glob(".*tmp"))   # no temp leftovers


def test_offset_report_detects_gaps_overlaps_holes_and_uncovered():
    good = [{"run_id": "r", "batch_id": 0, "offsets": {"0": [0, 9, 10]}},
            {"run_id": "r", "batch_id": 1, "offsets": {"0": [10, 19, 10]}}]
    assert offset_report(good, {"0": 19})["ok"]
    gap = [good[0], {"run_id": "r", "batch_id": 1, "offsets": {"0": [12, 19, 8]}}]
    assert offset_report(gap)["gaps_between_batches"]
    hole = [{"run_id": "r", "batch_id": 0, "offsets": {"0": [0, 9, 8]}}]
    assert offset_report(hole)["in_batch_holes"]
    over = [good[0], {"run_id": "r", "batch_id": 1, "offsets": {"0": [5, 19, 15]}}]
    assert offset_report(over)["overlaps"]
    assert offset_report(good, {"0": 25})["uncovered_expected"]
    assert offsets_complete({"0": [0, 19]}, {"0": 19}) and not offsets_complete({"0": [0, 18]}, {"0": 19})


def _events(n=2000, seed=1):
    r = np.random.default_rng(seed)
    return pd.DataFrame({"user": r.integers(1, 50, n), "item": r.integers(1, 30, n),
                         "event": r.choice(["click", "chat_click", "bookmark"], n),
                         "ts": np.sort(1_600_000_000 + r.integers(0, 6 * 3600, n))})


def _as_output(jp):
    return jp.assign(we=jp.ws + 3600)


def test_window_reference_matches_itself_and_catches_corruption():
    ev = _events()
    jp, _ = reference_windows(ev)
    closed_by = int(ev.ts.max()) - 3600
    ok = reconcile_windows(jp, _as_output(jp), "item", ["events", "contacts"], closed_by)
    assert ok["pass"] and ok["matched"] == len(jp)

    closed = jp[jp.ws + 3600 <= closed_by]
    i = closed.index[0]
    corruptions = {
        "deleted": _as_output(jp.drop(i)),
        "duplicated": _as_output(pd.concat([jp, jp.loc[[i]]])),
        "modified": _as_output(jp.assign(events=np.where(jp.index == i, jp.events + 1, jp.events))),
        "replaced": _as_output(pd.concat([jp.drop(i), jp.loc[[i]].assign(item=99999)])),
        "nulled": _as_output(jp.assign(contacts=jp.contacts.astype("float").where(jp.index != i))),
    }
    for name, got in corruptions.items():
        r = reconcile_windows(jp, got, "item", ["events", "contacts"], closed_by)
        assert not r["pass"], f"reconciliation passed corrupted output: {name}"
    nul = reconcile_windows(jp, corruptions["nulled"], "item", ["events", "contacts"], closed_by)
    assert nul["contacts_null_mismatches"] == 1             # the old max(|diff|) check missed this


def test_open_windows_are_provisional_not_failures():
    ev = _events()
    jp, _ = reference_windows(ev)
    closed_by = int(ev.ts.max()) - 3600
    open_ = jp[jp.ws + 3600 > closed_by]
    r = reconcile_windows(jp, _as_output(jp.drop(open_.index)), "item", ["events", "contacts"], closed_by)
    assert r["pass"] and r["open_at_end"] == len(open_)
    assert r["events_in_open_windows"] == int(open_.events.sum())


def test_percentiles_include_min_for_negative_lag():
    from collections import Counter
    p = percentiles(Counter({-5: 1, 10: 98, 20: 1}))
    assert p["min"] == -5 and p["p50"] == 10


def test_offset_loss_start_gap_and_idle():
    from pathrank.streaming.sink import offset_loss
    exp_last, exp_first = {"0": 99, "1": 49}, {"0": 0, "1": 0}
    # retention removed offsets 0..59 of partition 0; the stream started at 60 and reached the end
    got = offset_loss({"0": [60, 99], "1": [0, 49]}, exp_last, exp_first)
    assert got == {"0": {"kind": "start_gap", "missing": [0, 59]}}
    # complete and contiguous from the first acked offset: no loss
    assert offset_loss({"0": [0, 99], "1": [0, 49]}, exp_last, exp_first) == {}
    # nothing readable at all: only flagged once the stream is idle
    assert offset_loss({}, exp_last, exp_first) == {}
    idle = offset_loss({}, exp_last, exp_first, idle=True)
    assert set(idle) == {"0", "1"} and idle["0"]["kind"] == "never_readable"
    # a replay producer writing duplicates later in the log does not look like loss
    assert offset_loss({"0": [0, 99]}, {"0": 99}, {"0": 100}) == {}


def test_dedup_reads_a_bounded_number_of_manifests(tmp_path):
    """v2.0 re-read every manifest within 2 days of event time, i.e. the whole run on a time-ordered
    replay, so dedup cost grew with run length. Now a batch only reads manifests that contain one of
    its own event seconds: constant per batch, however long the run is."""
    from pathrank.streaming.sink import CommitStore, committed_dirs
    store = CommitStore(str(tmp_path))
    for b in range(500):                                   # 500 committed batches, 10 s of event time each
        lo = 1_581_465_600 + 10 * b
        store.put_exclusive("r", b, {"format": "pathrank-commit/1", "run_id": "r", "batch_id": b,
                                     "ts_min": lo, "ts_max": lo + 9,
                                     "tables": {"bronze": {"path": f"/x/{b}", "rows": 1}}})
    newest = list(range(1_581_465_600 + 4990, 1_581_465_600 + 5000))
    assert committed_dirs(None, str(tmp_path), ts_points=newest) == ["/x/499"]
    # a replayed OLD event (any age) still finds its original batch: exact, no horizon needed
    assert committed_dirs(None, str(tmp_path), ts_points=[1_581_465_600 + 3]) == ["/x/0"]
    # the v2.0 rule (range [min - 2 days, max]) selected every batch
    assert len(committed_dirs(None, str(tmp_path), ts_range=(newest[0] - 2 * 86400, newest[-1]))) == 500


def test_manifest_cache_rereads_only_changed_files(tmp_path):
    from pathrank.streaming import sink
    store = sink.CommitStore(str(tmp_path))
    store.put_exclusive("r", 0, {"format": "pathrank-commit/1", "run_id": "r", "batch_id": 0})
    assert store.list("r")[0]["batch_id"] == 0
    n = len(sink._MANIFESTS)
    store.list("r")
    assert len(sink._MANIFESTS) == n                      # second listing parsed nothing new


def test_rolling_windows_get_distinct_test_days():
    import pandas as pd
    from pathrank.config import load_config
    from pathrank.features.pipeline import time_cutoffs
    apps = pd.DataFrame({"ts": pd.date_range("2020-02-12", "2020-02-26", periods=1000)})
    sp = load_config("configs/olx.yaml").split
    tests = []
    for d in range(3):
        sp.shift_days = d
        tests.append(time_cutoffs(apps, sp)["test"])
    assert len(set(tests)) == 3 and tests[0] - tests[2] == pd.Timedelta(days=2)
