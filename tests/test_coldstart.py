import numpy as np
import pandas as pd


def test_cold_start_retrievers_use_only_past_and_open_jobs(built):
    from pathrank.features.pipeline import AsOf, load_store
    from pathrank.retrieval.coldstart import blend, decayed_popularity, top_k, trending
    s = load_store(built)
    c = s.cutoffs
    T = AsOf(s, c["test"], c["end"] + pd.Timedelta(seconds=1), built.two_tower.hash_buckets)
    d = decayed_popularity(T, 3.0)
    assert d.shape == T.catalog.shape and (d >= 0).all()
    # total decayed mass <= number of past interactions on catalog jobs (weights <= 1, no future rows)
    assert d.sum() <= np.isin(T.hist.jidx, T.catalog).sum() + 1e-6
    assert (T.hist.ts < T.t).all()
    tr = trending(T)
    assert np.isfinite(tr).all()
    b = blend(T, 50, {"decayed": 0.7, "trending": 0.3})
    assert len(b) == len(set(b.tolist())) == 50 and np.isin(b, T.catalog).all()
    assert set(top_k(T, d, 10)) <= set(T.catalog)
