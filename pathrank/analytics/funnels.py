"""Ordered, session-aware funnel on the event types OLX actually has.

OLX has no impression, application or hire event. What exists per (user, job): `click` (open the ad),
`bookmark`, and contact events (chat_click, contact_chat, contact_phone_click_1/2/3,
contact_partner_click). So the funnel is:  click -> bookmark (optional step) -> contact.
"Contact" is the closest thing to conversion in this data; it is NOT an application.

A step counts only if it happens after the previous step for the same (user, job) inside the same
session (gap <= session_gap_s between consecutive events of that user)."""
from __future__ import annotations

import numpy as np
import pandas as pd

from ..streaming import CONTACT_EVENTS

STEPS = ("click", "bookmark", "contact")


def sessionize(ev: pd.DataFrame, gap_s: int = 1800) -> pd.DataFrame:
    e = ev.sort_values(["user", "ts"], kind="stable")
    new = (e.user != e.user.shift()) | (e.ts - e.ts.shift() > gap_s)
    return e.assign(session=new.cumsum())


def funnel(ev: pd.DataFrame, gap_s: int = 1800, skip_bookmark: bool = True) -> dict:
    e = sessionize(ev, gap_s)
    e = e.assign(step=np.where(e.event == "click", "click",
                               np.where(e.event == "bookmark", "bookmark",
                                        np.where(e.event.isin(CONTACT_EVENTS), "contact", None))))
    e = e[e.step.notna()]
    first = e.pivot_table(index=["session", "user", "item"], columns="step", values="ts", aggfunc="min")
    for s in STEPS:
        if s not in first:
            first[s] = np.nan
    c = first["click"].notna()
    b = c & first["bookmark"].notna() & (first["bookmark"] >= first["click"])
    k_after = first["contact"].notna() & (first["contact"] >= first["click"])
    k = (c & k_after) if skip_bookmark else (b & (first["contact"] >= first["bookmark"]))
    n_c, n_b, n_k = int(c.sum()), int(b.sum()), int(k.sum())
    return {"definition": "per (session, user, job): click -> bookmark -> contact, ordered by first occurrence",
            "session_gap_s": gap_s, "contact_requires_bookmark": not skip_bookmark,
            # rate_base names the denominator: by default contact does NOT require a bookmark, so its
            # rate is "of clicks" (v2.0's console printed it as "% of previous" = of bookmarks)
            "steps": [{"step": "click", "pairs": n_c, "rate_from_prev": 1.0, "rate_base": None},
                      {"step": "bookmark", "pairs": n_b, "rate_from_prev": n_b / n_c if n_c else None, "rate_base": "click"},
                      {"step": "contact", "pairs": n_k, "rate_from_prev": (n_k / (n_b if not skip_bookmark else n_c))
                       if (n_b if not skip_bookmark else n_c) else None,
                       "rate_base": "bookmark" if not skip_bookmark else "click"}],
            "unordered_contacts_excluded": int((first["contact"].notna() & ~k_after).sum()),
            "caveat": "contact is not an application; OLX has no apply event"}
