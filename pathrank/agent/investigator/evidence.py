"""Every number in an explanation must trace to retrieved evidence."""
from __future__ import annotations

import re

_NUM = re.compile(r"(?<![\w.])[-+]?\d[\d,]*(?:\.\d+)?(?:[eE][-+]?\d+)?")


def numbers_in(text: str) -> list[float]:
    out = []
    for m in _NUM.findall(text):
        try:
            out.append(float(m.replace(",", "")))
        except ValueError:
            pass
    return out


def allowed_numbers(evidence: list[dict]) -> set[float]:
    vals = set()
    for e in evidence:
        for k, v in e.items():
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                for x in (v, abs(v)):
                    vals |= {round(x, d) for d in (0, 1, 2, 3)}
    return vals


def unsupported(text: str, evidence: list[dict], extra: frozenset = frozenset({95, 99, 50, 10, 90, 1, 2, 3})) -> list[float]:
    """Numbers in text that match no evidence value at display precision (0.5% relative or 0.006
    absolute, which covers 2-3 decimal / thousands rounding and nothing looser). The 10% regression
    threshold, small ordinals and percentile names are allowed."""
    ok = allowed_numbers(evidence) | set(extra)
    return [n for n in numbers_in(text)
            if not any(abs(n - v) <= max(0.006, 0.005 * abs(v)) for v in ok)]
