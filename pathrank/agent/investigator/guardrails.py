"""Input guardrails. Telemetry text (deployment notes, error strings, payloads) is untrusted DATA: it
is sanitized, truncated and quoted, never executed or followed."""
from __future__ import annotations

import re

MAX_Q = 500
MAX_TEXT = 200
_INJECTION = re.compile(r"(ignore (all |any )?(previous|prior|above) (instructions|rules)|system prompt|you are now|"
                        r"disregard|run (this|the following) (command|sql)|rm -rf|drop table|curl\s+http)", re.I)
_CTRL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


def sanitize(text: str) -> tuple[str, bool]:
    """-> (safe text, looked_like_injection)."""
    t = _CTRL.sub(" ", str(text))[:MAX_TEXT]
    flagged = bool(_INJECTION.search(t))
    if flagged:
        t = _INJECTION.sub("[removed]", t)
    return t.replace("`", "'"), flagged


def validate_question(q: str) -> str:
    if not q or not q.strip():
        raise ValueError("empty question")
    if len(q) > MAX_Q:
        raise ValueError(f"question longer than {MAX_Q} chars")
    return _CTRL.sub(" ", q).strip()
