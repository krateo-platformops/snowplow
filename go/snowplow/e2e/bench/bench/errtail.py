"""#1690: the part of a failed command's stderr worth showing. A fixed tail (`text[-200:]`) cut run 34's real cause off the front: podman
printed a warning line and THEN the error, and the bench showed the end of the warning's timestamp and nothing of the error.

    why(text) = the head (first HEAD chars), then the LAST line that starts with `Error:` (whole, up to ERR_CHARS), else the tail.

Imports nothing from bench (the identity redaction stays with the caller: bench.identity.redact_text where an account can appear).
"""

from __future__ import annotations

HEAD = 160
TAIL = 300
ERR_CHARS = 400


def why(text: str | None, *, head: int = HEAD, tail: int = TAIL) -> str:
    t = (text or "").strip()
    if not t:
        return ""
    errs = [ln.strip() for ln in t.splitlines() if ln.strip().startswith("Error:")]
    if errs:
        e = errs[-1][:ERR_CHARS]
        first = t.splitlines()[0].strip()
        if first.startswith("Error:") or first == errs[-1]:
            return e
        return f"{first[:head]} ... {e}"
    return t if len(t) <= head + tail else f"{t[:head]} ... {t[-tail:]}"
