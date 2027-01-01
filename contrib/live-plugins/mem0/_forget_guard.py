"""LOCAL PATCH: refuse mem0_add / mem0_update content the user asked to FORGET.

"Forget" is recorded by the holographic store as a tombstone: table ``forgotten`` (fact_id, forgotten_at,
digests = JSON list of HMAC-SHA256 hex digests).  digest = HMAC-SHA256(tombstone_key, normalize(text)).
The key lives ONLY in that SQLite file (table ``meta``, key 'tombstone_key'); this module opens the file
read-only at call time and never copies, logs or returns the key.

Config (all optional, mem0.json or env):
  forget_guard            true (default) | false   -> master switch
  forget_guard_db         path to holographic memory_store.db; default = the DEFAULT profile's
                          <root>/memory_store.db (tombstones were recorded there)
  forget_guard_fact_ids   list of tombstone fact_ids to enforce; default = all rows in ``forgotten``
  forget_guard_strict     false (default: fail-open, log a warning if the DB/key is unreadable)
                          | true (fail-closed: refuse the write)
Limits: exact match after normalisation only (NFKC, casefold, whitespace, end punctuation); paraphrases pass.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import sqlite3
import unicodedata
from pathlib import Path

logger = logging.getLogger(__name__)


def normalize(text: str) -> str:
    # must stay identical to plugins/holographic/history.py::normalize
    return " ".join(unicodedata.normalize("NFKC", text or "").casefold().split()).strip(" .!?;,")


def _truthy(value, default=True):
    if value is None:
        return default
    if isinstance(value, str):
        return value.strip().lower() not in ("false", "0", "no", "off")
    return bool(value)


def _default_db() -> Path:
    from hermes_constants import get_hermes_home

    home = Path(get_hermes_home())
    root = home.parent.parent if home.parent.name == "profiles" else home
    return root / "memory_store.db"


def check(text: str, config: dict | None = None) -> None:
    """Raise PermissionError when *text* matches a forgotten fact. Silent otherwise."""
    cfg = config or {}
    if not _truthy(cfg.get("forget_guard", os.environ.get("MEM0_FORGET_GUARD")), True):
        return
    strict = _truthy(cfg.get("forget_guard_strict"), False)
    db = Path(cfg.get("forget_guard_db") or os.environ.get("MEM0_FORGET_GUARD_DB") or _default_db())
    ids = cfg.get("forget_guard_fact_ids")
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=2)
        try:
            row = con.execute("SELECT value FROM meta WHERE key = 'tombstone_key'").fetchone()
            if not row:
                return  # no tombstones were ever recorded here
            key = bytes.fromhex(row[0])
            digest = hmac.new(key, normalize(text).encode("utf-8"), hashlib.sha256).hexdigest()
            rows = con.execute("SELECT fact_id, digests FROM forgotten").fetchall()
        finally:
            con.close()
    except Exception as exc:  # unreadable DB / schema: never include secrets in the message
        logger.warning("mem0 forget-guard unavailable (%s)", type(exc).__name__)
        if strict:
            raise PermissionError("forget-guard unavailable and strict mode is on") from None
        return
    for fact_id, digests in rows:
        if ids is not None and fact_id not in ids:
            continue
        try:
            if digest in json.loads(digests or "[]"):
                raise PermissionError(
                    f"Refused: this content was explicitly forgotten (tombstone fact #{fact_id}). "
                    "Ask the user before re-storing it.")
        except (ValueError, TypeError):
            continue
