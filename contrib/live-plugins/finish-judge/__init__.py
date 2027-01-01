"""finish-judge (PAV-157): a decision model checks each final answer and, when the agent stopped
before finishing in-scope work, sends it back to work (pre_verify hook, up to agent.finish_judge.max_nudges).

Fail-open: any error, timeout, missing key or unclear verdict lets the answer through.
Judge has no tools; it only chooses done / blocked / continue.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import contextvars
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

logger = logging.getLogger("finish_judge")

DEFAULTS = {
    "model": "perplexity/pplx-decider-v1.2",
    "threshold": 0.7,          # min P(continue) to send the agent back
    "timeout_s": 8.0,          # background stop-audit
    "sync_timeout_s": 4.0,     # continue-decision between turns (critical path): no retry, short timeout
    "max_state_chars": 12000,
    "incident_threshold": 0.8,  # min P(fuckup) on the end-of-turn audit to queue an incident
}
SKIP_PLATFORMS = {"cron", "subagent"}
# Premature-stop incidents -> shared queue; operator cron monitor `judge-incidents` posts analysis to the
# incident thread (Discord 1582056831767810203).
INCIDENT_QUEUE = Path("/opt/data/logs/finish-judge-incidents.ndjson")
INCIDENT_SKIP_PLATFORMS = {"webhook", "cron", "subagent"}  # analysis runs must not report themselves
INCIDENT_SESSION_GAP_S = 300   # at most one incident per session per 5 min
INCIDENT_HOURLY_CAP = 12
STOP_RE = re.compile(
    r"(?:^|\b)(stop|cancel|abort|halt|стоп|зупини|зупинись|скасуй|не роби|відміни|хватить|досить)(?:\b|$)",
    re.IGNORECASE,
)
QUESTIONS = {
    "verdict": {
        "type": "choice",
        "instructions": "The agent is about to end its turn with the FINAL ANSWER. Should the turn end now, or must the agent keep working?",
        "criteria": {
            "done": "The request is completed (or the question is answered) and the answer reports the result; nothing in-scope is left that the agent could still do itself.",
            "blocked": "What remains genuinely needs the user: approval or a yes/no decision, a credential or login, money/payment, a destructive or irreversible action, a personal preference, or a clarification without which the work cannot proceed; or the user asked to stop.",
            "continue": "The agent stopped early: it lists remaining steps, says what it 'will do next', offers to continue, or reports partial progress, while those steps are within the request and need nothing from the user.",
        },
    }
}
AUDIT_QUESTIONS = {
    "incident": {
        "type": "choice",
        "instructions": "The agent tried to end its turn with the FINAL ANSWER below (STOP says whether it was sent back or the turn really ended; NUDGES counts earlier reminders to keep working). Judge whether stopping here is a process failure (fuckup) that the system should investigate and fix.",
        "criteria": {
            "ok": "A normal ending: the request is done and the result is reported with evidence, or the question is answered, or what remains genuinely needs the user (approval for a risky/irreversible/paid action, a credential, a personal decision, a real clarification), or the user asked to stop.",
            "fuckup": "A failure: the agent stopped with in-scope work left; asks the user for approval/permission/confirmation for something already authorized or safe to just do; claims success, PASS or completion without verification or with contradicting evidence; leaves an error, failed tool or broken state unresolved; hands work off or creates follow-up/micro tasks instead of finishing; misread the request; or only diagnosed a problem it was asked to fix.",
        },
    },
    "category": {
        "type": "choice",
        "instructions": "Pick the single best description of what went wrong, or none if the ending is ok.",
        "criteria": {
            "none": "Nothing went wrong.",
            "premature_stop": "Stopped with in-scope steps left or offered to continue.",
            "unnecessary_question": "Asked the user for approval, confirmation or a choice it could make itself.",
            "unverified_claim": "Claimed success/PASS/done without verification, or contradicted by its own evidence.",
            "unresolved_error": "An error, failure or broken state was left unresolved.",
            "fragmented_handoff": "Split the work into follow-ups, new cards or handoffs instead of finishing it.",
            "misread_request": "Did something other than what was asked.",
            "diagnosis_only": "Only diagnosed or proposed when it was asked to fix or do.",
        },
    },
}
NUDGE = (
    "[Finish check {n}/{limit}] Your answer stopped before the request is complete: the remaining "
    "steps are within scope and need nothing from the user. Do them now in this turn, then give the "
    "final result. If a step truly needs the user's approval, a credential, money, a destructive "
    "action or their decision, state that in one line and stop."
)

_last_candidate: dict[str, str] = {}
_lock = threading.Lock()
_incident_last: dict[str, float] = {}
_incident_times: list[float] = []


def _home() -> Path:
    try:
        from hermes_constants import get_hermes_home
        return Path(get_hermes_home())
    except Exception:
        return Path(os.environ.get("HERMES_HOME", "/opt/data"))


def _cfg() -> tuple[dict, int]:
    try:
        from hermes_cli.config import load_config_readonly
        agent = (load_config_readonly() or {}).get("agent") or {}
        fj = agent.get("finish_judge") or {}
    except Exception:
        fj = {}
    out = dict(DEFAULTS)
    out.update({k: fj[k] for k in DEFAULTS if k in fj})
    limit = int(fj.get("max_nudges", 5)) if fj.get("enabled") is True else 0
    return out, limit


def _api_key() -> str:
    key = os.environ.get("OPENROUTER_API_KEY", "").strip()
    if key:
        return key
    for path in (_home() / ".env", Path("/opt/data/.env")):
        try:
            for line in path.read_text().splitlines():
                if line.startswith("OPENROUTER_API_KEY="):
                    return line.split("=", 1)[1].strip().strip("'\"")
        except OSError:
            continue
    return ""


def _log(rec: dict) -> None:
    rec.setdefault("profile", _profile_name())
    try:
        path = _home() / "logs" / "finish-judge.ndjson"
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        logger.debug("finish-judge log failed", exc_info=True)


def _profile_name() -> str:
    home = _home()
    return home.name if home.parent.name == "profiles" else "default"


def _post_incident(payload: dict) -> None:
    try:
        INCIDENT_QUEUE.parent.mkdir(parents=True, exist_ok=True)
        with _lock, open(INCIDENT_QUEUE, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, ensure_ascii=False) + "\n")
    except Exception as exc:
        _log({"ts": round(time.time(), 3), "session": payload.get("session"), "incident_error": type(exc).__name__})


def maybe_report_incident(*, kind: str, session_id: str, platform: str, attempt: int, p_fuckup: float,
                          user_message: str, final_response: str, turn_tools, probs: dict | None = None,
                          stop: str = "stopped",
                          _post=_post_incident) -> bool:
    if platform in INCIDENT_SKIP_PLATFORMS or os.environ.get("HERMES_CRON_JOB_ID"):
        return False
    now = time.time()
    with _lock:
        if now - _incident_last.get(session_id, 0) < INCIDENT_SESSION_GAP_S:
            return False
        _incident_times[:] = [t for t in _incident_times if now - t < 3600]
        if len(_incident_times) >= INCIDENT_HOURLY_CAP:
            return False
        _incident_last[session_id] = now
        _incident_times.append(now)
    um, fr = user_message.strip(), final_response.strip()
    payload = {
        "id": hashlib.sha256(f"{session_id}:{now}".encode()).hexdigest()[:12], "ts": round(now, 3), "kind": kind, "stop": stop, "profile": _profile_name(), "platform": platform,
        "session": session_id, "attempt": attempt, "p_fuckup": round(p_fuckup, 3), "probs": probs or {},
        "user_request": um if len(um) <= 700 else um[:350] + "\n…\n" + um[-350:],
        "final_answer": fr if len(fr) <= 1500 else fr[:500] + "\n…\n" + fr[-1000:],
        "tools": ", ".join(list(turn_tools or [])[-25:]) or "(none)",
    }
    _post(_attributed(payload, platform))
    return True


def _native_kanban_run_id(platform: str) -> int | None:
    """Resolve attribution only while env identity matches the live read-only board claim."""
    if platform != "kanban":
        return None
    task_id = os.environ.get("HERMES_KANBAN_TASK", "").strip()
    raw_run = os.environ.get("HERMES_KANBAN_RUN_ID", "").strip()
    claim_lock = os.environ.get("HERMES_KANBAN_CLAIM_LOCK", "")
    db_path = os.environ.get("HERMES_KANBAN_DB", "").strip()
    if not task_id or not raw_run.isdecimal() or not claim_lock or not db_path:
        return None
    run_id = int(raw_run)
    try:
        import sqlite3
        from contextlib import closing
        uri = Path(db_path).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=1)) as conn:
            now = int(time.time())
            row = conn.execute(
                """SELECT r.id FROM tasks t JOIN task_runs r
                       ON r.id = t.current_run_id AND r.task_id = t.id
                   WHERE t.id = ? AND r.id = ? AND t.status = 'running'
                     AND r.status = 'running' AND r.ended_at IS NULL
                     AND t.claim_lock = ? AND r.claim_lock = t.claim_lock
                     AND t.claim_expires >= ? AND r.claim_expires >= ?""",
                (task_id, run_id, claim_lock, now, now),
            ).fetchone()
        if row:
            return run_id
    except Exception:
        return None
    return None


def _attributed(record: dict, platform: str) -> dict:
    run_id = _native_kanban_run_id(platform)
    if run_id is not None:
        record["run_id"] = run_id
    return record


def build_state(user_message: str, final_response: str, turn_tools: list[str], max_chars: int) -> str:
    half = max_chars // 2
    um = user_message.strip()
    fr = final_response.strip()
    if len(um) > half:
        um = um[: half // 2] + "\n…\n" + um[-half // 2:]
    if len(fr) > half:
        fr = fr[: half // 3] + "\n…\n" + fr[-(2 * half) // 3:]
    tools = ", ".join(turn_tools[-40:]) if turn_tools else "(none)"
    return f"USER REQUEST:\n{um}\n\nTOOLS CALLED THIS TURN: {tools}\n\nAGENT FINAL ANSWER:\n{fr}"


def call_decider(state: str, cfg: dict, key: str, questions: dict | None = None) -> dict:
    body = json.dumps({"model": cfg["model"], "state": state, "questions": questions or QUESTIONS}).encode()
    req = urllib.request.Request(
        "https://openrouter.ai/api/alpha/decisions", body,
        {"Authorization": f"Bearer {key}", "Content-Type": "application/json",
         "X-Title": "hermes-finish-judge"},
    )
    with urllib.request.urlopen(req, timeout=float(cfg["timeout_s"])) as resp:
        return json.load(resp)


# --- request logging, retry and circuit breaker (2026-12-16) -------------------------------------
# Every decider request is logged with HTTP status, provider error message, state size, retries and
# latency. Transient failures (429, 5xx, network/timeout) get one retry; account-level refusals
# (401/402/403) open a circuit for CIRCUIT_S so the judge stops hammering a dead account.
CIRCUIT_S = 600
TRANSIENT_STATUS = {408, 409, 425, 429, 500, 502, 503, 504}
ACCOUNT_STATUS = {401, 402, 403}
_circuit = {"until": 0.0, "status": None, "msg": ""}
_SECRET_RE = re.compile(r"(sk-[A-Za-z0-9_-]{6,}|Bearer\s+\S+)")


def _err_info(exc: BaseException) -> dict:
    info = {"error": type(exc).__name__}
    if isinstance(exc, urllib.error.HTTPError):
        info["http_status"] = exc.code
        try:
            raw = exc.read(2000).decode("utf-8", "replace")
            try:
                msg = (json.loads(raw).get("error") or {}).get("message") or raw
            except Exception:
                msg = raw
        except Exception:
            msg = ""
        info["err_msg"] = _SECRET_RE.sub("[REDACTED]", str(msg))[:240]
    else:
        info["err_msg"] = _SECRET_RE.sub("[REDACTED]", str(exc))[:240]
    return info


def _request(state: str, cfg: dict, key: str, questions, _call, allow_retry: bool = False) -> tuple:
    """Returns (response or None, meta for the log record)."""
    meta = {"model": cfg.get("model"), "state_chars": len(state), "retries": 0}
    now = time.time()
    if _circuit["until"] > now:
        meta.update({"error": "circuit_open", "http_status": _circuit["status"], "err_msg": _circuit["msg"],
                     "circuit_s_left": round(_circuit["until"] - now)})
        return None, meta
    for attempt in range(2):
        try:
            resp = _call(state, cfg, key, questions) if questions is not None else _call(state, cfg, key)
            meta["retries"] = attempt
            return resp, meta
        except Exception as exc:  # fail-open; classified below
            info = _err_info(exc)
            meta.update(info, retries=attempt)
            status = info.get("http_status")
            if status in ACCOUNT_STATUS:
                _circuit.update(until=time.time() + CIRCUIT_S, status=status, msg=info.get("err_msg", ""))
                return None, meta
            transient = status in TRANSIENT_STATUS or status is None
            if attempt == 0 and transient and allow_retry:
                time.sleep(1.5)
                continue
            return None, meta
    return None, meta


def audit_stop(*, cfg: dict, session_id: str, platform: str, attempt: int, final_response: str,
               user_message: str, turn_tools, _call=call_decider, _report=None,
               stop: str = "stopped") -> dict | None:
    """Second decision on an attempted stop (wanted_to_stop: the agent is being sent back; stopped: the
    turn really ends): is this stop a fuckup? Queues an incident
    for the operator cron when P(fuckup) >= incident_threshold. Runs off the turn's critical path."""
    key = _api_key()
    if not key:
        return None
    rec = _attributed({"ts": round(time.time(), 3), "session": session_id, "platform": platform, "attempt": attempt,
           "check": "stop_audit", "stop": stop}, platform)
    state = build_state(user_message, final_response, list(turn_tools or []), int(cfg["max_state_chars"]))
    outcome = ("the agent tried to end its turn here; a separate check is sending it back to keep working"
               if stop == "wanted_to_stop" else "the agent's turn ended with this answer")
    state = f"STOP: {outcome}. NUDGES BEFORE THIS ANSWER: {attempt}\n\n" + state
    t0 = time.time()
    resp, meta = _request(state, cfg, key, AUDIT_QUESTIONS, _call, allow_retry=True)
    if resp is None:
        _log({**rec, **meta, "verdict": "error", "latency_s": round(time.time() - t0, 3)})
        return None
    rec.update(meta)
    try:
        answers = resp.get("answers") or {}
        inc = answers.get("incident") or {}
        cat = answers.get("category") or {}
        probs = {k: round(float(v), 4) for k, v in (inc.get("probabilities") or {}).items()}
        cat_probs = {k: round(float(v), 4) for k, v in (cat.get("probabilities") or {}).items()}
    except Exception as exc:  # fail-open
        _log({**rec, "verdict": "error", "error": "bad_response", "err_msg": str(exc)[:200], "latency_s": round(time.time() - t0, 3)})
        return None
    p_f = probs.get("fuckup", 0.0)
    category = cat.get("choice") or "unknown"
    hit = inc.get("choice") == "fuckup" and p_f >= float(cfg["incident_threshold"])
    _log({**rec, "verdict": "fuckup" if hit else ("fuckup_below_threshold" if inc.get("choice") == "fuckup"
          else (inc.get("choice") or "unknown")), "probs": probs, "category": category, "category_probs": cat_probs,
          "latency_s": round(time.time() - t0, 3), "cost": (resp.get("usage") or {}).get("cost")})
    if hit:
        (_report or maybe_report_incident)(
            kind=category, stop=stop, session_id=session_id, platform=platform, attempt=attempt, p_fuckup=p_f,
            probs=probs,
            user_message=user_message, final_response=final_response, turn_tools=turn_tools)
    return {"hit": hit, "p_fuckup": p_f, "category": category}


def judge(*, session_id: str = "", platform: str = "", attempt: int = 0, final_response: str = "",
          user_message: str = "", turn_tools=None, trigger: str = "edit", _call=call_decider, _sync=False, **_):
    result = _judge_continue(session_id=session_id, platform=platform, attempt=attempt,
                             final_response=final_response, user_message=user_message, turn_tools=turn_tools,
                             trigger=trigger, _call=_call)
    # Second decision on every attempted stop — whether the agent only wanted to stop (and is being
    # sent back) or the turn really ends: was this stop a fuckup?
    cfg, limit = _cfg()
    if limit <= 0 or platform in INCIDENT_SKIP_PLATFORMS or os.environ.get("HERMES_CRON_JOB_ID"):
        return result
    fr = final_response if isinstance(final_response, str) else str(final_response or "")
    um = user_message if isinstance(user_message, str) else str(user_message or "")
    if fr.strip() and um.strip():
        kw = dict(cfg=cfg, session_id=session_id, platform=platform, attempt=attempt, final_response=fr,
                  user_message=um, turn_tools=list(turn_tools or []), _call=_call,
                  stop="wanted_to_stop" if result is not None else "stopped")
        if _sync:
            audit_stop(**kw)
        else:
            # copy_context: keep the per-profile HERMES_HOME contextvar in the worker thread (else logs/incidents land under default)
            threading.Thread(target=contextvars.copy_context().run, args=(audit_stop,), kwargs=kw, daemon=True,
                             name="finish-judge-audit").start()
    return result


def _judge_continue(*, session_id: str = "", platform: str = "", attempt: int = 0, final_response: str = "",
                    user_message: str = "", turn_tools=None, trigger: str = "edit", _call=call_decider):
    cfg, limit = _cfg()
    rec = _attributed({"ts": round(time.time(), 3), "session": session_id, "platform": platform,
           "trigger": trigger, "attempt": attempt}, platform)
    if limit <= 0 or attempt >= limit:
        return None
    if platform in SKIP_PLATFORMS or os.environ.get("HERMES_CRON_JOB_ID"):
        return None
    final_response = final_response if isinstance(final_response, str) else str(final_response or "")
    user_message = user_message if isinstance(user_message, str) else str(user_message or "")
    if not final_response.strip() or not user_message.strip():
        return None
    if STOP_RE.search(user_message[:400]):
        _log({**rec, "verdict": "skip_stop"})
        return None
    digest = hashlib.sha256(final_response.strip().encode()).hexdigest()[:16]
    with _lock:
        repeated = attempt > 0 and _last_candidate.get(session_id) == digest
        _last_candidate[session_id] = digest
    if repeated:
        _log({**rec, "verdict": "skip_repeat"})
        return None
    key = _api_key()
    if not key:
        _log({**rec, "verdict": "skip_no_key"})
        return None
    t0 = time.time()
    resp, meta = _request(build_state(user_message, final_response, list(turn_tools or []), int(cfg["max_state_chars"])),
                          {**cfg, "timeout_s": min(float(cfg["timeout_s"]), float(cfg.get("sync_timeout_s", 4.0)))},
                          key, None, _call)
    if resp is None:
        _log({**rec, **meta, "verdict": "error", "latency_s": round(time.time() - t0, 3)})
        return None
    rec.update(meta)
    try:
        ans = (resp.get("answers") or {}).get("verdict") or {}
        probs = {k: round(float(v), 4) for k, v in (ans.get("probabilities") or {}).items()}
        usage = resp.get("usage") or {}
    except Exception as exc:  # fail-open
        _log({**rec, "verdict": "error", "error": "bad_response", "err_msg": str(exc)[:200], "latency_s": round(time.time() - t0, 3)})
        return None
    p_cont = probs.get("continue", 0.0)
    go_on = ans.get("choice") == "continue" and p_cont >= float(cfg["threshold"])
    choice = ans.get("choice") or "unknown"
    verdict = "continue" if go_on else ("continue_below_threshold" if choice == "continue" else choice)
    _log({**rec, "verdict": verdict, "probs": probs,
          "latency_s": round(time.time() - t0, 3), "model": resp.get("model"),
          "input_tokens": usage.get("input_tokens"), "cost": usage.get("cost"), "answer_sha": digest})
    if not go_on:
        return None
    return {"action": "continue", "message": NUDGE.format(n=attempt + 1, limit=limit)}


def register(ctx):
    ctx.register_hook("pre_verify", judge)
