"""Dispatcher-side delivery, independent of ingress imports and admission."""


def consume_wakes(conn, *, kb):
    """Deliver committed wakes once to the normal ready scanner.

    The caller supplies its board collaborator to avoid a dispatcher/store import
    cycle. A crash after ack leaves the ready card in the next ordinary scan.
    """
    if not conn.execute("SELECT 1 FROM sqlite_schema WHERE name='kanban_recovery_requests'").fetchone():
        return
    with kb.write_txn(conn):
        for row in conn.execute("SELECT request_id,task_id FROM kanban_recovery_requests WHERE wake_consumed=0"):
            kb._append_event(conn, row["task_id"], "recovery_wake", {"request_id": row["request_id"]})
            conn.execute("UPDATE kanban_recovery_requests SET wake_consumed=1 WHERE request_id=?", (row["request_id"],))
