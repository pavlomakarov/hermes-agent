"""Single owner reconciliation tick. No CLI or implicit dispatch registration."""
import asyncio
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from pathlib import Path
import re

from agent.delegation_context import is_dispatcher_owned_worker_context
from hermes_cli import kanban_db_connect as kbc
from hermes_cli.profiles import current_profile_name
from hermes_cli.kanban_pool_worker import pool_transport, pool_transport_digest
from hermes_cli.kanban_managed_pool import PoolRejected
from hermes_cli.kanban_pool_continuation import _binding, StaleWait, resume_for_review


@dataclass(frozen=True)
class Enrollment:
    # Created by trusted owner scheduler configuration, never from tool/board prose.
    board: Path
    task: str
    run: int
    actor: str
    tenant: str | None
    creator: str
    transport_sha256: str


@asynccontextmanager
async def open_pool(command, args):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
    async with stdio_client(StdioServerParameters(command=command,args=args)) as (reader,writer):
        async with ClientSession(reader,writer) as session:
            await asyncio.wait_for(session.initialize(), timeout=8)
            yield session


async def reconcile_tick(enrollment, profile_config, *, session_factory=open_pool):
    """Run under the enrolled owner's bound profile; never claim or submit work."""
    import os
    g=enrollment
    if (not is_dispatcher_owned_worker_context() or os.environ.get('HERMES_KANBAN_TASK')
            or current_profile_name('') != g.actor or not g.actor or not g.creator
            or not re.fullmatch(r't_[a-f0-9]{8}',g.task) or type(g.run) is not int or g.run<1
            or not g.board.is_absolute() or g.board != g.board.resolve() or not g.board.is_file()):
        return 'denied'
    try:
        if pool_transport_digest(profile_config)!=g.transport_sha256:
            return 'denied'
        command,args=pool_transport(profile_config)
        def authorize(c,tid):
            if tid!=g.task or current_profile_name('')!=g.actor:
                return None
            p=c.execute('PRAGMA database_list').fetchone()[2]
            if Path(p).resolve()!=g.board:
                return None
            row=c.execute('''SELECT t.tenant,t.created_by,t.assignee,r.profile
                           FROM tasks t JOIN task_runs r ON r.task_id=t.id AND r.id=? WHERE t.id=?''',(g.run,g.task)).fetchone()
            return g.actor if row and tuple(row)==(g.tenant,g.creator,'coding','coding') else None
        with closing(kbc.connect(db_path=g.board)) as conn:
            if not authorize(conn,g.task):
                return 'denied'
            _binding(conn,g.task,g.run)  # Missing/stale job does not open MCP.
            async with asyncio.timeout(35):
                async with session_factory(command,args) as session:
                    resumed=await resume_for_review(conn,g.task,g.run,session=session,authorize=authorize)
            return 'review' if resumed else 'unchanged'
    except (PoolRejected,StaleWait,TimeoutError,OSError,ValueError):
        return 'unchanged'
