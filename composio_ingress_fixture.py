"""Exercise the actual patched live and backfill dispatch bodies without Discord I/O."""
import ast
import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace as Obj
from unittest.mock import AsyncMock, Mock
from typing import Any

class Thread: pass
class DM: pass
class HTTPException(Exception):
    status=403

discord=Obj(Thread=Thread, DMChannel=DM, MessageType=Obj(default=1,reply=2),HTTPException=HTTPException)
logger=Mock()

def load(path):
    src=ast.parse(Path(path).read_bytes())
    native=next(c for c in src.body if isinstance(c,ast.ClassDef) and c.name=='DiscordAdapter')
    names={'_dispatch_discord_message','_dispatch_recovered_message','_is_composio_thread_report','_receive_composio_thread_report'}
    methods=[m for m in native.body if getattr(m,'name',None) in names]
    assert len(methods)==4
    native.bases=[];native.keywords=[];native.decorator_list=[];native.body=methods
    exec(compile(ast.Module(body=[native],type_ignores=[]),path,'exec'),globals())
    return DiscordAdapter

async def check(path):
    a=load(path)(); a.name='discord'; a._client=Obj(user=Obj(id=991)); a._ready_event=asyncio.Event();a._ready_event.set()
    a._refresh_live_gates=Mock();a._get_allow_bots=Mock(return_value='mentions')
    a._get_parent_channel_id=lambda c:getattr(c,'parent_id',None)
    a._discord_channel_keys=lambda m,p:{str(m.channel.id),str(p)}
    a._get_allowed_channels=Mock(return_value={'100','200'})
    a._get_ignored_channels=Mock(return_value={'202'})
    a._discord_message_admission=Mock(return_value=(False,False));a._handle_message=AsyncMock(side_effect=AssertionError('report must never dispatch'))
    a._discord_free_response_channels=lambda:set();a._discord_require_mention=lambda:True
    a._in_bot_thread=lambda m:False;a._self_is_explicitly_mentioned=lambda m:False
    seen=set()
    def dup(key):
        already=key in seen;seen.add(key);return already
    a._dedup=Obj(is_duplicate=dup)
    def msg(mid, thread=101,parent=100,author=1501160137694642207,bot=True,cls=Thread,guild=1,webhook=None,content='/restart',kind=1):
        c=cls();c.id=thread;c.parent_id=parent
        return Obj(id=mid,channel=c,guild=None if guild is None else Obj(id=guild),author=Obj(id=author,bot=bot),webhook_id=webhook,type=kind,content=content,add_reaction=AsyncMock(),attachments=[],reactions=[])
    one,two=msg(1),msg(2,201,200,guild=2)
    assert await a._dispatch_discord_message(one)
    assert await a._dispatch_recovered_message(two)
    for m in (one,two): m.add_reaction.assert_awaited_once_with('👀')
    assert not await a._dispatch_recovered_message(one)
    replay=msg(3);replay.reactions=[Obj(me=True,emoji='👀')]
    assert await a._dispatch_discord_message(replay);replay.add_reaction.assert_not_awaited()
    for m in (msg(4,123,999), msg(5,202,200), msg(6,cls=DM,guild=None), msg(7,author=42),msg(8,bot=False),msg(9,webhook=888),msg(10,kind=9),msg(11,content=''),msg(12,parent=None),msg(13,cls=Obj)):
        assert not await a._dispatch_discord_message(m),m.id
        m.add_reaction.assert_not_awaited()
    # Non-Composio events still reach the ordinary policy; the special path does not widen it.
    assert {call.args[0].id for call in a._discord_message_admission.call_args_list}=={6,7,8,9,13}
    failed=msg(14);failed.add_reaction.side_effect=HTTPException()
    assert not await a._dispatch_discord_message(failed)
    a._get_allow_bots.return_value='none'; off=msg(15)
    assert not await a._dispatch_discord_message(off);off.add_reaction.assert_not_awaited()
    a._handle_message.assert_not_awaited()
    print('COMPOSIO_NATIVE_REPORT_PASS two threads/guilds, provider replay, dedup, existing gates, exact bot, no turn')

if __name__=='__main__': asyncio.run(check(sys.argv[1]))
