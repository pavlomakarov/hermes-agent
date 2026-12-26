"""Pressure fallback when the only cached agent is mid-turn."""
import threading

from gateway import agent_cache_pressure, run_agent_cache
from hermes_cli import mem_trim


def test_pressure_reclaims_allocator_pages_without_evicting_mid_turn(monkeypatch):
    class Runner(run_agent_cache.GatewayAgentCacheMixin):
        def __init__(self):
            self.running = object()
            self._agent_cache = {'mid-turn': (self.running, None)}
            self._agent_cache_lock = threading.Lock()

        def _agent_cache_bounds(self):
            return agent_cache_pressure.AgentCacheBounds(memory_high_mb=100)

        def _running_agent_ids(self):
            return {id(self.running)}

    r = Runner()
    started, finish = threading.Event(), threading.Event()
    calls = []
    rss = 99

    def trim(**kw):
        calls.append((threading.current_thread(), kw))
        started.set()
        finish.wait(3)

    monkeypatch.setattr(agent_cache_pressure, 'read_anon_rss_mb', lambda: rss)
    monkeypatch.setattr(mem_trim, 'trim_memory', trim)
    try:
        assert r._sweep_agent_cache_under_pressure() == 0
        assert not started.is_set()
        rss = 101
        assert r._sweep_agent_cache_under_pressure() == 0
        assert started.wait(1), 'no allocator-only reclaim while a turn is active'
        for _ in range(3):
            assert r._sweep_agent_cache_under_pressure() == 0
        assert len(calls) == 1
        assert calls[0][0] is not threading.current_thread()
        assert calls[0][1]['collect'] is False
        assert r._agent_cache['mid-turn'][0] is r.running
    finally:
        finish.set()
        for thread, _ in calls:
            thread.join(2)
