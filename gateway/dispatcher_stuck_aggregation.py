"""Bounded in-memory incident episodes derived from DispatchResult APIs."""
from collections import Counter

MAX_ACTIVE_KEYS = 4096

def _reasons(result):
    if result is None: return {"unknown":1}
    counts=Counter()
    for _task_id,reason in getattr(result,"respawn_guarded",()) or (): counts[str(reason)]+=1
    for name in ("rate_limited","skipped_locked","skipped_unassigned"):
        value=getattr(result,name,None)
        if value: counts[name]+=len(value) if not isinstance(value,bool) else int(value)
    pressure=getattr(result,"memory_pressure",None)
    if pressure: counts["memory_pressure:"+str(pressure)]+=1
    return dict(sorted(counts.items())) if counts else {"unknown":1}

class IncidentEpisodes:
    """Track board/profile/reason episodes; pause edges never resolve incidents."""
    def __init__(self):
        self.active=set()
        self.paused=False
        self.overflow_reported=False
    def transition(self,profile,result_rows,*,condition):
        rows=list(result_rows or [])
        if condition=="paused":
            if self.paused: return []
            self.paused=True
            return [{"event":"pause","profile":profile}]
        if condition not in {"stuck","recovered","healthy"}: raise ValueError("condition must be stuck, recovered, healthy, or paused")
        self.paused=False
        if condition=="healthy": return []
        emitted=[]
        if condition=="recovered":
            # A board closes only on its own result's successful spawn evidence.
            recovered={str(board) for board,result in rows if result is not None and bool(getattr(result,"spawned",()) or ())}
            closed=sorted(k for k in self.active if k[0] in recovered and k[1]==profile)
            self.active.difference_update(closed)
            return [{"event":"recovered","board":b,"profile":p,"reason":r} for b,p,r in closed]
        if not rows: rows=[("unknown",None)]
        for board,result in rows:
            for reason,count in _reasons(result).items():
                key=(str(board),profile,reason)
                if key in self.active: continue
                if len(self.active)>=MAX_ACTIVE_KEYS:
                    if not self.overflow_reported:
                        emitted.append({"event":"capacity","limit":MAX_ACTIVE_KEYS,"profile":profile})
                        self.overflow_reported=True
                    continue
                self.active.add(key)
                emitted.append({"event":"opened","board":str(board),"profile":profile,"reason":reason,"count":count})
        return emitted
