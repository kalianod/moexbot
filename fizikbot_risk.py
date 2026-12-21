"""fizikbot_risk.py — допуск к заявке: kill, лимит/ГО, экспирация, частота, убыток."""
import time
from datetime import datetime, timezone
import fizikbot_config as C
import fizikbot_state as S

def free_limit(limits):
    fl = (limits or {}).get("futuresLimits", [])
    pos = [f for f in fl if (f.get("cbplPlanned") or 0) > 0]
    if pos:
        return max(f.get("cbpLimit", 0) for f in pos)
    pos = [f for f in fl if (f.get("cbpLimit") or 0) > 0]
    return max((f.get("cbpLimit", 0) for f in pos), default=0.0)

def go_for(side):
    return C.GO_LONG_RUB if str(side).upper() in ("LONG", "BUY") else C.GO_SHORT_RUB

def entries_last_hour(s, now_ts=None):
    now_ts = time.time() if now_ts is None else now_ts
    return sum(1 for t in s.get("entry_history_ts", []) if now_ts - t <= 3600)

def preflight(s, side, limits=None, bar=None, now=None, open_count=None, max_positions=None):
    now = now or datetime.now(timezone.utc)
    r = []
    if S.kill_active():
        r.append("KILL_SWITCH активен")
    if s.get("stop_trading_today"):
        r.append("торговля остановлена сегодня")
    oc = open_count if open_count is not None else len(s.get("open_positions", []))
    mp = max_positions if max_positions is not None else C.MAX_OPEN_POSITIONS
    if oc >= mp:
        r.append("уже открыто позиций: %d" % oc)
    days = (C.EXPIRY - now.date()).days
    if days <= C.EXPIRY_BLOCK_DAYS:
        r.append("экспирация через %d дн. — входы запрещены" % days)
    need = go_for(side) * C.LIMIT_SAFETY_MULT
    fl = free_limit(limits)
    if fl < need:
        r.append("лимит %.2f < порога %.2f (ГО %.2f x%.1f)" % (fl, need, go_for(side), C.LIMIT_SAFETY_MULT))
    if entries_last_hour(s, now.timestamp()) >= C.MAX_ENTRIES_PER_HOUR:
        r.append("лимит входов в час")
    lim = C.DAILY_LOSS_LIMIT_RUB
    if lim > 0 and s.get("daily_loss_rub", 0.0) >= lim:
        r.append("дневной убыток %.2f >= %.2f" % (s.get("daily_loss_rub", 0), lim))
    if bar is not None and (now - bar["begin_utc"]).total_seconds() < C.BAR_SECONDS:
        r.append("бар не завершён")
    return (len(r) == 0), r
