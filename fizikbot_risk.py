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


if __name__ == "__main__":
    # ДОПОЛНЕНО: самопроверка в песочнице. При import не выполняется.
    # C.KILL_FLAG и C.STATE_FILE подменяются на временные — реальные файлы не трогаются.
    import tempfile, pathlib
    from datetime import timedelta
    d = pathlib.Path(tempfile.mkdtemp(prefix="fzr_"))
    _kf, _sf = C.KILL_FLAG, C.STATE_FILE
    C.KILL_FLAG = d / "kill.flag"; C.STATE_FILE = d / "state.json"
    now = datetime.now(timezone.utc)
    LIM = {"futuresLimits": [{"cbpLimit": -100.0, "cbplPlanned": 0},
                             {"cbpLimit": 4885.03, "cbplPlanned": 4885.03}]}
    LOW = {"futuresLimits": [{"cbpLimit": 100.0, "cbplPlanned": 100.0}]}
    base = {"positions": [], "entry_history_ts": [], "daily_loss_rub": 0.0}
    done_bar = {"begin_utc": now - timedelta(seconds=400)}
    fresh_bar = {"begin_utc": now}
    def P(s, lim, bar, oc=0):
        return preflight(s, "LONG", lim, bar, now, open_count=oc, max_positions=60)[0]
    ok_fl = free_limit(None) == 0.0 and abs(free_limit(LIM) - 4885.03) < 1e-9
    ok_go = go_for("LONG") == C.GO_LONG_RUB and go_for("SHORT") == C.GO_SHORT_RUB
    ok_allow = P(dict(base), LIM, done_bar)
    S.set_kill("selftest")
    ok_kill = not P(dict(base), LIM, done_bar)
    S.clear_kill()
    ok_low = not P(dict(base), LOW, done_bar)
    ok_pos = not P(dict(base), LIM, done_bar, oc=60)
    ok_bar = not P(dict(base), LIM, fresh_bar)
    ok_hour = not P({**base, "entry_history_ts": [now.timestamp()] * C.MAX_ENTRIES_PER_HOUR}, LIM, done_bar)
    _dl = C.DAILY_LOSS_LIMIT_RUB; C.DAILY_LOSS_LIMIT_RUB = 10.0
    ok_loss = not P({**base, "daily_loss_rub": 20.0}, LIM, done_bar)
    C.DAILY_LOSS_LIMIT_RUB = _dl
    _ex = C.EXPIRY; C.EXPIRY = now.date()
    ok_exp = not P(dict(base), LIM, done_bar)
    C.EXPIRY = _ex
    ok_cnt = entries_last_hour({"entry_history_ts": [now.timestamp() - 100,
                                                     now.timestamp() - 7200]}, now.timestamp()) == 1
    C.KILL_FLAG, C.STATE_FILE = _kf, _sf
    print("free_limit", ok_fl, "| go", ok_go, "| allow", ok_allow, "| kill", ok_kill, "| low", ok_low)
    print("pos", ok_pos, "| bar", ok_bar, "| hour", ok_hour, "| loss", ok_loss,
          "| expiry", ok_exp, "| count", ok_cnt)
    print("SELFTEST_OK" if all([ok_fl, ok_go, ok_allow, ok_kill, ok_low, ok_pos, ok_bar,
                                ok_hour, ok_loss, ok_exp, ok_cnt]) else "SELFTEST_FAIL")
    print("песочница:", d, "— реальные state/kill не тронуты")
