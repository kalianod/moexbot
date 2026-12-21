"""fizikbot_state.py — состояние бота: позиции, бары, дневной убыток, kill-switch."""
import json, os
from datetime import datetime, timezone
import fizikbot_config as C

DEFAULT = {"open_positions": [], "pending_orders": {}, "entry_bars": [],
           "daily_loss_rub": 0.0, "daily_date": None, "stop_trading_today": False,
           "entry_history_ts": [], "trades": 0}

def load():
    if C.STATE_FILE.exists():
        try: return {**DEFAULT, **json.loads(C.STATE_FILE.read_text(encoding="utf-8"))}
        except Exception: pass
    return dict(DEFAULT)

def save(s):
    tmp = C.STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(s, ensure_ascii=False, default=str), encoding="utf-8")
    os.replace(tmp, C.STATE_FILE)          # атомарная запись

def rollover(s, now=None):
    now = now or datetime.now(timezone.utc)
    d = now.strftime("%Y-%m-%d")
    if s.get("daily_date") != d:
        s.update(daily_date=d, daily_loss_rub=0.0, stop_trading_today=False,
                 entry_bars=[], entry_history_ts=[])
    return s

def kill_active(): return C.KILL_FLAG.exists()
def set_kill(reason=""):
    C.KILL_FLAG.write_text(datetime.now(timezone.utc).isoformat() + " " + reason + "\n", encoding="utf-8")
def clear_kill():
    if C.KILL_FLAG.exists(): C.KILL_FLAG.unlink()

def bar_used(s, key): return key in s.get("entry_bars", [])
def mark_bar(s, key):
    if key not in s["entry_bars"]: s["entry_bars"].append(key)
    s["entry_bars"] = s["entry_bars"][-500:]

if __name__ == "__main__":
    import tempfile, pathlib
    d = pathlib.Path(tempfile.mkdtemp(prefix="fzb_"))
    C.STATE_FILE = d / "state.json"; C.KILL_FLAG = d / "kill.flag"
    s = load(); assert s["open_positions"] == []
    s = rollover(s); s["open_positions"].append({"id": "t1", "type": "LONG"})
    mark_bar(s, "2026-12-21T16:10:00+00:00"); save(s)
    r = load()
    ok1 = r["open_positions"] == [{"id": "t1", "type": "LONG"}]
    ok2 = bar_used(r, "2026-12-21T16:10:00+00:00") and not bar_used(r, "other")
    set_kill("test"); ok3 = kill_active(); clear_kill(); ok4 = not kill_active()
    r["daily_date"] = "2000-01-01"; r["daily_loss_rub"] = 999.0
    r = rollover(r); ok5 = r["daily_loss_rub"] == 0.0 and r["daily_date"] != "2000-01-01"
    print("persist", ok1, "| idempotent_bar", ok2, "| kill_on", ok3, "| kill_off", ok4, "| rollover", ok5)
    print("SELFTEST_OK" if all([ok1, ok2, ok3, ok4, ok5]) else "SELFTEST_FAIL")
    print("тест в песочнице:", d, "— реальные state/kill не тронуты")
