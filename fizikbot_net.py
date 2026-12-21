"""fizikbot_net.py — кэш токена на диск, backoff, circuit breaker. Сети не касается."""
import json, os, time
from datetime import datetime, timezone
import fizikbot_config as C

TOKEN_FILE = C.BASE / "fizikbot_token.json"
BREAKER_FILE = C.BASE / "fizikbot_breaker.json"
BACKOFF = (30, 120, 300, 900)
MAX_FAILS = 4

def _read(p, d):
    try: return json.loads(p.read_text(encoding="utf-8"))
    except Exception: return dict(d)

def _write(p, d, mode=None):
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(d), encoding="utf-8")
    os.replace(tmp, p)
    if mode: os.chmod(p, mode)

def token_load():
    d = _read(TOKEN_FILE, {})
    if d.get("access_token") and d.get("expires_at", 0) > time.time() + 60:
        return d["access_token"]
    return None

def token_save(tok, expires_in=86400):
    _write(TOKEN_FILE, {"access_token": tok, "expires_at": time.time() + max(expires_in - 3600, 60)}, 0o600)

def token_drop():
    if TOKEN_FILE.exists(): TOKEN_FILE.unlink()

def breaker(): return _read(BREAKER_FILE, {"fails": 0, "open_until": 0, "last_error": ""})
def breaker_ok(): return time.time() >= breaker().get("open_until", 0)

def note_fail(err):
    b = breaker(); b["fails"] = b.get("fails", 0) + 1
    b["open_until"] = time.time() + BACKOFF[min(b["fails"] - 1, len(BACKOFF) - 1)]
    b["last_error"] = str(err)[:200]
    b["updated"] = datetime.now(timezone.utc).isoformat()
    _write(BREAKER_FILE, b); return b

def note_success():
    _write(BREAKER_FILE, {"fails": 0, "open_until": 0, "last_error": "",
                          "updated": datetime.now(timezone.utc).isoformat()})

def trading_allowed():
    b = breaker()
    return b.get("fails", 0) < MAX_FAILS and breaker_ok()

if __name__ == "__main__":
    import tempfile, pathlib
    d = pathlib.Path(tempfile.mkdtemp(prefix="fzn_"))
    TOKEN_FILE = d / "t.json"; BREAKER_FILE = d / "b.json"
    ok1 = token_load() is None
    token_save("ABC", 86400); ok2 = token_load() == "ABC"
    ok3 = (TOKEN_FILE.stat().st_mode & 0o777) == 0o600
    token_save("OLD", 10); ok4 = token_load() is None      # истёк — не используем
    token_drop(); ok5 = token_load() is None
    seq = [round(note_fail("e%d" % i)["open_until"] - time.time()) for i in range(5)]
    ok6 = seq[:4] == [30, 120, 300, 900]
    ok7 = not trading_allowed()                            # 5 отказов >= MAX_FAILS
    note_success(); ok8 = trading_allowed() and breaker()["fails"] == 0
    print("no_token", ok1, "| cached", ok2, "| mode600", ok3, "| expired", ok4, "| dropped", ok5)
    print("backoff", seq, "| halted", ok7, "| recovered", ok8)
    print("SELFTEST_OK" if all([ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8]) else "SELFTEST_FAIL")
    print("песочница:", d, "— реальные token/breaker не созданы")
