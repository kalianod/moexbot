"""fizikbot_watch.py — компактный статус бота в терминале. Запуск: venv/bin/python fizikbot_watch.py"""
import sqlite3
from datetime import datetime, timezone
import fizikbot_config as C, fizikbot_state as S, fizikbot_net as N

s = S.load(); br = N.breaker(); age = None
if s.get("heartbeat"):
    try: age = (datetime.now(timezone.utc) - datetime.fromisoformat(s["heartbeat"])).total_seconds()
    except Exception: pass
alive = age is not None and age < 180
print("режим %s | перекрытие %s | kill=%s | %s" %
      (s.get("mode"), s.get("overlap"), S.kill_active(),
       ("● ЖИВ, %d с назад" % age) if alive else "● НЕТ СИГНАЛА"))
print("бар %s | цена %s | сессия %s" % (s.get("last_bar"), s.get("last_price"), s.get("session")))
trades = net = 0; reasons = {}
if C.DB_FILE.exists():
    con = sqlite3.connect("file:%s?mode=ro" % C.DB_FILE, uri=True)
    trades, net = con.execute("SELECT COUNT(*),COALESCE(SUM(net),0) FROM trades").fetchone()
    reasons = dict(con.execute("SELECT reason,COUNT(*) FROM trades GROUP BY reason").fetchall())
    con.close()
pos = s.get("positions", [])
print("открыто позиций: %d" % len(pos))
for p in pos:
    px = s.get("last_price", p["entry"])
    t = (px - p["entry"]) / C.PRICE_STEP * (1 if p["dir"] == "long" else -1)
    print("   %s вход %.3f сейчас %.3f PnL %+.1f ₽ (%+.0f шагов) баров %d" %
          (p["dir"].upper(), p["entry"], px, t * C.TICK_VALUE_RUB - 4.58, t, p.get("bars_held", 0)))
print("закрыто сделок: %d | итог %+.1f ₽ | выходы %s" % (trades, net, reasons))
print("breaker: сбоев %d | %s" % (br.get("fails", 0), (br.get("last_error") or "ошибок нет")[:90]))
