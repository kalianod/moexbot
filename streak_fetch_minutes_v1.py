# -*- coding: utf-8 -*-
"""
streak_fetch_minutes_v1.py
Дозагружаемый загрузчик минутных свечей акций с MOEX ISS.

Пишет ТОЛЬКО в новую базу streak_minutes_v1.db.
futoi.db читается один раз - чтобы взять список реальных торговых дней.
Существующие файлы не изменяются.

Повторный запуск добирает только недостающее (по таблице fetch_log).
"""
import json, sqlite3, ssl, sys, time, urllib.request, urllib.error
from pathlib import Path
from datetime import datetime

# MOEX исключён: при позиции 50 тыс руб нужно 11.8% минутного оборота.
# GMKN и TATN оставлены: позиция урежется лимитом участия автоматически.
TICKERS = ["SBER","GAZP","LKOH","GMKN","NVTK","TATN","PLZL","ROSN","VTBR"]
# 24 месяца: мощности 42 сессий не хватает, чтобы отличить перевес от везения.
DATE_FROM, DATE_TO = "2024-12-01", "2026-11-27"
SESSION_FROM, SESSION_TO = "10:00:00", "18:50:00"   # основная сессия, без утра/вечера
SRC_DB = Path("futoi.db")
OUT_DB = Path("streak_minutes_v1.db")
LOG = Path("streak_minutes_log_v1.txt")
ALLOW_UNVERIFIED_SSL = True    # в этой среде встречается самоподписанный сертификат в цепочке
PAUSE, RETRIES = 0.15, 3

URL = ("https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/"
       "securities/{sec}/candles.json?iss.meta=off&interval=1&start={start}"
       "&from={frm}&till={till}")

def log(m):
    line = f"{datetime.now():%H:%M:%S} {m}"
    print(line, flush=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")

def ctx():
    c = ssl.create_default_context()
    if ALLOW_UNVERIFIED_SSL:
        c.check_hostname = False; c.verify_mode = ssl.CERT_NONE
    return c

def fetch(sec, day, context):
    """Все минутные свечи основной сессии за день, с пагинацией по 500."""
    frm = f"{day}T{SESSION_FROM}"; till = f"{day}T{SESSION_TO}"
    out, start = [], 0
    while True:
        u = URL.format(sec=sec, start=start, frm=frm, till=till)
        for attempt in range(RETRIES):
            try:
                with urllib.request.urlopen(u, timeout=60, context=context) as r:
                    p = json.loads(r.read().decode())
                break
            except Exception as e:
                if attempt == RETRIES - 1:
                    raise
                time.sleep(1.5 * (attempt + 1))
        d = p.get("candles", {}).get("data", [])
        if not d:
            break
        out += d
        if len(d) < 500:
            break
        start += 500
        time.sleep(PAUSE)
    return out

def main() -> int:
    LOG.write_text("", encoding="utf-8")
    if not SRC_DB.exists():
        log(f"ОШИБКА: нет {SRC_DB}"); return 1
    con = sqlite3.connect(SRC_DB)
    days = [r[0] for r in con.execute(
        "SELECT DISTINCT tradedate FROM volume_analyze_daily "
        "WHERE tradedate BETWEEN ? AND ? ORDER BY tradedate", (DATE_FROM, DATE_TO))]
    con.close()
    # Только будни: сессии выходного дня в пилот не берём.
    days = [d for d in days if datetime.strptime(d, "%Y-%m-%d").weekday() < 5]
    log(f"Тикеров: {len(TICKERS)} | торговых дней: {len(days)} | {days[0]}..{days[-1]}")

    db = sqlite3.connect(OUT_DB)
    db.execute("CREATE TABLE IF NOT EXISTS candles(symbol TEXT, begin TEXT, open REAL, "
               "high REAL, low REAL, close REAL, value REAL, volume INTEGER, "
               "PRIMARY KEY(symbol, begin))")
    db.execute("CREATE TABLE IF NOT EXISTS fetch_log(symbol TEXT, tradedate TEXT, "
               "n INTEGER, fetched_at TEXT, PRIMARY KEY(symbol, tradedate))")
    db.commit()
    done = {(r[0], r[1]) for r in db.execute("SELECT symbol, tradedate FROM fetch_log")}
    todo = [(s, d) for s in TICKERS for d in days if (s, d) not in done]
    log(f"Уже в кэше: {len(done)} | к загрузке: {len(todo)}")
    if not todo:
        log("Всё уже загружено. Ничего не делаю."); return 0

    context = ctx(); t0 = time.time(); rows = 0
    for i, (sec, day) in enumerate(todo, 1):
        try:
            data = fetch(sec, day, context)
        except Exception as e:
            log(f"СБОЙ {sec} {day}: {type(e).__name__}: {e}"); continue
        db.executemany("INSERT OR REPLACE INTO candles VALUES (?,?,?,?,?,?,?,?)",
                       [(sec, r[6], r[0], r[2], r[3], r[1], r[4], r[5]) for r in data])
        db.execute("INSERT OR REPLACE INTO fetch_log VALUES (?,?,?,?)",
                   (sec, day, len(data), datetime.now().isoformat(timespec="seconds")))
        db.commit(); rows += len(data)
        if i % 20 == 0 or i == len(todo):
            el = time.time() - t0
            log(f"{i}/{len(todo)} | свечей {rows:,} | {el/60:.1f} мин | "
                f"осталось ~{el/i*(len(todo)-i)/60:.1f} мин")
        time.sleep(PAUSE)
    n = db.execute("SELECT COUNT(*) FROM candles").fetchone()[0]
    log(f"Готово. В базе {n:,} свечей. Новый файл: {OUT_DB.resolve()}")
    db.close(); return 0

if __name__ == "__main__":
    sys.exit(main())
