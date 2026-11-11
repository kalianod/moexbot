#!/usr/bin/env python3
"""
download_indices.py — догрузка только индексов IMOEX2, MCFTR, IMOEX.
Инкрементально: пишет только недостающие. Существующие акции не трогает.
"""
import ssl, os, sqlite3, time, sys
from datetime import datetime
from pathlib import Path

_dc = ssl.create_default_context
def _no_verify(*a, **k):
    ctx = _dc(*a, **k); ctx.check_hostname=False; ctx.verify_mode=ssl.CERT_NONE; return ctx
ssl.create_default_context = _no_verify

from dotenv import load_dotenv
from moexalgo import Ticker, session

BASE_DIR = Path(__file__).resolve().parent
DB_FILE  = BASE_DIR / 'backtest_2026.db'
START_DATE = '2024-12-01'
END_DATE   = '2026-11-05'
INDICES    = ['IMOEX2', 'MCFTR', 'IMOEX']

def log(msg):
    print(f"{datetime.now():%H:%M:%S} {msg}", flush=True)

def main():
    log("=== download_indices.py ===")
    load_dotenv(BASE_DIR / '.env')
    session.TOKEN = os.getenv('MOEXALGOPACK_TOKEN')
    if not session.TOKEN:
        log("❌ нет MOEXALGOPACK_TOKEN"); sys.exit(1)

    conn = sqlite3.connect(DB_FILE)

    # Проверяем, чего нет в БД (по п.20 — минимальная операция)
    existing = {r[0] for r in conn.execute(
        "SELECT DISTINCT symbol FROM daily_candles WHERE symbol IN (?,?,?)", INDICES
    ).fetchall()}
    missing = [s for s in INDICES if s not in existing]
    log(f"Уже есть: {sorted(existing) or 'нет'}")
    log(f"Догрузить: {missing or 'нечего'}")

    if not missing:
        log("✅ Все индексы уже в БД. Ничего не делаю.")
        conn.close(); return

    for sym in missing:
        try:
            t = Ticker(sym)
            df = t.candles(start=START_DATE, end=END_DATE, period='1d')
        except Exception as e:
            log(f"   [ERR] {sym}: {e}"); continue
        if df is None or len(df) == 0:
            log(f"   [EMPTY] {sym}"); continue
        rows = []
        for _, r in df.iterrows():
            try:
                rows.append((sym, str(r['begin'])[:10],
                             float(r['open']), float(r['high']),
                             float(r['low']),  float(r['close']),
                             float(r['volume'])))
            except (TypeError, ValueError):
                continue
        conn.executemany(
            "INSERT OR REPLACE INTO daily_candles"
            "(symbol,date,open,high,low,close,volume) VALUES (?,?,?,?,?,?,?)",
            rows)
        # индексы не имеют listlevel — пишем NULL
        conn.execute("INSERT OR REPLACE INTO ticker_meta(symbol,listlevel) VALUES (?,NULL)", (sym,))
        conn.commit()
        log(f"   {sym:<8} OK ({len(rows)} rows)")
        time.sleep(0.3)

    # Сводка
    cur = conn.execute(
        "SELECT symbol, COUNT(*), MIN(date), MAX(date) FROM daily_candles "
        "WHERE symbol IN (?,?,?) GROUP BY symbol", INDICES)
    for sym, n, dmin, dmax in cur.fetchall():
        log(f"В БД: {sym:<8} строк={n} период {dmin} … {dmax}")
    conn.close()
    log("=== Готово ===")

if __name__ == '__main__':
    main()
