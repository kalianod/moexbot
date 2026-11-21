#!/usr/bin/env python3
"""
VolumeAnalyzeOtcBackfill.py - разовая дозагрузка 5-мин данных по фьючерсам
на акции для последующего расчёта OTC-подозрения.
Создан 2026-11-21. НЕ изменяет существующие скрипты:
  compute_otc_suspect.py, backfill_futoi.py, backfill_bar_stats.py,
  moex_futoi_alert_multi.py, manage_symbols.py - не трогаются.
FUTOI -> futoi_data (своя вставка по образцу backfill_futoi.py)
бары  -> bar_stats  (вызов backfill_bar_stats.backfill_range)
Использование: python3 VolumeAnalyzeOtcBackfill.py MTZ6 2026-11-20 2026-11-20
"""
import os, sys, ssl
from datetime import datetime, timedelta
import time
import pandas as pd
from dotenv import load_dotenv

_dc = ssl.create_default_context
def _nv(*a, **k):
    c = _dc(*a, **k); c.check_hostname = False; c.verify_mode = ssl.CERT_NONE; return c
ssl.create_default_context = _nv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE_DIR, 'futoi.db')
load_dotenv(os.path.join(BASE_DIR, '.env'))

import backfill_bar_stats as bbs
from moexalgo import Ticker, session
session.TOKEN = os.getenv('MOEXALGOPACK_TOKEN')

import sqlite3


def _norm(col, v):
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except Exception:
        pass
    if col == 'tradedate':
        return v.strftime('%Y-%m-%d') if hasattr(v, 'strftime') else str(v)[:10]
    if col == 'tradetime':
        return v.strftime('%H:%M:%S') if hasattr(v, 'strftime') else str(v)[-8:]
    return v


def backfill_futoi(sym, d1, d2):
    """Пишет FUTOI (FIZ+YUR) в futoi_data. Дедуп по (tradedate,tradetime,clgroup)."""
    try:
        df = Ticker(sym).futoi(start=d1, end=d2)
    except Exception as e:
        print(f"  FUTOI ошибка: {e}")
        return 0
    if df is None or df.empty:
        print("  FUTOI: пусто")
        return 0
    df = df.copy()
    df['symbol'] = sym
    con = sqlite3.connect(DB)
    cols = [r[1] for r in con.execute("PRAGMA table_info(futoi_data)") if r[1] != 'id']
    seen = set(con.execute(
        "SELECT tradedate, tradetime, clgroup FROM futoi_data WHERE symbol=?", (sym,)).fetchall())
    rows = []
    for _, r in df.iterrows():
        key = (_norm('tradedate', r.get('tradedate')),
               _norm('tradetime', r.get('tradetime')),
               r.get('clgroup'))
        if key in seen:
            continue
        seen.add(key)
        rows.append(tuple(_norm(c, r[c]) if c in df.columns else None for c in cols))
    if rows:
        ph = ','.join(['?'] * len(cols))
        con.executemany(f"INSERT INTO futoi_data ({','.join(cols)}) VALUES ({ph})", rows)
        con.commit()
    con.close()
    return len(rows)


def main():
    if len(sys.argv) < 4:
        print("Использование: python3 VolumeAnalyzeOtcBackfill.py SYMBOL YYYY-MM-DD YYYY-MM-DD")
        sys.exit(1)
    sym = sys.argv[1]
    d1 = datetime.strptime(sys.argv[2], '%Y-%m-%d').date()
    d2 = datetime.strptime(sys.argv[3], '%Y-%m-%d').date()
    print(f"[{sym}] {d1} -> {d2}")
    # [FIX v5] по-дневно: лимит ISS ~1000 строк на запрос
    n_f = n_b = 0
    d = d1
    while d <= d2:
        a = backfill_futoi(sym, d, d)
        b = bbs.backfill_range(sym, d, d)
        n_f += a; n_b += b
        print(f"  {d}: futoi +{a}, bars +{b}")
        time.sleep(0.2)
        d += timedelta(days=1)
    print(f"  ИТОГО futoi_data: +{n_f}, bar_stats: +{n_b}")
    con = sqlite3.connect(DB)
    print("\n--- ПРОВЕРКА ---")
    for q, label in [
        ("SELECT clgroup, COUNT(*) FROM futoi_data WHERE symbol=? AND tradedate BETWEEN ? AND ? GROUP BY clgroup", "FUTOI по группам"),
        ("SELECT COUNT(*), MIN(tradetime), MAX(tradetime) FROM bar_stats WHERE symbol=? AND tradedate BETWEEN ? AND ?", "бары: n, first, last"),
    ]:
        print(label, con.execute(q, (sym, str(d1), str(d2))).fetchall())
    v = pd.read_sql_query(
        "SELECT vol FROM bar_stats WHERE symbol=? AND tradedate BETWEEN ? AND ?",
        con, params=[sym, str(d1), str(d2)])
    if not v.empty:
        print(f"vol: min={v['vol'].min():.0f} median={v['vol'].median():.0f} "
              f"max={v['vol'].max():.0f} | баров с vol>=50: {(v['vol']>=50).sum()} из {len(v)}")
    else:
        print("vol: НЕТ ДАННЫХ")
    con.close()


if __name__ == '__main__':
    main()
