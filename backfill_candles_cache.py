#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backfill_candles_cache.py — докачка 5-минутных свечей в candles_cache.

Образцы взяты из работающего кода:
  запрос  — moex_futoi_alert_multi.py:499  Ticker(sym).candles(start, end, period='5min')
  запись  — app.py:226  INSERT INTO candles_cache
            (symbol, begin, period, open, high, low, close, volume)
INSERT OR IGNORE: существующие строки коллектора не перезаписываются.
"""
from __future__ import annotations
import argparse, os, sqlite3, ssl, time
from datetime import date, timedelta
from pathlib import Path

from dotenv import load_dotenv

# SSL-патч один в один как в коллекторе: MOEX сменил сертификат.
try:
    _ctx = ssl.create_default_context
    def _no_verify(*a, **k):
        c = _ctx(*a, **k); c.check_hostname = False; c.verify_mode = ssl.CERT_NONE
        return c
    ssl.create_default_context = _no_verify
except Exception as e:
    print(f'[WARN] SSL patch: {e}')

import pandas as pd
from moexalgo import session, Ticker

BASE = Path(__file__).resolve().parent
DB = BASE / 'futoi.db'
load_dotenv(BASE / '.env')
session.TOKEN = os.getenv('MOEXALGOPACK_TOKEN')

NEED = {'open', 'high', 'low', 'close', 'volume', 'begin'}


def coverage(con, sym):
    f = {r[0] for r in con.execute(
        "SELECT DISTINCT tradedate FROM futoi_data WHERE symbol=?", (sym,))}
    k = {r[0] for r in con.execute(
        "SELECT DISTINCT substr(begin,1,10) FROM candles_cache "
        "WHERE symbol=? AND period='5min'", (sym,))}
    return len(f), len(k), sorted(f - k)


def fetch(sym, s, e, period):
    df = Ticker(sym).candles(start=s, end=e, period=period)
    df = pd.DataFrame(df)
    if df.empty:
        return df
    miss = NEED - set(df.columns)
    if miss:
        raise RuntimeError(f'{sym}: нет колонок {sorted(miss)}; есть {list(df.columns)}')
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbols', default='SiZ6,CRZ6,MXZ6')
    ap.add_argument('--start', required=True)
    ap.add_argument('--end', required=True)
    ap.add_argument('--period', default='5min')
    ap.add_argument('--chunk-days', type=int, default=7)
    ap.add_argument('--dry-run', action='store_true')
    a = ap.parse_args()

    con = sqlite3.connect(str(DB))
    syms = [x.strip() for x in a.symbols.split(',') if x.strip()]
    s0 = date.fromisoformat(a.start); e0 = date.fromisoformat(a.end)

    print('покрытие ДО (дней позиций / дней свечей / не хватает):')
    for sym in syms:
        nf, nk, miss = coverage(con, sym)
        print(f'  {sym:6s} {nf:4d} / {nk:4d} / {len(miss):4d}')

    total = 0
    for sym in syms:
        cur = s0
        while cur <= e0:
            stop = min(cur + timedelta(days=a.chunk_days - 1), e0)
            try:
                df = fetch(sym, cur.isoformat(), stop.isoformat(), a.period)
            except Exception as ex:
                print(f'{sym} {cur}..{stop}: ОШИБКА {type(ex).__name__}: {str(ex)[:160]}')
                cur = stop + timedelta(days=1); time.sleep(0.5); continue
            if df.empty:
                print(f'{sym} {cur}..{stop}: пусто')
                cur = stop + timedelta(days=1); time.sleep(0.4); continue
            if a.dry_run:
                print(f'{sym} {cur}..{stop}: {len(df)} строк, колонки {list(df.columns)}')
                print(df.head(2).to_string(index=False))
                a.dry_run = False if False else a.dry_run
                cur = stop + timedelta(days=1); time.sleep(0.4); continue
            b = pd.to_datetime(df['begin']).dt.strftime('%Y-%m-%d %H:%M:%S')
            rows = [(sym, str(bg), a.period,
                     float(o), float(h), float(l), float(c), float(v))
                    for bg, o, h, l, c, v in zip(b, df['open'], df['high'],
                                                df['low'], df['close'], df['volume'])]
            before = con.total_changes
            con.executemany(
                "INSERT OR IGNORE INTO candles_cache "
                "(symbol, begin, period, open, high, low, close, volume) "
                "VALUES (?,?,?,?,?,?,?,?)", rows)
            con.commit()
            added = con.total_changes - before
            total += added
            print(f'{sym} {cur}..{stop}: получено {len(rows)}, добавлено {added}')
            cur = stop + timedelta(days=1); time.sleep(0.5)

    print(f'\nвсего добавлено строк: {total}')
    print('покрытие ПОСЛЕ:')
    for sym in syms:
        nf, nk, miss = coverage(con, sym)
        print(f'  {sym:6s} {nf:4d} / {nk:4d} / {len(miss):4d}'
              + (f'  осталось: {miss[0]}..{miss[-1]}' if miss else '  полно'))
    con.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
