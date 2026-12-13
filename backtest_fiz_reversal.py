#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_reversal.py

Гипотеза: после дня, когда физлица открыли АНОМАЛЬНО МНОГО счетов
(прирост сильно выше среднего), цена в течение следующих 3 сессий
пробивает зону набора в противоположную сторону.

Отбор сигнальных дней: прирост счетов >= mean + z * std (z задаётся).
Зона набора: минимум-максимум цены внутри сигнальной сессии.
Контроль: все остальные сессии.
"""
from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

DB = Path(__file__).resolve().parent / 'futoi.db'


def load(symbol):
    c = sqlite3.connect(str(DB))
    try:
        fcols = {r[1] for r in c.execute("PRAGMA table_info(futoi_data)")}
        extra = [x for x in ('trade_session_date',) if x in fcols]
        sel = ', '.join(['tradedate', 'tradetime', 'pos_long_num', 'pos_short_num'] + extra)
        fiz = pd.read_sql_query(
            f"SELECT {sel} FROM futoi_data WHERE symbol=? AND clgroup='FIZ' "
            f"ORDER BY tradedate, tradetime", c, params=[symbol])
        cand = pd.read_sql_query(
            "SELECT begin, high, low FROM candles_cache "
            "WHERE symbol=? AND period='5min' ORDER BY begin", c, params=[symbol])
    finally:
        c.close()

    fiz['dt'] = pd.to_datetime(fiz['tradedate'].astype(str) + ' ' +
                               fiz['tradetime'].astype(str), errors='coerce')
    fiz = fiz.dropna(subset=['dt']).drop_duplicates('dt', keep='last').sort_values('dt')
    if 'trade_session_date' in fiz.columns:
        s = fiz['trade_session_date'].astype(str).str.slice(0, 10)
        bad = s.isin(['None', 'nan', 'NaT', ''])
        fiz['sess'] = s.where(~bad, fiz['tradedate'].astype(str))
    else:
        fiz['sess'] = fiz['tradedate'].astype(str)

    cand['begin'] = pd.to_datetime(cand['begin'], errors='coerce')
    cand = cand.dropna(subset=['begin']).sort_values('begin')
    for k in ('high', 'low'):
        cand[k] = pd.to_numeric(cand[k], errors='coerce')

    fiz['target'] = fiz['dt'] - pd.Timedelta(minutes=5)
    m = pd.merge_asof(fiz.sort_values('target'), cand, left_on='target',
                      right_on='begin', tolerance=pd.Timedelta(minutes=2),
                      direction='nearest')
    m = m.dropna(subset=['high', 'low']).sort_values('dt')
    return m.reset_index(drop=True)


def sessions(m):
    rows = []
    for sess, g in m.groupby('sess', sort=True):
        g = g.sort_values('dt')
        if len(g) < 5:
            continue
        ln = pd.to_numeric(g['pos_long_num'], errors='coerce')
        sn = pd.to_numeric(g['pos_short_num'], errors='coerce').abs()
        rows.append({
            'sess': sess, 'bars': len(g),
            'net_la': float(ln.iloc[-1] - ln.iloc[0]),
            'net_sa': float(sn.iloc[-1] - sn.iloc[0]),
            'high': float(g['high'].max()), 'low': float(g['low'].min()),
        })
    return pd.DataFrame(rows).sort_values('sess').reset_index(drop=True)


def breaches(s, i, fwd, side, zl, zh):
    """Возвращает (день пробоя против, день пробоя по) или (0,0)."""
    c_day = t_day = 0
    for k in range(1, fwd + 1):
        if i + k >= len(s):
            break
        r = s.iloc[i + k]
        if side == 'long':
            if not c_day and r['low'] < zl:
                c_day = k
            if not t_day and r['high'] > zh:
                t_day = k
        else:
            if not c_day and r['high'] > zh:
                c_day = k
            if not t_day and r['low'] < zl:
                t_day = k
    return c_day, t_day


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--z', type=float, default=2.0,
                    help='порог: прирост >= mean + z*std')
    ap.add_argument('--forward', type=int, default=3)
    a = ap.parse_args()

    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    s = sessions(m)
    print(f'{a.symbol}: сессий {len(s)}')

    stats = {}
    for side, col in (('long', 'net_la'), ('short', 'net_sa')):
        v = s[col]
        stats[side] = (float(v.mean()), float(v.std()))
        print(f'  {side}: mean {v.mean():.0f}, std {v.std():.0f}, '
              f'max {v.max():.0f}')

    thr = {side: mu + a.z * sd for side, (mu, sd) in stats.items()}
    print(f'порог z={a.z:g}: лонги >= {thr["long"]:.0f}, шорты >= {thr["short"]:.0f}')

    allrows = []
    for i in range(len(s)):
        row = s.iloc[i]
        is_sig = {'long': row['net_la'] >= thr['long'],
                  'short': row['net_sa'] >= thr['short']}
        for side in ('long', 'short'):
            c_day, t_day = breaches(s, i, a.forward, side, row['low'], row['high'])
            allrows.append({'i': i, 'sess': row['sess'], 'side': side,
                            'signal': bool(is_sig[side]),
                            'growth': row['net_la'] if side == 'long' else row['net_sa'],
                            'zone_lo': row['low'], 'zone_hi': row['high'],
                            'c_day': c_day, 't_day': t_day})
    d = pd.DataFrame(allrows)

    print('\n' + '=' * 78)
    print(f'РЕЗУЛЬТАТЫ (окно {a.forward} сессии, порог z={a.z:g})')
    print('=' * 78)
    for side in ('long', 'short'):
        sub = d[d['side'] == side]
        for flag, lab in ((True, 'СИГНАЛ'), (False, 'контроль')):
            g = sub[sub['signal'] == flag]
            if g.empty:
                print(f'{side:5s} {lab:8s} n=0')
                continue
            n = len(g)
            c = int((g['c_day'] > 0).sum())
            t = int((g['t_day'] > 0).sum())
            both = int(((g['c_day'] > 0) & (g['t_day'] > 0)).sum())
            print(f'{side:5s} {lab:8s} n={n:3d}  против={100*c/n:5.1f}%  '
                  f'по={100*t/n:5.1f}%  оба={100*both/n:5.1f}%')

    sig = d[d['signal'] & (d['c_day'] > 0)]
    if not sig.empty:
        print('\nСИГНАЛЫ С ПРОБОЕМ ПРОТИВ:')
        v = sig[['sess', 'side', 'growth', 'zone_lo', 'zone_hi', 'c_day', 't_day']].copy()
        v[['zone_lo', 'zone_hi']] = v[['zone_lo', 'zone_hi']].round(0)
        print(v.to_string(index=False))
    else:
        print('\nсигналов с пробоем против нет')

    top = d[d['signal']].sort_values('growth', ascending=False).head(12)
    if not top.empty:
        print('\nКРУПНЕЙШИЕ СИГНАЛЬНЫЕ ДНИ:')
        v = top[['sess', 'side', 'growth', 'c_day', 't_day']].copy()
        print(v.to_string(index=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
