#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_reversal_after_trend.py

Уточнённая гипотеза: после дня набора счетов физлиц (FIZ) цена СНАЧАЛА идёт
по тренду (пробивает зону набора в сторону движения), а ЗАТЕМ разворачивается
и уходит за противоположную границу зоны — на следующие сутки или через двое.

Отличие от backtest_fiz_zone_breach.py:
  * порядок пробоев определяется по БАРАМ, а не по дням;
  * контрарианский пробой ищется ПОСЛЕ трендового, а не независимо;
  * замеряется лаг в барах и сессиях, глубина отката и её доля от трендового хода;
  * окно перебирается 3 / 5 / 7 сессий.
Контроль: те же расчёты на днях без набора счетов.
"""
from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

from backtest_fiz_zone_breach import load, build_sessions, zone_of, non_overlap

DB = Path(__file__).resolve().parent / 'futoi.db'


def scan(F, side, zl, zh, pen):
    """F — форвардные бары по порядку с колонкой k (номер сессии)."""
    if side == 'long':
        t_lvl, c_lvl = zh + pen, zl - pen
        t_mask = F['high'] > t_lvl
        c_mask = F['low'] < c_lvl
    else:
        t_lvl, c_lvl = zl - pen, zh + pen
        t_mask = F['low'] < t_lvl
        c_mask = F['high'] > c_lvl

    t_idx = int(np.argmax(t_mask.values)) if t_mask.any() else -1
    c_glob = int(np.argmax(c_mask.values)) if c_mask.any() else -1

    out = {'t_idx': t_idx, 'c_glob': c_glob, 't_ts': None, 'c_ts': None,
           't_k': 0, 'c_k': 0, 'lag_bars': np.nan, 'lag_sess': np.nan,
           't_depth': np.nan, 'c_depth': np.nan, 'retrace': np.nan,
           'pattern': 'no_breach'}

    if t_idx >= 0:
        out['t_ts'] = F['dt'].iloc[t_idx]
        out['t_k'] = int(F['k'].iloc[t_idx])
        seg = F.iloc[:t_idx + 1]
        out['t_depth'] = float(seg['high'].max() - t_lvl) if side == 'long' \
            else float(t_lvl - seg['low'].min())
        post = F.iloc[t_idx + 1:]
        pm = c_mask.iloc[t_idx + 1:]
        if pm.any():
            j = int(np.argmax(pm.values))
            out['c_ts'] = post['dt'].iloc[j]
            out['c_k'] = int(post['k'].iloc[j])
            out['lag_bars'] = int(post.index[j] - t_idx)
            out['lag_sess'] = out['c_k'] - out['t_k']
            out['c_depth'] = float(c_lvl - post['low'].min()) if side == 'long' \
                else float(post['high'].max() - c_lvl)
            td = out['t_depth']
            out['retrace'] = out['c_depth'] / td if td and td > 0 else np.nan
            out['pattern'] = 'trend_then_reversal'
        else:
            out['pattern'] = 'trend_only'
    elif c_glob >= 0:
        out['c_ts'] = F['dt'].iloc[c_glob]
        out['c_k'] = int(F['k'].iloc[c_glob])
        out['pattern'] = 'contrarian_first'
    return out


def run(s, bars, side, fwd, min_acc, pen_atr, zone_kind='open', mode='net'):
    growth = s[('net_la' if side == 'long' else 'net_sa') if mode == 'net'
               else ('gross_la' if side == 'long' else 'gross_sa')]
    recs = []
    for i in range(len(s)):
        if i + fwd >= len(s):
            continue
        row = s.iloc[i]
        g = bars[row['sess']]
        z = zone_of(g, side, zone_kind, row['atr'])
        if z is None:
            continue
        zl, zh = z
        atr = float(row['atr']) if np.isfinite(row['atr']) else max(zh - zl, 1.0)
        pen = pen_atr * atr

        parts = []
        for k in range(1, fwd + 1):
            fg = bars[s.iloc[i + k]['sess']].copy()
            fg['k'] = k
            parts.append(fg)
        F = pd.concat(parts, ignore_index=True).sort_values('dt').reset_index(drop=True)

        r = scan(F, side, zl, zh, pen)
        r.update({'i': i, 'sess': row['sess'], 'side': side, 'fwd': fwd,
                  'signal': bool(growth.iloc[i] > min_acc),
                  'growth': float(growth.iloc[i]),
                  'zone_lo': zl, 'zone_hi': zh, 'atr': atr,
                  'regime': row.get('regime', 'n/a')})
        recs.append(r)
    return pd.DataFrame(recs)


def summ(df, label):
    if df.empty:
        return {'group': label, 'n': 0}
    n = len(df)
    ttr = df[df['pattern'] == 'trend_then_reversal']
    pct = lambda k: round(100 * int((df['pattern'] == k).sum()) / n, 1)
    lag = ttr['lag_sess'].dropna()
    return {
        'group': label, 'n': n,
        'trend_then_rev_%': pct('trend_then_reversal'),
        'trend_only_%': pct('trend_only'),
        'contr_first_%': pct('contrarian_first'),
        'no_breach_%': pct('no_breach'),
        'rev_lag1_%': round(100 * int((lag == 1).sum()) / len(lag), 1) if len(lag) else np.nan,
        'rev_lag2_%': round(100 * int((lag == 2).sum()) / len(lag), 1) if len(lag) else np.nan,
        'rev_lag3plus_%': round(100 * int((lag >= 3).sum()) / len(lag), 1) if len(lag) else np.nan,
        'med_lag_bars': float(ttr['lag_bars'].median()) if len(ttr) else np.nan,
        'med_lag_sess': float(lag.median()) if len(lag) else np.nan,
        'med_t_depth': round(float(ttr['t_depth'].median()), 1) if len(ttr) else np.nan,
        'med_retrace': round(float(ttr['retrace'].median()), 2) if len(ttr) else np.nan,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--start', default=None)
    ap.add_argument('--end', default=None)
    ap.add_argument('--windows', default='3,5,7')
    ap.add_argument('--pen-atr', type=float, default=0.25)
    ap.add_argument('--min-acc', type=float, default=0.0)
    ap.add_argument('--zone', default='open')
    ap.add_argument('--mode', default='net', choices=['net', 'gross'])
    ap.add_argument('--non-overlap', action='store_true')
    ap.add_argument('--csv', default='fiz_reversal_after_trend.csv')
    a = ap.parse_args()

    m, cand = load(a.symbol, a.start, a.end, verbose=False)
    if m.empty:
        print('Нет совместных данных FIZ + свечи.')
        return 1
    s, bars = build_sessions(m)
    print('=' * 100)
    print(f'РАЗВОРОТ ПОСЛЕ ТРЕНДА · {a.symbol} · зона {a.zone} · '
          f'порог глубины {a.pen_atr:g}·ATR · рост счетов > {a.min_acc:g}')
    print('=' * 100)
    print(f'сессий {len(s)}: {s["sess"].iloc[0]} — {s["sess"].iloc[-1]}, '
          f'медианный ATR {s["atr"].median():.0f} п.')

    allr, rows = [], []
    for fwd in [int(x) for x in a.windows.split(',')]:
        for side in ('long', 'short'):
            d = run(s, bars, side, fwd, a.min_acc, a.pen_atr, a.zone, a.mode)
            if d.empty:
                continue
            allr.append(d)
            sig, ctl = d[d['signal']], d[~d['signal']]
            if a.non_overlap:
                sig, ctl = non_overlap(sig, fwd), non_overlap(ctl, fwd)
            rows.append(summ(sig, f'{fwd}с {side:5s} СИГНАЛ'))
            rows.append(summ(ctl, f'{fwd}с {side:5s} контроль'))

    if not allr:
        print('Сигналов нет.')
        return 1
    res = pd.concat(allr, ignore_index=True)
    print('\n' + pd.DataFrame(rows).to_string(index=False))

    print('\n' + '=' * 100)
    print('СИГНАЛЫ С ПАТТЕРНОМ «ТРЕНД → РАЗВОРОТ» (окно 3с)')
    print('=' * 100)
    v = res[(res['fwd'] == 3) & res['signal'] &
            (res['pattern'] == 'trend_then_reversal')]
    if v.empty:
        print('нет таких случаев при текущих параметрах')
    else:
        show = v[['sess', 'side', 'growth', 't_ts', 'c_ts', 'lag_bars',
                  'lag_sess', 't_depth', 'c_depth', 'retrace']].copy()
        for c in ('t_depth', 'c_depth', 'retrace'):
            show[c] = show[c].round(2)
        print(show.to_string(index=False))

    res.to_csv(a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {Path(a.csv).resolve()}')
    n3 = int(((res['fwd'] == 3) & res['signal']).sum())
    print(f'наблюдений в окне 3с (обе стороны): {n3}')
    if n3 < 30:
        print('ВЫБОРКА МАЛА (<30): проценты неустойчивы, вывод не окончательный.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
