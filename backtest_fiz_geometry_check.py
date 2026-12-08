#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_geometry_check.py

Проверка: не объясняется ли паттерн «сначала по тренду, потом разворот» тем,
что физлица набирают позицию у самого края диапазона.

Часть A. Где цена закрытия внутри зоны набора (0% = низ зоны, 100% = верх).
         Насколько далеко до каждой границы в дневных ходах (ATR).
Часть B. Симметричный тест: границы ставятся на одинаковом расстоянии
         от цены закрытия (±k·ATR). Перекос сторон при этом исчезает.
         Если эффект настоящий — он останется и здесь.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from backtest_fiz_zone_breach import load, build_sessions, zone_of, non_overlap


def geometry(s, bars, side, min_acc, mode='net', zone_kind='open'):
    gkey = ('net_la' if side == 'long' else 'net_sa') if mode == 'net' \
        else ('gross_la' if side == 'long' else 'gross_sa')
    rows = []
    for i in range(len(s)):
        row = s.iloc[i]
        g = bars[row['sess']]
        z = zone_of(g, side, zone_kind, row['atr'])
        if z is None:
            continue
        zl, zh = z
        w = zh - zl
        atr = float(row['atr']) if np.isfinite(row['atr']) else max(w, 1.0)
        c = float(row['close'])
        rows.append({
            'i': i, 'sess': row['sess'], 'side': side,
            'signal': bool(s[gkey].iloc[i] > min_acc),
            'growth': float(s[gkey].iloc[i]),
            'pos_pct': 100.0 * (c - zl) / w if w > 0 else np.nan,
            'to_low_atr': (c - zl) / atr,
            'to_high_atr': (zh - c) / atr,
            'outside': bool(c < zl or c > zh),
            'zone_w_atr': w / atr,
        })
    return pd.DataFrame(rows)


def symmetric(s, bars, side, fwd, min_acc, k, mode='net'):
    """Границы на равном удалении от закрытия сигнального дня."""
    gkey = ('net_la' if side == 'long' else 'net_sa') if mode == 'net' \
        else ('gross_la' if side == 'long' else 'gross_sa')
    recs = []
    for i in range(len(s)):
        if i + fwd >= len(s):
            continue
        row = s.iloc[i]
        atr = float(row['atr'])
        if not np.isfinite(atr) or atr <= 0:
            continue
        c = float(row['close'])
        up, dn = c + k * atr, c - k * atr

        parts = []
        for j in range(1, fwd + 1):
            fg = bars[s.iloc[i + j]['sess']].copy()
            fg['k'] = j
            parts.append(fg)
        F = pd.concat(parts, ignore_index=True).sort_values('dt').reset_index(drop=True)

        mu = F['high'] > up
        md = F['low'] < dn
        iu = int(np.argmax(mu.values)) if mu.any() else -1
        idn = int(np.argmax(md.values)) if md.any() else -1

        # для лонгов тренд = вверх, для шортов тренд = вниз
        it = iu if side == 'long' else idn
        ic = idn if side == 'long' else iu

        pattern, lag_sess, lag_bars = 'no_breach', np.nan, np.nan
        if it >= 0:
            post_mask = (mu if side == 'short' else md).iloc[it + 1:]
            if post_mask.any():
                j = int(np.argmax(post_mask.values))
                abs_j = it + 1 + j
                pattern = 'trend_then_reversal'
                lag_bars = abs_j - it
                lag_sess = int(F['k'].iloc[abs_j]) - int(F['k'].iloc[it])
            else:
                pattern = 'trend_only'
        elif ic >= 0:
            pattern = 'contrarian_first'

        recs.append({'i': i, 'sess': row['sess'], 'side': side, 'fwd': fwd,
                     'signal': bool(s[gkey].iloc[i] > min_acc),
                     'growth': float(s[gkey].iloc[i]),
                     'pattern': pattern, 'lag_sess': lag_sess,
                     'lag_bars': lag_bars, 'regime': row.get('regime', 'n/a')})
    return pd.DataFrame(recs)


def summ(df, label):
    if df.empty:
        return {'group': label, 'n': 0}
    n = len(df)
    p = lambda k: round(100 * int((df['pattern'] == k).sum()) / n, 1)
    ttr = df[df['pattern'] == 'trend_then_reversal']
    return {'group': label, 'n': n,
            'trend_then_rev_%': p('trend_then_reversal'),
            'trend_only_%': p('trend_only'),
            'contr_first_%': p('contrarian_first'),
            'no_breach_%': p('no_breach'),
            'med_lag_sess': float(ttr['lag_sess'].median()) if len(ttr) else np.nan}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--start', default=None)
    ap.add_argument('--end', default=None)
    ap.add_argument('--forward', type=int, default=3)
    ap.add_argument('--k', type=float, default=0.25)
    ap.add_argument('--min-acc', type=float, default=0.0)
    ap.add_argument('--mode', default='net', choices=['net', 'gross'])
    ap.add_argument('--non-overlap', action='store_true')
    ap.add_argument('--csv', default='fiz_geometry_check.csv')
    a = ap.parse_args()

    m, _ = load(a.symbol, a.start, a.end, verbose=False)
    if m.empty:
        print('Нет данных FIZ + свечи.')
        return 1
    s, bars = build_sessions(m)
    print('=' * 96)
    print(f'ГДЕ ЦЕНА ЗАКРЫТИЯ ВНУТРИ ЗОНЫ НАБОРА · {a.symbol}')
    print('=' * 96)
    print(f'сессий {len(s)}, медианный дневной ход (ATR) {s["atr"].median():.0f} п.')
    print('pos_pct: 0 = цена у НИЗА зоны, 100 = у ВЕРХА, 50 = в середине')
    print('to_low_atr / to_high_atr: сколько дневных ходов до нижней / верхней границы\n')

    geo_all = []
    grows = []
    for side in ('long', 'short'):
        d = geometry(s, bars, side, a.min_acc, a.mode)
        if d.empty:
            continue
        geo_all.append(d)
        for flag, lab in ((True, 'СИГНАЛ'), (False, 'контроль')):
            sub = d[d['signal'] == flag]
            if sub.empty:
                continue
            grows.append({
                'group': f'{side:5s} {lab}', 'n': len(sub),
                'pos_pct_медиана': round(float(sub['pos_pct'].median()), 1),
                'до_низа_ATR': round(float(sub['to_low_atr'].median()), 2),
                'до_верха_ATR': round(float(sub['to_high_atr'].median()), 2),
                'закрытия_вне_зоны_%': round(100 * float(sub['outside'].mean()), 1),
                'ширина_зоны_ATR': round(float(sub['zone_w_atr'].median()), 2),
            })
    if grows:
        print(pd.DataFrame(grows).to_string(index=False))

    print('\n' + '=' * 96)
    print(f'СИММЕТРИЧНЫЙ ТЕСТ: границы ±{a.k:g}·ATR ОТ ЦЕНЫ ЗАКРЫТИЯ, окно {a.forward} сессии')
    print('=' * 96)
    print('Обе стороны на равном удалении. Если перекос сохранился — эффект не геометрический.\n')
    rows, sym_all = [], []
    for side in ('long', 'short'):
        d = symmetric(s, bars, side, a.forward, a.min_acc, a.k, a.mode)
        if d.empty:
            continue
        sym_all.append(d)
        sig, ctl = d[d['signal']], d[~d['signal']]
        if a.non_overlap:
            sig, ctl = non_overlap(sig, a.forward), non_overlap(ctl, a.forward)
        rows.append(summ(sig, f'{side:5s} СИГНАЛ'))
        rows.append(summ(ctl, f'{side:5s} контроль'))
    if rows:
        print(pd.DataFrame(rows).to_string(index=False))

    if geo_all:
        pd.concat(geo_all, ignore_index=True).to_csv(
            a.csv, index=False, encoding='utf-8-sig')
    if sym_all:
        pd.concat(sym_all, ignore_index=True).to_csv(
            a.csv.replace('.csv', '_sym.csv'), index=False, encoding='utf-8-sig')
    print(f'\nCSV: {a.csv} и {a.csv.replace(".csv", "_sym.csv")}')

    print('\n' + '=' * 96)
    print('КАК ЧИТАТЬ')
    print('=' * 96)
    print('1) Если у шортов-сигналов pos_pct близок к 0, а до_низа_ATR сильно меньше')
    print('   до_верха_ATR — набор шёл у нижнего края. Пробой вниз был «дешёвым».')
    print('2) Если в симметричном тесте trend_then_rev_% у сигнала и контроля')
    print('   сравнялись — прежний перекос объяснялся местом входа, а не разворотом.')
    print('3) Если перекос остался — эффект не геометрический, можно считать P&L правила.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
