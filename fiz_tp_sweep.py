#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
fiz_tp_sweep.py — поиск тейка с разделением train/test и поправкой на перебор.

Выбор тейка только по train, проверка на test. Интервалы — бутстрап с
поправкой Бонферрони на число проверенных значений тейка.
"""
from __future__ import annotations
import argparse
from pathlib import Path
import numpy as np
import pandas as pd

from backtest_fiz_fade_tp import load, session_table, simulate
from backtest_fiz_option_real import run as run_opt

TPS = (50, 100, 150, 200, 300, 400, 500, 600, 800, 1000, 1200)


def boot_ci(v, alpha=0.05, B=4000, seed=7):
    if len(v) < 3:
        return (float('nan'), float('nan'))
    rng = np.random.default_rng(seed)
    a = np.asarray(v, float)
    bs = rng.choice(a, size=(B, len(a)), replace=True).mean(axis=1)
    return tuple(np.percentile(bs, [100 * alpha / 2, 100 * (1 - alpha / 2)]))


def sweep(m, st, window=3, cost=5.0, iv=0.13, spread=27.0, train_frac=0.6):
    cut = int(len(st) * train_frac)
    cut_sess = st['sess'].iloc[cut] if cut < len(st) else '9999'
    idx = {s: i for i, s in enumerate(st['sess'])}
    rows = []
    variants = (('фьючерс без стопа', 'fut0'), ('фьючерс стоп=2×тейк', 'fut2'),
                ('реальный опцион 3д', 'opt'))
    for col, side, lab in (('buy_plus', 'short', 'толпа лонг'),
                           ('sell_plus', 'long', 'толпа шорт')):
        for tp in TPS:
            for vlab, vk in variants:
                if vk == 'fut0':
                    d = simulate(m, st, col, side, tp, 0, window, 1.0, 10, False, cost)
                elif vk == 'fut2':
                    d = simulate(m, st, col, side, tp, 2 * tp, window, 1.0, 10, False, cost)
                else:
                    kind = 'P' if side == 'short' else 'C'
                    d = run_opt(m, st, col, kind, tp, window, iv, 3, spread, 500.0, 10, 1.0)
                if d.empty or 'pnl' not in d.columns:
                    continue
                d = d.copy()
                d['si'] = d['sess'].map(idx)
                tr = d[d['si'] < cut]['pnl'].to_numpy(float)
                te = d[d['si'] >= cut]['pnl'].to_numpy(float)
                al = d['pnl'].to_numpy(float)
                lo, hi = boot_ci(al, alpha=0.05 / len(TPS))
                rows.append({'сторона': lab, 'вариант': vlab, 'тейк': tp,
                             'сделок': len(al), 'попаданий_%': round(100 * (al > 0).mean(), 1),
                             'train_на_сделку': round(tr.mean(), 1) if len(tr) else None,
                             'test_на_сделку': round(te.mean(), 1) if len(te) else None,
                             'train_n': len(tr), 'test_n': len(te),
                             'всё_на_сделку': round(al.mean(), 1),
                             'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                             'худшая': round(al.min(), 1),
                             'медиана_MAE': round(float(d['mae'].median())) if 'mae' in d else None,
                             'единица': 'п.' if vk != 'opt' else '₽'})
    return pd.DataFrame(rows), cut_sess


def pick(g):
    """Лучший тейк по train, его же результат на test."""
    out = []
    for (side, var), sub in g.groupby(['сторона', 'вариант']):
        s = sub.dropna(subset=['train_на_сделку'])
        if s.empty:
            continue
        best = s.loc[s['train_на_сделку'].idxmax()]
        out.append({'сторона': side, 'вариант': var,
                    'тейк_по_train': int(best['тейк']),
                    'train': best['train_на_сделку'], 'test': best['test_на_сделку'],
                    'test_n': int(best['test_n']),
                    'всё': best['всё_на_сделку'],
                    'CI_низ': best['CI_низ'], 'CI_верх': best['CI_верх'],
                    'значимо_с_поправкой': 'да' if best['CI_низ'] > 0 or best['CI_верх'] < 0 else 'нет'})
    return pd.DataFrame(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--window', type=int, default=3)
    ap.add_argument('--cost', type=float, default=5.0)
    ap.add_argument('--csv', default='fiz_tp_sweep.csv')
    a = ap.parse_args()
    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    st = session_table(m)
    g, cut = sweep(m, st, a.window, a.cost)
    if g.empty:
        print('сделок нет'); return 1
    print(f'{a.symbol}: сессий {len(st)}, граница train/test = {cut}')
    print(f'проверено значений тейка: {len(TPS)} -> альфа Бонферрони {0.05/len(TPS):.4f}')
    print('\n=== ЛУЧШИЙ ТЕЙК ПО TRAIN И ЕГО ПРОВЕРКА НА TEST ===')
    p = pick(g)
    print(p.to_string(index=False))
    print('\n=== ПОЛНАЯ СЕТКА ===')
    print(g.to_string(index=False))
    print('\n=== ВЫЖИВАЕМЫЙ СТОП: распределение MAE (фьючерс без стопа) ===')
    for col, side, lab in (('buy_plus', 'short', 'толпа лонг'), ('sell_plus', 'long', 'толпа шорт')):
        d = simulate(m, st, col, side, 200, 0, a.window, 1.0, 10, False, a.cost)
        if d.empty:
            continue
        q = np.percentile(d['mae'], [50, 75, 90, 95, 100])
        print(f'{lab}: медиана {q[0]:.0f}, p75 {q[1]:.0f}, p90 {q[2]:.0f}, '
              f'p95 {q[3]:.0f}, макс {q[4]:.0f} пунктов')
    g.to_csv(a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {Path(a.csv).resolve()}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
