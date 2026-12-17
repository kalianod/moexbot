#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_smooth_avg.py  [NEW 2026-12-18]

Идея пользователя: порог считать по СГЛАЖЕННОМУ среднему, а не по простому
расширяющемуся. Варианты базы порога (все причинные, только прошлые сессии):
  expanding_mean   — как сейчас в backtest_fiz_fade_tp (эталон для сверки)
  rolling_mean(N)  — скользящее среднее по N прошлым сессиям
  ema(N)           — экспоненциальное сглаживание
  expanding_median — медиана всех прошлых (устойчива к выбросам)
  rolling_median(N)— медиана N прошлых

Аддитивно: существующие файлы не меняются. Логика сделки повторяет
backtest_fiz_fade_tp.simulate (без стопа, тейк, окно сессий, выход по времени),
и для expanding_mean результат сверяется с проектной функцией напрямую.

Выбор базы/порога — по train, проверка на test, интервалы с поправкой Бонферрони.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from backtest_fiz_fade_tp import load, session_table, simulate as proj_simulate

BASE_DIR = Path(__file__).resolve().parent


def baselines(v, specs):
    """Все базы причинны: значение для сессии i использует только v[:i]."""
    s = pd.Series(np.asarray(v, float))
    out = {}
    for name, kind, n in specs:
        if kind == 'expanding_mean':
            b = s.expanding().mean().shift(1)
        elif kind == 'rolling_mean':
            b = s.rolling(n).mean().shift(1)
        elif kind == 'ema':
            b = s.ewm(span=n, adjust=False).mean().shift(1)
        elif kind == 'expanding_median':
            b = s.expanding().median().shift(1)
        elif kind == 'rolling_median':
            b = s.rolling(n).median().shift(1)
        else:
            raise ValueError(kind)
        out[name] = b.to_numpy(float)
    return out


def run(m, st, col, direction, base, tp, window, mult, warm, cost):
    """Повторяет проектную логику: вход на закрытии сессии, тейк, окно, timeout."""
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    sess = list(st['sess'])
    trades = []
    for i in range(len(st)):
        if i < warm:
            continue
        avg = base[i]
        if not np.isfinite(avg):
            continue
        row = st.iloc[i]
        if row[col] <= avg * mult:
            continue
        start = idx_last[row['sess']]
        entry = float(m.loc[start, 'close'])
        end = idx_last[sess[min(i + window, len(sess) - 1)]]
        hit, jx, mae = False, end, 0.0
        for j in range(start + 1, end + 1):
            hi, lo = float(m.loc[j, 'high']), float(m.loc[j, 'low'])
            adv = (hi - entry) if direction == 'short' else (entry - lo)
            if adv > mae:
                mae = adv
            ok = (lo <= entry - tp) if direction == 'short' else (hi >= entry + tp)
            if ok:
                hit, jx = True, j
                break
        px = ((entry - tp) if direction == 'short' else (entry + tp)) if hit else float(m.loc[jx, 'close'])
        pnl = ((entry - px) if direction == 'short' else (px - entry)) - cost
        trades.append({'si': i, 'sess': row['sess'], 'dir': direction, 'pnl': pnl,
                       'reason': 'take' if hit else 'timeout', 'mae': mae,
                       'opened': float(row[col]), 'avg': float(avg)})
    return pd.DataFrame(trades)


def boot_ci(v, alpha, B=3000, seed=7):
    if len(v) < 3:
        return (float('nan'), float('nan'))
    rng = np.random.default_rng(seed)
    bs = rng.choice(np.asarray(v, float), size=(B, len(v)), replace=True).mean(axis=1)
    return tuple(np.percentile(bs, [100 * alpha / 2, 100 * (1 - alpha / 2)]))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--tp', type=float, default=300.0)
    ap.add_argument('--window', type=int, default=3)
    ap.add_argument('--warm', type=int, default=5)
    ap.add_argument('--cost', type=float, default=3.0)
    ap.add_argument('--mults', default='1.0,1.1,1.2,1.3,1.4')
    ap.add_argument('--train', type=float, default=0.6)
    ap.add_argument('--csv', default='fiz_smooth_avg.csv')
    a = ap.parse_args()

    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    st = session_table(m)
    cut = int(len(st) * a.train)
    print(f'{a.symbol}: сессий {len(st)}, тейк {a.tp:g} п., окно {a.window}, '
          f'разогрев {a.warm}, издержки {a.cost:g} п.')
    print(f'train/test граница: {st["sess"].iloc[cut]}')

    specs = [('expanding_mean', 'expanding_mean', 0),
             ('rolling_mean_5', 'rolling_mean', 5),
             ('rolling_mean_10', 'rolling_mean', 10),
             ('rolling_mean_20', 'rolling_mean', 20),
             ('ema_5', 'ema', 5), ('ema_10', 'ema', 10), ('ema_20', 'ema', 20),
             ('expanding_median', 'expanding_median', 0),
             ('rolling_median_10', 'rolling_median', 10)]
    mults = [float(x) for x in a.mults.split(',')]
    nconf = len(specs) * len(mults)
    alpha = 0.05 / nconf
    print(f'конфигураций {nconf}, альфа Бонферрони {alpha:.5f}\n')

    # [VERIFY] expanding_mean обязан совпасть с проектной функцией
    bb = baselines(st['buy_plus'], specs)
    mine = run(m, st, 'buy_plus', 'short', bb['expanding_mean'], a.tp, a.window, 1.2, a.warm, a.cost)
    proj = proj_simulate(m, st, 'buy_plus', 'short', a.tp, 0, a.window, 1.2, a.warm, False, a.cost)
    same = (len(mine) == len(proj)) and abs(mine['pnl'].sum() - proj['pnl'].sum()) < 1e-6
    print(f'СВЕРКА с проектной simulate: моя {len(mine)} сделок / {mine["pnl"].sum():.0f} п., '
          f'проектная {len(proj)} / {proj["pnl"].sum():.0f} п. -> '
          f'{"СОВПАЛО" if same else "РАСХОЖДЕНИЕ"}\n')
    if not same:
        print('логика разошлась с проектом — результаты ниже недостоверны'); return 1

    rows = []
    for name, kind, n in specs:
        bl = {'buy': baselines(st['buy_plus'], [(name, kind, n)])[name],
              'sell': baselines(st['sell_plus'], [(name, kind, n)])[name]}
        for mult in mults:
            fr = []
            for col, d, key in (('buy_plus', 'short', 'buy'), ('sell_plus', 'long', 'sell')):
                t = run(m, st, col, d, bl[key], a.tp, a.window, mult, a.warm, a.cost)
                if len(t):
                    fr.append(t)
            if not fr:
                continue
            d = pd.concat(fr, ignore_index=True)
            v = d['pnl'].to_numpy(float)
            tr = d[d['si'] < cut]['pnl'].to_numpy(float)
            te = d[d['si'] >= cut]['pnl'].to_numpy(float)
            lo, hi = boot_ci(v, alpha)
            rows.append({'база': name, 'порог': mult, 'сделок': len(d),
                         'тейк_%': round(100 * (d['reason'] == 'take').mean(), 1),
                         'итог_п': round(v.sum()), 'на_сделку': round(v.mean(), 1),
                         'train': round(tr.mean(), 1) if len(tr) else None,
                         'test': round(te.mean(), 1) if len(te) else None,
                         'test_n': len(te),
                         'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                         'худшая': round(v.min()),
                         'значимо': 'да' if lo > 0 or hi < 0 else 'нет'})
    g = pd.DataFrame(rows)
    if g.empty:
        print('сделок нет'); return 1
    print('=== ВСЕ БАЗЫ ПОРОГА ===')
    print(g.to_string(index=False))
    print(f'\n=== ЗНАЧИМЫХ С ПОПРАВКОЙ: {int((g["значимо"]=="да").sum())} из {len(g)} ===')
    if (g['значимо'] == 'да').any():
        print(g[g['значимо'] == 'да'].to_string(index=False))
    print('\n=== ЛУЧШЕЕ ПО TRAIN -> ПРОВЕРКА НА TEST ===')
    s = g.dropna(subset=['train'])
    if not s.empty:
        best = s.loc[s['train'].idxmax()]
        print(best.to_string())
    print('\n=== СРЕДНЕЕ ПО БАЗАМ (усреднение по порогам) ===')
    print(g.groupby('база')[['на_сделку', 'сделок', 'тейк_%']].mean().round(1).to_string())
    g.to_csv(BASE_DIR / a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {BASE_DIR / a.csv}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
