#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_intraday_entry.py  [NEW 2026-12-18]

Вопрос пользователя: почему вход не сразу, когда объём набрался, а на закрытии дня.
Причина в определении сигнала: итог сессии сравнивается с порогом только на
последнем баре. Здесь добавлен режим входа по ПЕРЕСЕЧЕНИЮ порога внутри сессии.

Режимы (аддитивно, существующее не меняется):
  close — как в backtest_fiz_fade_tp: вход на закрытии сигнальной сессии
  cross — вход на закрытии первого бара, где накопленный за сессию объём
          открываний превысил порог

Оба режима причинны: порог по прошлым сессиям, накопление по барам до текущего.
Отмечено: сессии разной длины (выходные торги биржи дают 3-дневную сессию),
поэтому сравнение частичного накопления со средним за полную сессию смещено
к позднему времени дня. Параметр --scale учитывает долю пройденных баров.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from backtest_fiz_fade_tp import load, session_table, simulate as proj_simulate

BASE_DIR = Path(__file__).resolve().parent


def run(m, st, col, direction, tp, window, mult, warm, cost, mode, scale, min_bars):
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    idx_first = {s: g.index[0] for s, g in m.groupby('sess', sort=True)}
    sess = list(st['sess'])
    groups = {s: g for s, g in m.groupby('sess', sort=True)}
    trades = []
    for i in range(len(st)):
        if i < warm:
            continue
        avg = float(st[col].iloc[:i].mean())
        row = st.iloc[i]
        sname = row['sess']
        g = groups[sname]
        src = 'd_la' if col == 'buy_plus' else 'd_sa'
        cum = g[src].clip(lower=0).fillna(0).cumsum().to_numpy(float)
        n_bars = len(g)
        if mode == 'close':
            if row[col] <= avg * mult:
                continue
            k = n_bars - 1
        else:
            k = None
            for j in range(min_bars, n_bars):
                thr = avg * mult * ((j + 1) / n_bars if scale else 1.0)
                if cum[j] > thr:
                    k = j
                    break
            if k is None:
                continue
        start = int(g.index[k])
        entry = float(m.loc[start, 'close'])
        entry_dt = m.loc[start, 'dt']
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
        close_px = float(m.loc[idx_last[sname], 'close'])
        trades.append({'si': i, 'sess': sname, 'dir': direction, 'pnl': pnl,
                       'reason': 'take' if hit else 'timeout', 'mae': mae,
                       'entry': entry, 'entry_dt': entry_dt,
                       'bars_into_sess': k + 1, 'sess_bars': n_bars,
                       'cum_at_entry': cum[k], 'thr': avg * mult,
                       'close_px': close_px,
                       'gain_vs_close': (close_px - entry) if direction == 'long' else (entry - close_px)})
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
    ap.add_argument('--min-bars', type=int, default=1)
    ap.add_argument('--train', type=float, default=0.6)
    ap.add_argument('--csv', default='fiz_intraday_entry.csv')
    a = ap.parse_args()

    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    st = session_table(m)
    cut = int(len(st) * a.train)
    print(f'{a.symbol}: сессий {len(st)}, тейк {a.tp:g}, окно {a.window}, '
          f'разогрев {a.warm}, издержки {a.cost:g}')
    ln = st['bars']
    print(f'длина сессий: медиана {ln.median():.0f} баров, мин {ln.min()}, макс {ln.max()} '
          f'(трёхдневные сессии с выходными торгами)')

    # [VERIFY] режим close обязан совпасть с проектной функцией
    mine = run(m, st, 'buy_plus', 'short', a.tp, a.window, 1.2, a.warm, a.cost, 'close', False, a.min_bars)
    proj = proj_simulate(m, st, 'buy_plus', 'short', a.tp, 0, a.window, 1.2, a.warm, False, a.cost)
    ok = len(mine) == len(proj) and abs(mine['pnl'].sum() - proj['pnl'].sum()) < 1e-6
    print(f'СВЕРКА close с проектом: моя {len(mine)}/{mine["pnl"].sum():.0f}, '
          f'проект {len(proj)}/{proj["pnl"].sum():.0f} -> {"СОВПАЛО" if ok else "РАСХОЖДЕНИЕ"}')
    if not ok:
        return 1

    mults = [float(x) for x in a.mults.split(',')]
    variants = [('close', False), ('cross', False), ('cross+scale', True)]
    alpha = 0.05 / (len(mults) * len(variants))
    print(f'конфигураций {len(mults)*len(variants)}, альфа Бонферрони {alpha:.5f}\n')
    rows = []
    for name, sc in variants:
        mode = 'close' if name == 'close' else 'cross'
        for mult in mults:
            fr = []
            for col, d in (('buy_plus', 'short'), ('sell_plus', 'long')):
                t = run(m, st, col, d, a.tp, a.window, mult, a.warm, a.cost, mode, sc, a.min_bars)
                if len(t):
                    fr.append(t)
            if not fr:
                continue
            d = pd.concat(fr, ignore_index=True)
            v = d['pnl'].to_numpy(float)
            tr = d[d['si'] < cut]['pnl'].to_numpy(float)
            te = d[d['si'] >= cut]['pnl'].to_numpy(float)
            lo, hi = boot_ci(v, alpha)
            rows.append({'режим': name, 'порог': mult, 'сделок': len(d),
                         'тейк_%': round(100 * (d['reason'] == 'take').mean(), 1),
                         'итог_п': round(v.sum()), 'на_сделку': round(v.mean(), 1),
                         'train': round(tr.mean(), 1) if len(tr) else None,
                         'test': round(te.mean(), 1) if len(te) else None,
                         'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                         'худшая': round(v.min()),
                         'медиана_баров_до_входа': round(d['bars_into_sess'].median()),
                         'выигрыш_против_закрытия': round(d['gain_vs_close'].mean(), 1),
                         'значимо': 'да' if lo > 0 or hi < 0 else 'нет'})
    g = pd.DataFrame(rows)
    print('=== ВХОД НА ЗАКРЫТИИ ПРОТИВ ВХОДА ПО ПЕРЕСЕЧЕНИЮ ===')
    print(g.to_string(index=False))
    print(f'\nзначимых с поправкой: {int((g["значимо"]=="да").sum())} из {len(g)}')
    print('\n=== пример 19.10 в обоих режимах (порог 1.2) ===')
    for name, sc, mode in (('close', False, 'close'), ('cross', False, 'cross')):
        t = run(m, st, 'sell_plus', 'long', a.tp, a.window, 1.2, a.warm, a.cost, mode, sc, a.min_bars)
        r = t[t['sess'] == '2026-10-19']
        if r.empty:
            print(f'{name}: сделки 19.10 нет'); continue
        r = r.iloc[0]
        print(f'{name}: вход {r["entry_dt"]} по {r["entry"]:.0f}, накоплено {r["cum_at_entry"]:.0f} '
              f'при пороге {r["thr"]:.0f}, бар {r["bars_into_sess"]}/{r["sess_bars"]}, '
              f'итог {r["pnl"]:.0f}, MAE {r["mae"]:.0f}')
    g.to_csv(BASE_DIR / a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {BASE_DIR / a.csv}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
