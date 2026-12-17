#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_option_real.py — покупка опциона ПРОТИВ толпы вместо бинарной эмуляции.

Сигнал тот же, что в backtest_fiz_fade_tp: валовые открывания счетов физлиц
за сессию выше среднего прошлых дней, вход на закрытии сессии.
  толпа открыла лонги -> покупаем PUT
  толпа открыла шорты -> покупаем CALL

Отличие от эмуляции: премия платится по ASK и не возвращается; стоимость
опциона пересчитывается Блэком-76 по каждому бару, выход по BID. Прибыль =
BID на выходе минус ASK на входе. Тейк проверяется по БАЗОВОМУ активу.

Ограничения модели (важно): исторических котировок опционов в проекте нет,
поэтому IV и спред берутся константами из текущей цепочки MOEX. Это модель,
а не наблюдённые цены. IV не реагирует на режим рынка.
"""
from __future__ import annotations

import argparse
import math
from pathlib import Path

import numpy as np
import pandas as pd

from backtest_fiz_fade_tp import load, session_table
from moex_options_chain import black76


def wilson(k, n, z=1.96):
    if n == 0:
        return (float('nan'), float('nan'))
    p = k / n; d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (max(0.0, c - h), min(1.0, c + h))


def run(m, st, col, kind, tp, window, iv, tenor, spread, strike_step, warmup, mult):
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    sess = list(st['sess'])
    half = spread / 2.0
    out = []
    for i in range(len(st)):
        row = st.iloc[i]
        hist = st[col].iloc[:i]
        if len(hist) < warmup:
            continue
        avg = float(hist.mean())
        if row[col] <= avg * mult:
            continue
        start = idx_last.get(row['sess'])
        if start is None:
            continue
        F0 = float(m.loc[start, 'close'])
        K = round(F0 / strike_step) * strike_step
        T0 = tenor / 365.0
        t0 = m.loc[start, 'dt']
        entry_ask = black76(F0, K, T0, iv, kind) + half
        limit = sess[min(i + window, len(sess) - 1)]
        end = idx_last.get(limit, len(m) - 1)
        hit, j_hit = False, None
        for j in range(start + 1, end + 1):
            hi, lo = float(m.loc[j, 'high']), float(m.loc[j, 'low'])
            if (kind == 'P' and lo <= F0 - tp) or (kind == 'C' and hi >= F0 + tp):
                hit, j_hit = True, j
                break
        j = j_hit if hit else end
        Fx = (F0 - tp) if (hit and kind == 'P') else ((F0 + tp) if hit else float(m.loc[j, 'close']))
        elapsed = (m.loc[j, 'dt'] - t0).total_seconds() / 86400.0
        Tx = max(0.0, T0 - elapsed / 365.0)
        exit_bid = max(0.0, black76(Fx, K, Tx, iv, kind) - half)
        out.append({'sess': row['sess'], 'kind': kind, 'K': K, 'F0': F0,
                    'entry_ask': round(entry_ask, 1), 'exit_bid': round(exit_bid, 1),
                    'pnl': round(exit_bid - entry_ask, 1), 'win': hit,
                    'дней_в_позиции': round(elapsed, 2),
                    'открываний': row[col], 'среднее': round(avg, 1)})
    return pd.DataFrame(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--tp', type=float, default=200.0)
    ap.add_argument('--window', type=int, default=4)
    ap.add_argument('--iv', type=float, default=0.13, help='годовая IV из цепочки')
    ap.add_argument('--tenor', type=int, default=7, help='дней до экспирации при входе')
    ap.add_argument('--spread', type=float, default=27.0, help='спред опциона в рублях')
    ap.add_argument('--strike-step', type=float, default=500.0)
    ap.add_argument('--warmup', type=int, default=10)
    ap.add_argument('--mult', type=float, default=1.0)
    ap.add_argument('--csv', default='fiz_option_real.csv')
    ap.add_argument('--grid', action='store_true',
                    help='перебор тейка и срока опциона')
    a = ap.parse_args()

    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    st = session_table(m)
    print(f'{a.symbol}: сессий {len(st)}')
    print(f'модель: IV {100*a.iv:.1f}%, срок {a.tenor} дн., спред {a.spread:g} руб., '
          f'страйк шагом {a.strike_step:g}, тейк базового {a.tp:g} п., окно {a.window} сессий')
    print('премия платится по ask и НЕ возвращается; выход по bid\n')

    if a.grid:
        rows = []
        for tp in (200.0, 400.0, 600.0, 800.0):
            for tenor in (3, 7, 14):
                for col, kind, lab in (('buy_plus', 'P', 'лонг->PUT'),
                                       ('sell_plus', 'C', 'шорт->CALL')):
                    d = run(m, st, col, kind, tp, a.window, a.iv, tenor,
                            a.spread, a.strike_step, a.warmup, a.mult)
                    if d.empty:
                        continue
                    n = len(d); v = d['pnl'].to_numpy(float)
                    rng = np.random.default_rng(7)
                    bs = rng.choice(v, size=(3000, n), replace=True).mean(axis=1)
                    lo, hi = np.percentile(bs, [2.5, 97.5])
                    rows.append({'тейк_п': int(tp), 'срок_дн': tenor, 'правило': lab,
                                 'сделок': n, 'тейк_%': round(100*d['win'].mean(), 1),
                                 'премия': round(d['entry_ask'].median()),
                                 'на_сделку': round(v.mean(), 1),
                                 'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                                 'итог': round(v.sum()),
                                 'прибыльных': int((d['pnl'] > 0).sum())})
        g = pd.DataFrame(rows)
        print('\n' + '=' * 96)
        print(f'СЕТКА реального опциона: IV {100*a.iv:.0f}%, спред {a.spread:g} руб., '
              f'окно {a.window} сессий')
        print('=' * 96)
        print(g.to_string(index=False))
        g.to_csv('fiz_option_grid.csv', index=False, encoding='utf-8-sig')
        print('\nCSV: fiz_option_grid.csv')
        return 0

    rows, alltr = [], []
    for col, kind, lab in (('buy_plus', 'P', 'толпа лонг -> PUT'),
                           ('sell_plus', 'C', 'толпа шорт -> CALL')):
        d = run(m, st, col, kind, a.tp, a.window, a.iv, a.tenor, a.spread,
                a.strike_step, a.warmup, a.mult)
        if d.empty:
            print(f'{lab}: сделок нет'); continue
        n = len(d); k = int(d['win'].sum())
        wl, wh = wilson(k, n)
        rng = np.random.default_rng(7)
        v = d['pnl'].to_numpy(float)
        bs = rng.choice(v, size=(4000, n), replace=True).mean(axis=1)
        lo, hi = np.percentile(bs, [2.5, 97.5])
        print(f'{lab}: сделок {n}, тейк базового {k} ({100*k/n:.1f}%), '
              f'интервал доли {100*wl:.1f}–{100*wh:.1f}%')
        print(f'   премия входа медиана {d["entry_ask"].median():.0f} руб., '
              f'выход медиана {d["exit_bid"].median():.0f} руб.')
        print(f'   итог {d["pnl"].sum():+.0f} руб., на сделку {d["pnl"].mean():+.1f}, '
              f'интервал {lo:+.1f} … {hi:+.1f}, худшая {d["pnl"].min():+.0f}, '
              f'лучшая {d["pnl"].max():+.0f}')
        print(f'   медиана дней в позиции {d["дней_в_позиции"].median():.2f}, '
              f'прибыльных сделок {int((d["pnl"]>0).sum())} из {n}\n')
        d['правило'] = lab; alltr.append(d)
        rows.append({'правило': lab, 'сделок': n, 'тейк_%': round(100*k/n, 1),
                     'премия_руб': round(d['entry_ask'].median()),
                     'итог_руб': round(d['pnl'].sum()),
                     'на_сделку': round(d['pnl'].mean(), 1),
                     'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1)})
    if rows:
        print(pd.DataFrame(rows).to_string(index=False))
    if alltr:
        pd.concat(alltr, ignore_index=True).to_csv(a.csv, index=False, encoding='utf-8-sig')
        print(f'\nCSV: {Path(a.csv).resolve()}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
