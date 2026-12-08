#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_chasing.py

Проверяем утверждение: физлица входят ПО ФАКТУ движения, у края диапазона
(лонги — у верха, шорты — у низа).

A. Где внутри ДНЕВНОГО диапазона набираются счета (взвешено по приросту счетов).
B. Что делала цена ПЕРЕД набором: ход за 1/2/3/6 баров до бара набора.
C. Кто кого опережает: корреляция прироста счетов с ходом цены со сдвигом -3..+3.
D. Устойчивость: разбивка по режиму рынка и по месяцам.
E. Значимость: бутстрап-интервал и перестановочный p-value, без предположений
   о нормальности.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from backtest_fiz_zone_breach import load, build_sessions


def per_bar(m):
    """Добавляет приросты счетов, ход цены и позицию внутри дневного диапазона."""
    out = []
    for sess, g in m.groupby('sess', sort=True):
        g = g.sort_values('dt').reset_index(drop=True)
        if len(g) < 6:
            continue
        la = pd.to_numeric(g['pos_long_num'], errors='coerce')
        sa = pd.to_numeric(g['pos_short_num'], errors='coerce').abs()
        g['d_la'] = la.diff().fillna(0.0)
        g['d_sa'] = sa.diff().fillna(0.0)
        g['ret'] = g['close'].diff().fillna(0.0)
        hi, lo = float(g['high'].max()), float(g['low'].min())
        g['pos_day'] = (g['close'] - lo) / (hi - lo) if hi > lo else np.nan
        g['sess_id'] = sess
        out.append(g)
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def session_stats(pb, s):
    rows = []
    reg = dict(zip(s['sess'], s.get('regime', pd.Series(dtype=object))))
    for sess, g in pb.groupby('sess_id', sort=True):
        hi, lo = float(g['high'].max()), float(g['low'].min())
        if hi <= lo:
            continue
        pl = g[g['d_la'] > 0]
        ps = g[g['d_sa'] > 0]
        wl = pl['d_la'].to_numpy(float)
        ws = ps['d_sa'].to_numpy(float)
        rows.append({
            'sess': sess, 'month': sess[:7], 'regime': reg.get(sess, 'n/a'),
            'bars': len(g),
            'long_acc_pos': float(np.average(pl['pos_day'], weights=wl)) if len(pl) else np.nan,
            'short_acc_pos': float(np.average(ps['pos_day'], weights=ws)) if len(ps) else np.nan,
            'close_pos': float((g['close'].iloc[-1] - lo) / (hi - lo)),
            'net_la': float(pd.to_numeric(g['pos_long_num'], errors='coerce').iloc[-1]
                            - pd.to_numeric(g['pos_long_num'], errors='coerce').iloc[0]),
            'net_sa': float(pd.to_numeric(g['pos_short_num'], errors='coerce').abs().iloc[-1]
                            - pd.to_numeric(g['pos_short_num'], errors='coerce').abs().iloc[0]),
            'day_move': float(g['close'].iloc[-1] - g['close'].iloc[0]),
        })
    return pd.DataFrame(rows)


def boot(a, b, n=4000, seed=42):
    """Разница медиан, 95% интервал бутстрапа, перестановочный p-value."""
    a = np.asarray([x for x in a if np.isfinite(x)], float)
    b = np.asarray([x for x in b if np.isfinite(x)], float)
    if len(a) < 3 or len(b) < 3:
        return np.nan, np.nan, np.nan, np.nan
    rng = np.random.default_rng(seed)
    obs = float(np.median(a) - np.median(b))
    d = [np.median(rng.choice(a, len(a), True)) - np.median(rng.choice(b, len(b), True))
         for _ in range(n)]
    lo, hi = np.percentile(d, [2.5, 97.5])
    pool = np.concatenate([a, b])
    cnt = 0
    for _ in range(n):
        rng.shuffle(pool)
        dd = np.median(pool[:len(a)]) - np.median(pool[len(a):])
        if abs(dd) >= abs(obs):
            cnt += 1
    return obs, float(lo), float(hi), (cnt + 1) / (n + 1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbols', default='SiZ6')
    ap.add_argument('--start', default=None)
    ap.add_argument('--end', default=None)
    ap.add_argument('--csv', default='fiz_chasing.csv')
    a = ap.parse_args()

    all_sess = []
    for sym in [x.strip() for x in a.symbols.split(',') if x.strip()]:
        m, _ = load(sym, a.start, a.end, verbose=False)
        if m.empty:
            print(f'\n{sym}: нет совместных данных FIZ + свечи — пропуск')
            continue
        s, _ = build_sessions(m)
        pb = per_bar(m)
        if pb.empty:
            print(f'\n{sym}: мало баров — пропуск')
            continue
        st = session_stats(pb, s)
        st['symbol'] = sym
        all_sess.append(st)

        print('\n' + '=' * 96)
        print(f'{sym} · сессий {len(st)} · баров {len(pb)}')
        print('=' * 96)

        # --- A. где набираются счета внутри дневного диапазона
        print('\nA. ГДЕ НАБИРАЮТСЯ СЧЕТА ВНУТРИ ДНЕВНОГО ДИАПАЗОНА')
        print('   0.0 = у самого низа дня, 1.0 = у самого верха, 0.5 = середина')
        rows = []
        for col, lab in (('long_acc_pos', 'лонги'), ('short_acc_pos', 'шорты'),
                         ('close_pos', 'закрытие дня')):
            v = st[col].dropna()
            rows.append({'что': lab, 'n': len(v),
                         'медиана': round(float(v.median()), 3),
                         'среднее': round(float(v.mean()), 3)})
        print(pd.DataFrame(rows).to_string(index=False))

        obs, lo, hi, p = boot(st['long_acc_pos'], st['short_acc_pos'])
        print(f'\n   лонги минус шорты: {obs:+.3f}  95% интервал [{lo:+.3f}; {hi:+.3f}]  p={p:.4f}')
        obs2, lo2, hi2, p2 = boot(st['long_acc_pos'], [0.5] * len(st))
        print(f'   лонги против середины (0.5): {obs2:+.3f}  '
              f'95% [{lo2:+.3f}; {hi2:+.3f}]  p={p2:.4f}')
        obs3, lo3, hi3, p3 = boot(st['short_acc_pos'], [0.5] * len(st))
        print(f'   шорты против середины (0.5): {obs3:+.3f}  '
              f'95% [{lo3:+.3f}; {hi3:+.3f}]  p={p3:.4f}')

        # --- B. что делала цена ПЕРЕД набором
        print('\nB. ХОД ЦЕНЫ ПЕРЕД БАРОМ НАБОРА (пункты, медиана)')
        rows = []
        for side, col in (('лонги', 'd_la'), ('шорты', 'd_sa')):
            for k in (1, 2, 3, 6):
                vals, base = [], []
                for _, g in pb.groupby('sess_id', sort=False):
                    prev = g['close'].shift(1) - g['close'].shift(1 + k)
                    hit = g[col] > 0
                    vals.extend(prev[hit].dropna().tolist())
                    base.extend(prev.dropna().tolist())
                if vals:
                    # [FIX 2026-12-09 share] для шортов терялся множитель 100:
                    # 0.6 выводилось вместо 60%. Плюс базовая доля для сравнения.
                    arr = np.asarray(vals, float)
                    barr = np.asarray(base, float)
                    share = float(np.mean(arr > 0)) if side == 'лонги' \
                        else float(np.mean(arr < 0))
                    bshare = float(np.mean(barr > 0)) if side == 'лонги' \
                        else float(np.mean(barr < 0))
                    rows.append({'сторона': side, 'окно_баров': k,
                                 'медиана_перед_набором': round(float(np.median(arr)), 1),
                                 'медиана_по_всем': round(float(np.median(barr)), 1),
                                 'доля_в_сторону_%': round(100 * share, 1),
                                 'доля_по_всем_%': round(100 * bshare, 1),
                                 'n': len(vals)})
        if rows:
            print(pd.DataFrame(rows).to_string(index=False))

        # --- C. кто опережает
        print('\nC. КОРРЕЛЯЦИЯ ПРИРОСТА СЧЕТОВ С ХОДОМ ЦЕНЫ СО СДВИГОМ')
        print('   сдвиг > 0 = цена двигалась РАНЬШЕ набора (розница догоняет)')
        print('   ВНИМАНИЕ: снимок FUTOI отнесён к бару [T-5min, T], поэтому сдвиг 0')
        print('   уже содержит движение цены до момента замера. Внутри 5 минут')
        print('   порядок «цена или счета первыми» данными не различим.')
        rows = []
        for side, col, sign in (('лонги', 'd_la', 1), ('шорты', 'd_sa', -1)):
            for k in (-3, -2, -1, 0, 1, 2, 3):
                xs, ys = [], []
                for _, g in pb.groupby('sess_id', sort=False):
                    y = g['ret'].shift(k) * sign
                    ok = y.notna() & g[col].notna()
                    xs.extend(g[col][ok].tolist())
                    ys.extend(y[ok].tolist())
                if len(xs) > 30 and np.std(xs) > 0 and np.std(ys) > 0:
                    rows.append({'сторона': side, 'сдвиг': k,
                                 'корреляция': round(float(np.corrcoef(xs, ys)[0, 1]), 4),
                                 'n': len(xs)})
        if rows:
            print(pd.DataFrame(rows).to_string(index=False))

        # --- D. устойчивость
        print('\nD. УСТОЙЧИВОСТЬ ПО МЕСЯЦАМ И РЕЖИМУ')
        rows = []
        for key in ('month', 'regime'):
            for val, g in st.groupby(key, sort=True):
                if len(g) < 3:
                    continue
                rows.append({'разрез': key, 'значение': val, 'n': len(g),
                             'лонги_позиция': round(float(g['long_acc_pos'].median()), 3),
                             'шорты_позиция': round(float(g['short_acc_pos'].median()), 3)})
        if rows:
            print(pd.DataFrame(rows).to_string(index=False))

    if all_sess:
        res = pd.concat(all_sess, ignore_index=True)
        res.to_csv(a.csv, index=False, encoding='utf-8-sig')
        print(f'\nCSV: {Path(a.csv).resolve()}')

    print('\n' + '=' * 96)
    print('КАК ЧИТАТЬ')
    print('=' * 96)
    print('A: лонги заметно выше 0.5, шорты ниже 0.5, p < 0.05 — входят у краёв.')
    print('B: перед набором лонгов цена уже шла вверх (медиана > 0) — догоняют.')
    print('C: максимум корреляции при сдвиге > 0 — цена опережает набор счетов.')
    print('D: знак сохраняется в каждом месяце и режиме — черта устойчивая.')
    print('Если A подтверждается, а B и C нет — это позиция у края, но не догоняние.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
