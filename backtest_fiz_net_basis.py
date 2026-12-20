#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_net_basis.py  [NEW 2026-12-19]

Гипотеза пользователя: сделка 05.08 (шорт, валовое buy+ 1843, убыток -1070)
возникла потому, что валовое openings завышает сигнал — часть счетов потом
закрыли, и НЕТТО было заметно ниже. Проверяем вход по нетто вместо валового.

Базы сигнала (все причинные, считаются внутри сессии):
  gross — сумма положительных приростов за сессию (как сейчас)
  net   — число счетов на закрытии минус на открытии сессии
  peak  — максимум накопленного нетто внутри сессии

Аддитивно: движок сделки берётся из backtest_fiz_fade_tp.simulate без изменений,
он читает колонку по имени, поэтому достаточно добавить колонки в таблицу сессий.
Прочие равные: тейк, окно, разогрев, издержки, порог × среднее.
"""
from __future__ import annotations
import argparse
from pathlib import Path
import numpy as np
import pandas as pd

from backtest_fiz_fade_tp import load, session_table, simulate
from backtest_yur_variants import exit_trade_full

BASE_DIR = Path(__file__).resolve().parent


def add_bases(m, st):
    g = m.groupby('sess', sort=True)
    nl = (g['pos_long_num'].last() - g['pos_long_num'].first()).astype(float)
    ns = (g['pos_short_num'].last() - g['pos_short_num'].first()).astype(float)
    pl, ps = {}, {}
    for s, grp in g:
        pl[s] = float(grp['d_la'].fillna(0).cumsum().max())
        ps[s] = float(grp['d_sa'].fillna(0).cumsum().max())
    st = st.copy()
    st['buy_net'] = st['sess'].map(nl)
    st['sell_net'] = st['sess'].map(ns)
    st['buy_peak'] = st['sess'].map(pl)
    st['sell_peak'] = st['sess'].map(ps)
    # [NEW netpos] Среднее нетто по истории около нуля (-32 и -9.6), поэтому
    # порог mult x среднее вырожден: при mult>1 отрицательная планка опускается
    # ещё ниже и пропускает почти все сессии. Чтобы фильтровать редкость, берём
    # нетто, обрезанное снизу нулём: среднее такой величины положительное,
    # и условие net > mult x среднее требует и знака, и величины.
    st['buy_netpos'] = st['buy_net'].clip(lower=0)
    st['sell_netpos'] = st['sell_net'].clip(lower=0)
    return st



def simulate_custom(m, st, col, direction, tp, window, mult, warm, cost, mean_mode='all'):
    """[NEW positive-mean] Порог считается по прошлым сессиям, но среднее можно
    брать только по дням с положительным значением базы.

    Зачем: среднее нетто по всем дням около нуля (-32 и -9.6), поэтому планка
    mult x среднее вырождена. Обрезка нулём тоже не решает — нули остаются в
    среднем и занижают его. Здесь отрицательные дни исключены из среднего
    полностью, поэтому планка положительная и заметно выше.

    Логика выхода берётся из exit_trade_full без изменений."""
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    sess = list(st['sess'])
    vals = st[col].to_numpy(float)
    out, hist = [], []
    for i in range(len(st)):
        if i >= warm and hist:
            avg = float(np.mean(hist))
            if np.isfinite(avg) and vals[i] > avg * mult:
                start = idx_last[sess[i]]
                end = idx_last[sess[min(i + window, len(sess) - 1)]]
                entry = float(m.loc[start, 'close'])
                pnl, reason, mae, jx = exit_trade_full(m, start, end, entry, direction, tp, cost)
                out.append({'si': i, 'sess': sess[i], 'dir': direction, 'pnl': pnl,
                            'reason': reason, 'mae': mae, 'entry': entry,
                            'exit': ((entry - tp) if direction == 'short' else (entry + tp))
                                    if reason == 'take' else float(m.loc[jx, 'close']),
                            'val': vals[i], 'avg': avg})
        v = vals[i]
        if np.isfinite(v) and (mean_mode == 'all' or v > 0):
            hist.append(v)
    return pd.DataFrame(out)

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
    ap.add_argument('--day', default='2026-08-05')
    ap.add_argument('--train', type=float, default=0.6)
    ap.add_argument('--csv', default='fiz_net_basis.csv')
    a = ap.parse_args()

    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    st = add_bases(m, session_table(m))
    cut = int(len(st) * a.train)

    print(f'{a.symbol}: сессий {len(st)}, тейк {a.tp:g}, окно {a.window}, '
          f'разогрев {a.warm}, издержки {a.cost:g}')
    print(f'train/test граница: {st["sess"].iloc[cut]}\n')

    print(f'=== РАЗБОР ДНЯ {a.day} ===')
    r = st[st['sess'] == a.day]
    if r.empty:
        print('сессия не найдена')
    else:
        r = r.iloc[0]
        print(f'валовое buy+ {r["buy_plus"]:.0f} | нетто buy {r["buy_net"]:.0f} | пик buy {r["buy_peak"]:.0f}')
        print(f'валовое sell+ {r["sell_plus"]:.0f} | нетто sell {r["sell_net"]:.0f} | пик sell {r["sell_peak"]:.0f}')
        i = int(st.index[st['sess'] == a.day][0])
        print(f'порог при x1.2 по валовому: {1.2 * st["buy_plus"].iloc[:i].mean():.0f}')
        print(f'порог при x1.2 по нетто:   {1.2 * st["buy_net"].iloc[:i].mean():.0f}')
        g = m[m['sess'] == a.day].copy()
        g['cum_net'] = g['d_la'].fillna(0).cumsum()
        g['hour'] = g['dt'].dt.floor('h')
        t = g.groupby('hour').agg(нетто_накоплено=('cum_net', 'last'),
                                  цена=('close', 'last'))
        print('\nпочасовой путь нетто и цены:')
        print(t.to_string())

    print('\n=== УРОВНИ БАЗ ПО ВСЕЙ ИСТОРИИ ===')
    for c in ('buy_plus', 'buy_net', 'buy_peak', 'buy_netpos',
              'sell_plus', 'sell_net', 'sell_peak', 'sell_netpos'):
        v = st[c]
        print(f'{c:11s} среднее {v.mean():8.1f}  медиана {v.median():8.1f}  '
              f'мин {v.min():8.0f}  макс {v.max():8.0f}  отрицательных {int((v < 0).sum())}')
    print(f'корреляция buy валовое/нетто: {st["buy_plus"].corr(st["buy_net"]):.3f}')
    print(f'корреляция sell валовое/нетто: {st["sell_plus"].corr(st["sell_net"]):.3f}')

    # база, колонки, режим усреднения: all — по всем прошлым дням,
    # positive — только по дням с положительным значением
    bases = [('валовое', 'buy_plus', 'sell_plus', 'all'),
             ('нетто', 'buy_net', 'sell_net', 'all'),
             ('пик', 'buy_peak', 'sell_peak', 'all'),
             ('нетто плюса', 'buy_netpos', 'sell_netpos', 'all'),
             ('нетто по открытым', 'buy_net', 'sell_net', 'positive'),
             ('пик по открытым', 'buy_peak', 'sell_peak', 'positive')]

    # [VERIFY] на валовом basis при mean_mode=all обязано совпасть с проектом
    vb = simulate_custom(m, st, 'buy_plus', 'short', a.tp, a.window, 1.2, a.warm, a.cost, 'all')
    vp = simulate(m, st, 'buy_plus', 'short', a.tp, 0, a.window, 1.2, a.warm, False, a.cost)
    same = len(vb) == len(vp) and abs(vb['pnl'].sum() - vp['pnl'].sum()) < 1e-6
    print(f'\nСВЕРКА с проектом на валовом: своя {len(vb)}/{vb["pnl"].sum():.0f}, '
          f'проект {len(vp)}/{vp["pnl"].sum():.0f} -> {"СОВПАЛО" if same else "РАСХОЖДЕНИЕ"}')
    if not same:
        print('логика разошлась, результаты недостоверны'); return 1
    print('\n=== СРЕДНЕЕ ТОЛЬКО ПО ПОЛОЖИТЕЛЬНЫМ ДНЯМ ===')
    for c in ('buy_net', 'sell_net', 'buy_peak', 'sell_peak'):
        v = st[c]
        pos = v[v > 0]
        print(f'{c:11s} всех дней {len(v)}, положительных {len(pos)}, '
              f'среднее по всем {v.mean():8.1f}, среднее по положительным {pos.mean():8.1f}')
    mults = [float(x) for x in a.mults.split(',')]
    alpha = 0.05 / (len(bases) * len(mults))
    print(f'\nконфигураций {len(bases) * len(mults)}, альфа Бонферрони {alpha:.5f}')

    rows = []
    for lab, cb, cs, mm in bases:
        for mult in mults:
            fr = []
            for col, d in ((cb, 'short'), (cs, 'long')):
                t = simulate_custom(m, st, col, d, a.tp, a.window, mult, a.warm, a.cost, mm)
                if len(t):
                    fr.append(t)
            if not fr:
                rows.append({'база': lab, 'порог': mult, 'сделок': 0}); continue
            d = pd.concat(fr, ignore_index=True)
            v = d['pnl'].to_numpy(float)
            tr = d[d['si'] < cut]['pnl'].to_numpy(float)
            te = d[d['si'] >= cut]['pnl'].to_numpy(float)
            lo, hi = boot_ci(v, alpha)
            rows.append({'база': lab, 'порог': mult, 'сделок': len(d),
                         'тейк_%': round(100 * (d['reason'] == 'take').mean(), 1),
                         'итог_п': round(v.sum()), 'на_сделку': round(v.mean(), 1),
                         'train': round(tr.mean(), 1) if len(tr) else None,
                         'test': round(te.mean(), 1) if len(te) else None,
                         'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                         'худшая': round(v.min()),
                         'значимо': 'да' if lo > 0 or hi < 0 else 'нет'})
    g = pd.DataFrame(rows)
    print('\n=== ВАЛОВОЕ ПРОТИВ НЕТТО И ПИКА, прочие равные ===')
    print(g.to_string(index=False))
    print(f'\nзначимых с поправкой: {int((g.get("значимо") == "да").sum())} из {len(g)}')
    print('\n=== СРЕДНЕЕ ПО БАЗАМ ===')
    print(g.groupby('база')[['на_сделку', 'сделок', 'тейк_%']].mean().round(1).to_string())

    print(f'\n=== ДЕНЬ {a.day} В КАЖДОЙ БАЗЕ, порог 1.2 ===')
    for lab, cb, cs, mm in bases:
        for col, d in ((cb, 'short'), (cs, 'long')):
            t = simulate_custom(m, st, col, d, a.tp, a.window, 1.2, a.warm, a.cost, mm)
            if t.empty:
                continue
            hit = t[t['sess'] == a.day]
            if hit.empty:
                print(f'{lab:8s} {d:5s}: сделки в этот день НЕТ')
            else:
                x = hit.iloc[0]
                print(f'{lab:8s} {d:5s}: вход {x["entry"]:.0f} выход {x["exit"]:.0f} '
                      f'итог {x["pnl"]:.0f} {x["reason"]} MAE {x["mae"]:.0f}')
    # [NEW netpos] сколько сессий проходит порог — проверка редкости сигнала
    print('\n=== РЕДКОСТЬ: сколько сессий проходит порог (после разогрева) ===')
    for lab, cb, cs, mm in bases:
        line = []
        for mult in mults:
            n = 0
            for col in (cb, cs):
                v = st[col].to_numpy(float)
                hist = []
                for i in range(len(st)):
                    if i >= a.warm and hist:
                        avg = float(np.mean(hist))
                        if np.isfinite(avg) and v[i] > avg * mult:
                            n += 1
                    if np.isfinite(v[i]) and (mm == 'all' or v[i] > 0):
                        hist.append(v[i])
            line.append(f'x{mult:g}:{n}')
        print(f'{lab:18s} ' + '  '.join(line))

    g.to_csv(BASE_DIR / a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {BASE_DIR / a.csv}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
