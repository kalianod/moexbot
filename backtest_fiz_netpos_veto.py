#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_netpos_veto.py  [NEW 2026-12-19]

Проверка подобранной вручную конфигурации: база «нетто по открытым»,
роль юрлиц «вето», порог юрлиц x1.5, тейк 400. На странице она дала
28 сделок и 268.4 пункта на сделку с интервалом, не накрывающим ноль.

Проблема: интервал на странице — обычный бутстрап без поправки на число
просмотренных вариантов, а клетка выбрана после просмотра. Здесь сетка
по тейку, роли и порогу юрлиц, поправка Бонферрони, выбор по train и
проверка на test, плюс разложение выигрыша по компонентам.

Аддитивно: движок выхода берётся из exit_trade_full, базы — из add_bases.
Существующие файлы не меняются.
"""
from __future__ import annotations
import argparse
from pathlib import Path
import numpy as np
import pandas as pd

from backtest_fiz_fade_tp import load, session_table
from backtest_fiz_net_basis import add_bases
from backtest_yur_variants import (session_map, yur_sessions, whale_events,
                                   event_variants, exit_trade_full)

BASE_DIR = Path(__file__).resolve().parent


def posmean(v):
    """Среднее только по прошлым положительным дням, причинно."""
    out = np.full(len(v), np.nan)
    s, c = 0.0, 0
    for i in range(len(v)):
        out[i] = s / c if c else np.nan
        if np.isfinite(v[i]) and v[i] > 0:
            s += v[i]; c += 1
    return out


def expmean(v):
    out = np.full(len(v), np.nan)
    s = 0.0
    for i in range(len(v)):
        out[i] = s / i if i else np.nan
        s += v[i] if np.isfinite(v[i]) else 0.0
    return out


def run(m, st, ys, tp, window, warm, cost, role, ymult, metric):
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    sess = list(st['sess'])
    bn = st['buy_net'].to_numpy(float)
    sn = st['sell_net'].to_numpy(float)
    tb, ts = posmean(bn), posmean(sn)
    key_s = 'd_yur_short' if metric == 'cnt' else 'd_yur_short_num'
    key_l = 'd_yur_long' if metric == 'cnt' else 'd_yur_long_num'
    ysv = np.array([float(ys[key_s].get(s, 0.0)) if s in ys.index else 0.0 for s in sess])
    ylv = np.array([float(ys[key_l].get(s, 0.0)) if s in ys.index else 0.0 for s in sess])
    clean = np.array([1 if s in ys.index else 0 for s in sess])
    yb, yl = expmean(np.abs(ysv)), expmean(np.abs(ylv))
    out = []
    for i in range(len(sess)):
        if i < warm:
            continue
        dirs = []
        if np.isfinite(tb[i]) and bn[i] > tb[i] * 1.2:
            dirs.append(('short', bn[i], tb[i]))
        if np.isfinite(ts[i]) and sn[i] > ts[i] * 1.2:
            dirs.append(('long', sn[i], ts[i]))
        for d, val, avg in dirs:
            if role != 'none':
                if not clean[i]:
                    continue
                thr_s = (yb[i] if np.isfinite(yb[i]) else 0.0) * ymult
                thr_l = (yl[i] if np.isfinite(yl[i]) else 0.0) * ymult
                sells, buys = ysv[i] > thr_s, ylv[i] > thr_l
                agrees = sells if d == 'short' else buys
                opposes = buys if d == 'short' else sells
                if role == 'confirm' and not agrees:
                    continue
                if role == 'veto' and opposes:
                    continue
            start = idx_last[sess[i]]
            end = idx_last[sess[min(i + window, len(sess) - 1)]]
            entry = float(m.loc[start, 'close'])
            pnl, reason, mae, jx = exit_trade_full(m, start, end, entry, d, tp, cost)
            out.append({'si': i, 'sess': sess[i], 'dir': d, 'pnl': pnl, 'reason': reason,
                        'mae': mae, 'val': val, 'avg': avg})
    return pd.DataFrame(out)


def boot_ci(v, alpha, B=4000, seed=7):
    if len(v) < 3:
        return (float('nan'), float('nan'))
    rng = np.random.default_rng(seed)
    bs = rng.choice(np.asarray(v, float), size=(B, len(v)), replace=True).mean(axis=1)
    return tuple(np.percentile(bs, [100 * alpha / 2, 100 * (1 - alpha / 2)]))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--tps', default='300,400,500')
    ap.add_argument('--ymults', default='0,0.5,1.0,1.5,2.0')
    ap.add_argument('--roles', default='none,veto,confirm')
    ap.add_argument('--metric', default='cnt', choices=['cnt', 'num'])
    ap.add_argument('--window', type=int, default=3)
    ap.add_argument('--warm', type=int, default=5)
    ap.add_argument('--cost', type=float, default=3.0)
    ap.add_argument('--train', type=float, default=0.6)
    ap.add_argument('--csv', default='fiz_netpos_veto.csv')
    a = ap.parse_args()

    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    st = add_bases(m, session_table(m))
    ys = yur_sessions(a.symbol, session_map(a.symbol))
    cut = int(len(st) * a.train)
    tps = [float(x) for x in a.tps.split(',')]
    yms = [float(x) for x in a.ymults.split(',')]
    roles = [x.strip() for x in a.roles.split(',')]
    nconf = len(tps) * len(yms) * len(roles)
    alpha = 0.05 / nconf
    print(f'{a.symbol}: сессий {len(st)}, чистых юрлиц {sum(1 for s in st["sess"] if s in ys.index)}')
    print(f'конфигураций {nconf}, альфа Бонферрони {alpha:.5f}, граница train/test {st["sess"].iloc[cut]}\n')

    rows = []
    for tp in tps:
        for role in roles:
            for ym in yms:
                if role == 'none' and ym != yms[0]:
                    continue
                d = run(m, st, ys, tp, a.window, a.warm, a.cost, role, ym, a.metric)
                if d.empty:
                    continue
                v = d['pnl'].to_numpy(float)
                tr = d[d['si'] < cut]['pnl'].to_numpy(float)
                te = d[d['si'] >= cut]['pnl'].to_numpy(float)
                lo, hi = boot_ci(v, alpha)
                lo0, hi0 = boot_ci(v, 0.05)
                rows.append({'тейк': tp, 'роль': role, 'порог_ю': ym, 'сделок': len(d),
                             'тейк_%': round(100 * (d['reason'] == 'take').mean(), 1),
                             'итог_п': round(v.sum()), 'на_сделку': round(v.mean(), 1),
                             'train': round(tr.mean(), 1) if len(tr) else None,
                             'test': round(te.mean(), 1) if len(te) else None,
                             'test_n': len(te),
                             'CI_без_попр': f'{lo0:.0f}…{hi0:.0f}',
                             'CI_с_попр': f'{lo:.0f}…{hi:.0f}',
                             'худшая': round(v.min()),
                             'значимо_с_попр': 'да' if lo > 0 or hi < 0 else 'нет'})
    g = pd.DataFrame(rows)
    print('=== СЕТКА: тейк x роль юрлиц x порог юрлиц ===')
    print(g.to_string(index=False))
    print(f'\nзначимых с поправкой: {int((g["значимо_с_попр"]=="да").sum())} из {len(g)}')

    print('\n=== РАЗЛОЖЕНИЕ ВЫИГРЫША ПО КОМПОНЕНТАМ ===')
    for lab, tp, role, ym in (('нетто, тейк 300, без юрлиц', 300, 'none', 0.0),
                              ('нетто, тейк 400, без юрлиц', 400, 'none', 0.0),
                              ('нетто, тейк 400, вето 1.5', 400, 'veto', 1.5)):
        r = g[(g['тейк'] == tp) & (g['роль'] == role) & (g['порог_ю'] == ym)]
        if r.empty:
            print(f'{lab}: нет строки'); continue
        r = r.iloc[0]
        print(f'{lab:32s} сделок {r["сделок"]:3.0f}  на_сделку {r["на_сделку"]:7.1f}  '
              f'итог {r["итог_п"]:6.0f}  худшая {r["худшая"]:6.0f}  '
              f'train {r["train"]}  test {r["test"]}')

    print('\n=== ЛУЧШЕЕ ПО TRAIN И ЕГО ПРОВЕРКА НА TEST ===')
    s = g.dropna(subset=['train'])
    if not s.empty:
        b = s.loc[s['train'].idxmax()]
        print(b.to_string())

    print('\n=== КОНТРОЛЬ НАПРАВЛЕНИЯ при том же тейке (шорт на каждом событии) ===')
    ev = pd.concat([whale_events(a.symbol, x) for x in ('yur_short', 'yur_long')],
                   ignore_index=True).sort_values('bar_ts')
    for tp in tps:
        d = event_variants(m, st, ev, tp, a.window, a.cost, 'follow', 0,
                           force_dir='short', no_overlap=False)
        if d.empty:
            continue
        v = d['pnl'].to_numpy(float)
        print(f'тейк {tp:g}: сделок {len(d)}, на_сделку {v.mean():.1f}, итог {v.sum():.0f}')

    # [NEW confound] Два контроля, без которых вывод о вето недействителен.
    # 1) Вето работает только на чистых сутках юрлиц (95 из 107), поэтому часть
    #    сессий выбрасывается из-за отсутствия данных, а не по сигналу.
    # 2) Вето убирает конкретные сделки. Проверяем, случайно ли именно они:
    #    выбрасываем столько же случайных сделок из базового набора много раз.
    print('\n=== КОНТРОЛЬ 1: только чистые сутки, БЕЗ вето ===')
    print('   (если этого достаточно, вето ничего не добавляет)')
    rng = np.random.default_rng(7)
    for tp in tps:
        base = run(m, st, ys, tp, a.window, a.warm, a.cost, 'none', 0.0, a.metric)
        if base.empty:
            continue
        clean_mask = base['sess'].isin(set(ys.index))
        bc = base[clean_mask]
        print(f'тейк {tp:g}: все {len(base)} сделок / {base["pnl"].mean():.1f} на сделку | '
              f'только чистые {len(bc)} / {bc["pnl"].mean() if len(bc) else float("nan"):.1f}')
        for ym in yms:
            if ym == 0.0:
                continue
            vet = run(m, st, ys, tp, a.window, a.warm, a.cost, 'veto', ym, a.metric)
            if vet.empty:
                continue
            obs = float(vet['pnl'].mean())
            k = len(bc) - len(vet)
            if k <= 0 or len(bc) < 5:
                continue
            pool = bc['pnl'].to_numpy(float)
            null = []
            for _ in range(3000):
                keep = rng.choice(len(pool), size=len(pool) - k, replace=False)
                null.append(float(pool[keep].mean()))
            nl = np.asarray(null)
            pv = float((nl >= obs).mean())
            print(f'   вето x{ym:g}: {len(vet)} сделок, {obs:.1f} на сделку | '
                  f'случайное выбрасывание {k} сделок: среднее {nl.mean():.1f} '
                  f'[{np.percentile(nl,2.5):.1f}…{np.percentile(nl,97.5):.1f}], p={pv:.4f}'
                  f' {"ВЫДЕЛЯЕТСЯ" if pv < 0.05 else "не выделяется"}')

    print('\n=== КОНТРОЛЬ 2: какие сделки убрало вето (тейк 400, x1.5) ===')
    base = run(m, st, ys, 400, a.window, a.warm, a.cost, 'none', 0.0, a.metric)
    vet = run(m, st, ys, 400, a.window, a.warm, a.cost, 'veto', 1.5, a.metric)
    if not base.empty and not vet.empty:
        gone = base[~base['sess'].isin(set(vet['sess']))]
        print(gone[['sess', 'dir', 'pnl', 'reason', 'mae']].to_string(index=False))
        print(f'убрано {len(gone)} сделок, их сумма {gone["pnl"].sum():.0f}, '
              f'среднее {gone["pnl"].mean():.1f}')
        print(f'оставшиеся: {len(vet)} сделок, среднее {vet["pnl"].mean():.1f}')
        print(f'среди убранных убыточных: {int((gone["pnl"] < 0).sum())} из {len(gone)}')
        print(f'среди оставшихся убыточных: {int((vet["pnl"] < 0).sum())} из {len(vet)}')

    g.to_csv(BASE_DIR / a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {BASE_DIR / a.csv}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
