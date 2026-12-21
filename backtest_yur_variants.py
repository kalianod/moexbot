#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_yur_variants.py  [NEW 2026-12-19]

Варианты использования юрлиц: самостоятельный сигнал, подтверждение физиков,
вето, и события по «явному юрику» из trubin_whale_flow.

Учтено по проверенным фактам:
  * trubin_daily.d_yur_short — ЗНАКОВЫЙ нетто: >0 = шорты выросли (юрлица продают).
    Баланс d_fiz_long+d_yur_long = d_fiz_short+d_yur_short = d_oi подтверждён.
  * 17 суток из 145 имеют NaN (is_clean=0) — берём только is_clean=1.
  * tradedate != trade_session_date (12.12 и 13.12 -> сессия 14.12), поэтому
    суточные значения агрегируются в биржевую сессию через映射 из futoi_data.
  * whale_flow.flag ставится по контрактам; d_num может быть отрицательным.

Выход как в рабочей конфигурации пользователя: тейк 300 пунктов, окно 3 сессии,
издержки 3 пункта, вход на закрытии сигнальной сессии (для событий — на open
следующего бара). Существующие файлы не меняются.
"""
from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

WHALE_TABLE = 'trubin_whale_flow'  # [causal] генератор ставит _causal

from backtest_fiz_fade_tp import load, session_table

BASE_DIR = Path(__file__).resolve().parent
DB = BASE_DIR / 'futoi.db'


def session_map(symbol):
    c = sqlite3.connect(f'file:{DB}?mode=ro', uri=True)
    d = pd.read_sql_query("SELECT DISTINCT tradedate, trade_session_date FROM futoi_data "
                          "WHERE symbol=? AND trade_session_date IS NOT NULL", c, params=[symbol])
    c.close()
    return dict(zip(d['tradedate'].astype(str), d['trade_session_date'].astype(str)))


def yur_sessions(symbol, smap):
    c = sqlite3.connect(f'file:{DB}?mode=ro', uri=True)
    d = pd.read_sql_query("SELECT tradedate, d_yur_long, d_yur_short, d_yur_long_num, "
                          "d_yur_short_num, is_clean FROM trubin_daily WHERE symbol=?",
                          c, params=[symbol])
    c.close()
    d = d[d['is_clean'] == 1].copy()
    d['sess'] = d['tradedate'].astype(str).map(smap)
    d = d.dropna(subset=['sess'])
    for k in ('d_yur_long', 'd_yur_short', 'd_yur_long_num', 'd_yur_short_num'):
        d[k] = pd.to_numeric(d[k], errors='coerce')
    g = d.groupby('sess')[['d_yur_long', 'd_yur_short', 'd_yur_long_num', 'd_yur_short_num']].sum()
    return g


def whale_events(symbol, side):
    c = sqlite3.connect(f'file:{DB}?mode=ro', uri=True)
    d = pd.read_sql_query(f"SELECT bar_ts, side, d_cnt, d_num, ratio FROM {WHALE_TABLE} "
                          "WHERE symbol=? AND flag=1 AND side=? ORDER BY bar_ts",
                          c, params=[symbol, side], parse_dates=['bar_ts'])
    c.close()
    return d


def exit_trade_full(m, start, end, entry, direction, tp, cost):
    """[NEW control] То же, что exit_trade, но возвращает и индекс выхода."""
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
    return pnl, ('take' if hit else 'timeout'), mae, jx


def exit_trade(m, start, end, entry, direction, tp, cost):
    """Совместимость: прежняя сигнатура сохранена."""
    pnl, reason, mae, _ = exit_trade_full(m, start, end, entry, direction, tp, cost)
    return pnl, reason, mae


def daily_variants(m, st, ys, tp, window, warm, cost, fiz_mult, metric, rule, mult):
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    sess = list(st['sess'])
    col = 'd_yur_short' if metric == 'cnt' else 'd_yur_short_num'
    coll = 'd_yur_long' if metric == 'cnt' else 'd_yur_long_num'
    hist_s, hist_l = [], []
    out = []
    for i, s in enumerate(sess):
        sv = float(ys[col].get(s, np.nan))
        lv = float(ys[coll].get(s, np.nan))
        if i >= warm and np.isfinite(sv) and np.isfinite(lv):
            avg_s = np.mean(np.abs(hist_s)) if hist_s else np.nan
            thr = (avg_s * mult) if (mult > 0 and np.isfinite(avg_s)) else 0.0
            fiz_dir = None
            if st['buy_plus'].iloc[i] > st['buy_plus'].iloc[:i].mean() * fiz_mult:
                fiz_dir = 'short'
            elif st['sell_plus'].iloc[i] > st['sell_plus'].iloc[:i].mean() * fiz_mult:
                fiz_dir = 'long'
            direction = None
            if rule == 'follow':
                if sv > thr:
                    direction = 'short'
                elif lv > (np.mean(np.abs(hist_l)) * mult if mult > 0 and hist_l else 0.0):
                    direction = 'long'
            elif rule == 'fade':
                if sv > thr:
                    direction = 'long'
                elif lv > (np.mean(np.abs(hist_l)) * mult if mult > 0 and hist_l else 0.0):
                    direction = 'short'
            elif rule == 'confirm_fiz' and fiz_dir:
                agree = (sv > thr) if fiz_dir == 'short' else (lv > 0)
                direction = fiz_dir if agree else None
            elif rule == 'veto_fiz' and fiz_dir:
                against = (lv > 0) if fiz_dir == 'short' else (sv > thr)
                direction = None if against else fiz_dir
            if direction:
                start = idx_last[s]
                entry = float(m.loc[start, 'close'])
                end = idx_last[sess[min(i + window, len(sess) - 1)]]
                pnl, reason, mae = exit_trade(m, start, end, entry, direction, tp, cost)
                out.append({'si': i, 'sess': s, 'dir': direction, 'pnl': pnl,
                            'reason': reason, 'mae': mae, 'yur_short': sv, 'yur_long': lv})
        if np.isfinite(sv):
            hist_s.append(sv)
        if np.isfinite(lv):
            hist_l.append(lv)
    return pd.DataFrame(out)


def event_variants(m, st, ev, tp, window, cost, rule, min_ratio,
                   force_dir=None, no_overlap=False):
    """[NEW control] force_dir='short'/'long' — контроль beta: входим в ту же
    сторону на тех же событиях, игнорируя сторону юрлиц.
    no_overlap=True — не более одной позиции одновременно, как в реальной торговле."""
    sess = list(st['sess'])
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    bt = m['dt']
    out = []
    busy_until = -1
    for _, r in ev.iterrows():
        if min_ratio > 0 and not (pd.notna(r['ratio']) and r['ratio'] >= min_ratio):
            continue
        pos = bt.searchsorted(r['bar_ts'])
        if pos >= len(m) - 1:
            continue
        start = pos + 1
        sname = m.loc[start, 'sess']
        if sname not in idx_last:
            continue
        i = sess.index(sname)
        if no_overlap and start <= busy_until:
            continue
        if force_dir:
            direction = force_dir
        else:
            direction = ('short' if r['side'] == 'yur_short' else 'long') if rule == 'follow' else \
                        ('long' if r['side'] == 'yur_short' else 'short')
        entry = float(m.loc[start, 'open']) if 'open' in m.columns else float(m.loc[start, 'close'])
        end = idx_last[sess[min(i + window, len(sess) - 1)]]
        if end <= start:
            continue
        pnl, reason, mae, jx = exit_trade_full(m, start, end, entry, direction, tp, cost)
        busy_until = jx
        out.append({'si': i, 'sess': sname, 'dir': direction, 'pnl': pnl, 'reason': reason,
                    'mae': mae, 'd_cnt': r['d_cnt'], 'd_num': r['d_num'], 'ratio': r['ratio']})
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
    ap.add_argument('--fiz-mult', type=float, default=1.2)
    ap.add_argument('--train', type=float, default=0.6)
    ap.add_argument('--csv', default='yur_variants.csv')
    ap.add_argument('--events-only', action='store_true',
                    help='только событийное семейство, с контролем beta')
    ap.add_argument('--no-overlap', action='store_true',
                    help='не более одной позиции одновременно')
    a = ap.parse_args()

    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    st = session_table(m)
    smap = session_map(a.symbol)
    ys = yur_sessions(a.symbol, smap)
    cut = int(len(st) * a.train)
    covered = sum(1 for s in st['sess'] if s in ys.index)
    print(f'{a.symbol}: сессий {len(st)}, из них с чистыми данными юрлиц {covered}')
    print(f'тейк {a.tp:g}, окно {a.window}, разогрев {a.warm}, издержки {a.cost:g}, '
          f'порог физиков x{a.fiz_mult:g}')
    print(f'train/test граница: {st["sess"].iloc[cut]}\n')

    evs = {s: whale_events(a.symbol, s) for s in ('yur_short', 'yur_long')}
    if a.events_only:
        rows = []
        ev_all = pd.concat([evs['yur_short'], evs['yur_long']], ignore_index=True).sort_values('bar_ts')
        plans = [('yur_short follow', evs['yur_short'], 'follow', None),
                 ('yur_long fade', evs['yur_long'], 'fade', None),
                 ('КОНТРОЛЬ всегда шорт', ev_all, 'follow', 'short'),
                 ('КОНТРОЛЬ всегда лонг', ev_all, 'follow', 'long')]
        for lab, ev, rule, fd in plans:
            d = event_variants(m, st, ev, a.tp, a.window, a.cost, rule, 0,
                               force_dir=fd, no_overlap=a.no_overlap)
            if d.empty:
                rows.append({'вариант': lab, 'сделок': 0}); continue
            v = d['pnl'].to_numpy(float)
            tr = d[d['si'] < cut]['pnl'].to_numpy(float)
            te = d[d['si'] >= cut]['pnl'].to_numpy(float)
            lo, hi = boot_ci(v, 0.05 / len(plans))
            rows.append({'вариант': lab, 'сделок': len(d),
                         'тейк_%': round(100*(d['reason']=='take').mean(), 1),
                         'итог_п': round(v.sum()), 'на_сделку': round(v.mean(), 1),
                         'train': round(tr.mean(), 1) if len(tr) else None,
                         'test': round(te.mean(), 1) if len(te) else None,
                         'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                         'худшая': round(v.min())})
        print(f'\n=== СОБЫТИЯ: сигнал против контроля направления '
              f'(перекрытие {"ЗАПРЕЩЕНО" if a.no_overlap else "разрешено"}) ===')
        print(pd.DataFrame(rows).to_string(index=False))
        pd.DataFrame(rows).to_csv(BASE_DIR / a.csv, index=False, encoding='utf-8-sig')
        print(f'\nCSV: {BASE_DIR / a.csv}')
        return 0

    rows = []
    combos = [(met, rule, mult) for met in ('cnt', 'num')
              for rule in ('follow', 'fade', 'confirm_fiz', 'veto_fiz')
              for mult in (0.0, 0.5, 1.0)]
    ecomb = [(side, rule, mr) for side in ('yur_short', 'yur_long')
             for rule in ('follow', 'fade') for mr in (0, 1000)]
    alpha = 0.05 / (len(combos) + len(ecomb))
    print(f'конфигураций {len(combos)+len(ecomb)}, альфа Бонферрони {alpha:.5f}')

    for met, rule, mult in combos:
        d = daily_variants(m, st, ys, a.tp, a.window, a.warm, a.cost, a.fiz_mult, met, rule, mult)
        if d.empty:
            continue
        v = d['pnl'].to_numpy(float)
        tr = d[d['si'] < cut]['pnl'].to_numpy(float)
        te = d[d['si'] >= cut]['pnl'].to_numpy(float)
        lo, hi = boot_ci(v, alpha)
        rows.append({'семейство': 'сутки', 'метрика': met, 'правило': rule, 'порог': mult,
                     'сделок': len(d), 'тейк_%': round(100*(d['reason']=='take').mean(), 1),
                     'итог_п': round(v.sum()), 'на_сделку': round(v.mean(), 1),
                     'train': round(tr.mean(), 1) if len(tr) else None,
                     'test': round(te.mean(), 1) if len(te) else None,
                     'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                     'худшая': round(v.min()),
                     'значимо': 'да' if lo > 0 or hi < 0 else 'нет'})
    for side, rule, mr in ecomb:
        d = event_variants(m, st, evs[side], a.tp, a.window, a.cost, rule, mr)
        if d.empty:
            continue
        v = d['pnl'].to_numpy(float)
        tr = d[d['si'] < cut]['pnl'].to_numpy(float)
        te = d[d['si'] >= cut]['pnl'].to_numpy(float)
        lo, hi = boot_ci(v, alpha)
        rows.append({'семейство': f'события {side}', 'метрика': f'ratio>={mr}', 'правило': rule,
                     'порог': None, 'сделок': len(d),
                     'тейк_%': round(100*(d['reason']=='take').mean(), 1),
                     'итог_п': round(v.sum()), 'на_сделку': round(v.mean(), 1),
                     'train': round(tr.mean(), 1) if len(tr) else None,
                     'test': round(te.mean(), 1) if len(te) else None,
                     'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                     'худшая': round(v.min()),
                     'значимо': 'да' if lo > 0 or hi < 0 else 'нет'})
    g = pd.DataFrame(rows)
    if g.empty:
        print('сделок нет'); return 1
    print('\n=== ВСЕ ВАРИАНТЫ ===')
    print(g.to_string(index=False))
    print(f'\nзначимых с поправкой: {int((g["значимо"]=="да").sum())} из {len(g)}')
    print('\n=== СРЕДНЕЕ ПО ПРАВИЛАМ ===')
    print(g.groupby(['семейство', 'правило'])[['на_сделку', 'сделок', 'тейк_%']].mean().round(1).to_string())
    g.to_csv(BASE_DIR / a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {BASE_DIR / a.csv}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
