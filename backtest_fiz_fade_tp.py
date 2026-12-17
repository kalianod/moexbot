#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_fade_tp.py — вход на закрытии дня ПРОТИВ толпы, тейк 200 пунктов.

Правила пользователя:
  Ф buy + (физлица открывают лонги)  -> вход в ШОРТ на закрытии сессии
  Ф sell + (физлица открывают шорты) -> вход в ЛОНГ на закрытии сессии
  вход только если открытых счетов за день БОЛЬШЕ СРЕДНЕГО
  тейк-профит 200 пунктов

Счётчики открываний — валовые за сессию (сумма положительных приростов
числа счетов), сброс на каждой сессии, как в гистограммах.

Среднее считается ТОЛЬКО по прошлым дням (расширяющееся окно), без заглядывания
вперёд. Вариант со средним по всей истории помечен отдельно как look-ahead.

Стоп и лимит удержания в правилах не заданы, поэтому они параметры:
по умолчанию стопа нет, удержание ограничено --max-sess сессиями.
"""
from __future__ import annotations

import argparse
import math
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

DB = Path(__file__).resolve().parent / 'futoi.db'


def load(symbol):
    c = sqlite3.connect(str(DB))
    try:
        cols = {r[1] for r in c.execute("PRAGMA table_info(futoi_data)")}
        extra = [x for x in ('trade_session_date',) if x in cols]
        sel = ', '.join(['tradedate', 'tradetime', 'pos_long_num', 'pos_short_num'] + extra)
        f = pd.read_sql_query(f"SELECT {sel} FROM futoi_data WHERE symbol=? "
                              f"AND clgroup='FIZ' ORDER BY tradedate, tradetime",
                              c, params=[symbol])
        k = pd.read_sql_query("SELECT begin, high, low, close FROM candles_cache "
                              "WHERE symbol=? AND period='5min' ORDER BY begin",
                              c, params=[symbol])
    finally:
        c.close()
    f['dt'] = pd.to_datetime(f['tradedate'].astype(str) + ' ' + f['tradetime'].astype(str),
                             errors='coerce')
    f = f.dropna(subset=['dt']).drop_duplicates('dt', keep='last').sort_values('dt')
    if 'trade_session_date' in f.columns:
        s = f['trade_session_date'].astype(str).str.slice(0, 10)
        f['sess'] = s.where(~s.isin(['None', 'nan', 'NaT', '']), f['tradedate'].astype(str))
    else:
        f['sess'] = f['tradedate'].astype(str)
    k['begin'] = pd.to_datetime(k['begin'], errors='coerce')
    k = k.dropna(subset=['begin']).sort_values('begin')
    for col in ('high', 'low', 'close'):
        k[col] = pd.to_numeric(k[col], errors='coerce')
    f['target'] = f['dt'] - pd.Timedelta(minutes=5)
    m = pd.merge_asof(f.sort_values('target'), k, left_on='target', right_on='begin',
                      tolerance=pd.Timedelta(minutes=2), direction='nearest')
    m = m.dropna(subset=['high', 'low', 'close']).sort_values('dt').reset_index(drop=True)
    m['d_la'] = pd.to_numeric(m['pos_long_num'], errors='coerce').diff()
    m['d_sa'] = pd.to_numeric(m['pos_short_num'], errors='coerce').abs().diff()
    # сброс на границе сессии: первый бар сессии не наследует предыдущий день
    new = m['sess'] != m['sess'].shift(1)
    m.loc[new, ['d_la', 'd_sa']] = np.nan
    return m


def session_table(m):
    rows = []
    for sess, g in m.groupby('sess', sort=True):
        if len(g) < 5:
            continue
        rows.append({'sess': sess, 'bars': len(g),
                     'buy_plus': float(g['d_la'].clip(lower=0).sum()),
                     'sell_plus': float(g['d_sa'].clip(lower=0).sum()),
                     'close': float(g['close'].iloc[-1]),
                     'last_dt': g['dt'].iloc[-1]})
    return pd.DataFrame(rows).sort_values('sess').reset_index(drop=True)


def simulate(m, st, side_col, direction, tp, sl, max_sess, thr_mult, warmup,
             use_future_mean, cost=0.0):
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    sess_list = list(st['sess'])
    trades = []
    for i in range(len(st)):
        row = st.iloc[i]
        hist = st[side_col].iloc[:i] if not use_future_mean else st[side_col]
        if len(hist) < warmup:
            continue
        avg = float(hist.mean())
        if row[side_col] <= avg * thr_mult:
            continue
        start = idx_last.get(row['sess'])
        if start is None:
            continue
        entry = float(m.loc[start, 'close'])
        # [FIX sign] стоп для лонга НИЖЕ входа, для шорта ВЫШЕ входа
        sl_px = (entry - sl) if direction == 'long' else (entry + sl)
        tp_px = (entry + tp) if direction == 'long' else (entry - tp)
        limit_sess = sess_list[min(i + max_sess, len(sess_list) - 1)]
        end = idx_last.get(limit_sess, len(m) - 1)
        exit_px, exit_reason, exit_bar = None, 'timeout', None
        mae = mfe = 0.0
        amb = 0
        for j in range(start + 1, end + 1):
            hi, lo = float(m.loc[j, 'high']), float(m.loc[j, 'low'])
            if direction == 'short':
                fav, adv = entry - lo, hi - entry
                tp_hit = lo <= entry - tp
                sl_hit = sl > 0 and hi >= entry + sl
            else:
                fav, adv = hi - entry, entry - lo
                tp_hit = hi >= entry + tp
                sl_hit = sl > 0 and lo <= entry - sl
            mfe = max(mfe, fav); mae = max(mae, adv)
            if tp_hit and sl_hit:
                amb += 1
                exit_px, exit_reason, exit_bar = sl_px, 'stop_ambiguous', j
                break
            if sl_hit:
                exit_px, exit_reason, exit_bar = sl_px, 'stop', j
                break
            if tp_hit:
                exit_px, exit_reason, exit_bar = tp_px, 'take', j
                break
        if exit_px is None:
            exit_px, exit_bar = float(m.loc[end, 'close']), end
        pnl = (entry - exit_px) if direction == 'short' else (exit_px - entry)
        pnl -= cost  # [NEW grid] издержки на сделку в пунктах
        trades.append({'sess': row['sess'], 'dir': direction, 'opened': row[side_col],
                       'avg': round(avg, 1), 'entry': entry, 'exit': exit_px,
                       'pnl': pnl, 'reason': exit_reason, 'bars': exit_bar - start,
                       'mae': mae, 'mfe': mfe, 'ambiguous': amb})
    out = pd.DataFrame(trades)
    if not out.empty and tp > 0:
        bad = out[out['pnl'] > tp - cost + 1e-6]
        if not bad.empty:
            raise RuntimeError(f'невозможный PnL: {len(bad)} сделок выше тейка; '
                               f'макс {out["pnl"].max():.1f} при тейке {tp}')
    return out




def wilson(k, n, z=1.96):
    """[NEW option] Интервал Уилсона для доли — корректен для бинарной выплаты."""
    if n == 0:
        return (float('nan'), float('nan'))
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (max(0.0, c - h), min(1.0, c + h))

def simulate_option(m, st, side_col, direction, tp, window, premium,
                    point_rub, cost, thr_mult, warmup):
    """[NEW option] Эмуляция опциона: премия сгорает, если тейка не было.

    Правила пользователя:
      вход на закрытии сигнальной сессии против толпы;
      тейк достигнут в течение window сессий -> премия НЕ теряется,
        результат = тейк в рублях;
      window сессий прошло без тейка -> премия сгорает, результат = -premium.
    Стопа нет: убыток ограничен премией. Переоценка и маржа не моделируются.
    """
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    sess_list = list(st['sess'])
    tp_rub = tp * point_rub
    cost_rub = cost * point_rub
    trades = []
    for i in range(len(st)):
        row = st.iloc[i]
        hist = st[side_col].iloc[:i]
        if len(hist) < warmup:
            continue
        avg = float(hist.mean())
        if row[side_col] <= avg * thr_mult:
            continue
        start = idx_last.get(row['sess'])
        if start is None:
            continue
        entry = float(m.loc[start, 'close'])
        limit_sess = sess_list[min(i + window, len(sess_list) - 1)]
        end = idx_last.get(limit_sess, len(m) - 1)
        hit, hit_bar, mae = False, None, 0.0
        for j in range(start + 1, end + 1):
            hi, lo = float(m.loc[j, 'high']), float(m.loc[j, 'low'])
            if direction == 'short':
                mae = max(mae, hi - entry)
                if lo <= entry - tp:
                    hit, hit_bar = True, j
                    break
            else:
                mae = max(mae, entry - lo)
                if hi >= entry + tp:
                    hit, hit_bar = True, j
                    break
        pnl = (tp_rub if hit else -premium) - cost_rub
        trades.append({'sess': row['sess'], 'dir': direction,
                       'opened': row[side_col], 'avg': round(avg, 1),
                       'entry': entry, 'win': hit, 'pnl': pnl,
                       'bars': (hit_bar - start) if hit else (end - start),
                       'mae': mae})
    return pd.DataFrame(trades)


def option_grid(m, st, tp, point_rub, cost, mult, warmup,
                premiums=(200.0, 400.0, 600.0), windows=(2, 4, 6)):
    def ci(x, n=4000):
        if len(x) < 3:
            return (float('nan'), float('nan'))
        rng = np.random.default_rng(7)
        v = np.asarray(x, float)
        bs = rng.choice(v, size=(n, len(v)), replace=True).mean(axis=1)
        return (float(np.percentile(bs, 2.5)), float(np.percentile(bs, 97.5)))

    rows = []
    for col, direction, lab in (('buy_plus', 'short', 'толпа лонг -> шорт'),
                                ('sell_plus', 'long', 'толпа шорт -> лонг')):
        for prem in premiums:
            for w in windows:
                d = simulate_option(m, st, col, direction, tp, w, prem,
                                    point_rub, cost, mult, warmup)
                if d.empty:
                    continue
                n = len(d)
                wr = float(d['win'].mean())
                be = prem / (tp * point_rub + prem)
                lo, hi = ci(d['pnl'])
                wl, wh = wilson(int(d['win'].sum()), n)
                rows.append({'правило': lab, 'премия_руб': int(prem), 'окно_сессий': w,
                             'сделок': n, 'тейк_%': round(100 * wr, 1),
                             'безубыт_%': round(100 * be, 1),
                             'итог_руб': round(d['pnl'].sum()),
                             'на_сделку_руб': round(d['pnl'].mean(), 1),
                             'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                             'тейк_CI_низ_%': round(100 * wl, 1),
                             'тейк_CI_верх_%': round(100 * wh, 1),
                             'значимо': 'да' if wl > be else 'нет',
                             'медиана_MAE_п': round(d['mae'].median())})
    return pd.DataFrame(rows)

def report(name, d):
    if d.empty:
        print(f'{name}: сделок нет')
        return
    n = len(d)
    take = int((d['reason'] == 'take').sum())
    stop = int(d['reason'].isin(['stop', 'stop_ambiguous']).sum())
    to = int((d['reason'] == 'timeout').sum())
    print(f'{name}: сделок {n}, тейк {take} ({100*take/n:.1f}%), '
          f'стоп {stop} ({100*stop/n:.1f}%), вышел по времени {to} ({100*to/n:.1f}%)')
    print(f'   сумма {d["pnl"].sum():+.0f} п., средняя {d["pnl"].mean():+.1f}, '
          f'медиана {d["pnl"].median():+.1f}, худшая {d["pnl"].min():+.0f}, '
          f'лучшая {d["pnl"].max():+.0f}')
    print(f'   медиана баров до выхода {d["bars"].median():.0f}, '
          f'медиана MAE {d["mae"].median():.0f} п., '
          f'неоднозначных баров {int(d["ambiguous"].sum())}')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--tp', type=float, default=200.0)
    ap.add_argument('--sl', type=float, default=0.0, help='0 = без стопа')
    ap.add_argument('--max-sess', type=int, default=3)
    ap.add_argument('--mult', type=float, default=1.0, help='порог = среднее * mult')
    ap.add_argument('--warmup', type=int, default=10)
    ap.add_argument('--csv', default='fiz_fade_tp.csv')
    ap.add_argument('--cost', type=float, default=0.0,
                    help='издержки на сделку в пунктах (спред+комиссия)')
    ap.add_argument('--option', action='store_true',
                    help='эмуляция опциона: премия сгорает без тейка')
    ap.add_argument('--premium', type=float, default=400.0)
    ap.add_argument('--window', type=int, default=4)
    ap.add_argument('--point-rub', type=float, default=1.0,
                    help='стоимость пункта в рублях (проверить по STEPPRICE/MINSTEP)')
    ap.add_argument('--grid', action='store_true',
                    help='сетка по стопу и времени удержания')
    a = ap.parse_args()

    m = load(a.symbol)
    if m.empty:
        print('нет данных'); return 1
    st = session_table(m)
    print(f'{a.symbol}: сессий {len(st)}, баров {len(m)}')
    print(f'buy+ (открыто лонг-счетов): среднее {st["buy_plus"].mean():.0f}, '
          f'медиана {st["buy_plus"].median():.0f}, макс {st["buy_plus"].max():.0f}')
    print(f'sell+ (открыто шорт-счетов): среднее {st["sell_plus"].mean():.0f}, '
          f'медиана {st["sell_plus"].median():.0f}, макс {st["sell_plus"].max():.0f}')
    print(f'тейк {a.tp:g} п., стоп {"нет" if a.sl <= 0 else f"{a.sl:g} п."}, '
          f'удержание до {a.max_sess} сессий, порог = среднее прошлых дней × {a.mult:g}')

    # [NEW grid] бутстрап-интервал средней сделки
    def ci(x, n=4000):
        if len(x) < 3:
            return (float('nan'), float('nan'))
        rng = np.random.default_rng(7)
        v = np.asarray(x, float)
        bs = rng.choice(v, size=(n, len(v)), replace=True).mean(axis=1)
        return (float(np.percentile(bs, 2.5)), float(np.percentile(bs, 97.5)))

    if a.option:
        print(f'\nЭМУЛЯЦИЯ ОПЦИОНА: тейк {a.tp:g} п. = {a.tp * a.point_rub:g} руб., '
              f'премия {a.premium:g} руб., окно {a.window} сессий, '
              f'пункт = {a.point_rub:g} руб., издержки {a.cost:g} п.')
        print(f'безубыточная доля тейков = {100 * a.premium / (a.tp * a.point_rub + a.premium):.1f}%')
        g = option_grid(m, st, a.tp, a.point_rub, a.cost, a.mult, a.warmup)
        print(g.to_string(index=False))
        g.to_csv('fiz_fade_option.csv', index=False, encoding='utf-8-sig')
        print('\nCSV: fiz_fade_option.csv')
        return 0

    if a.grid:
        rows = []
        for col, direction, lab in (('buy_plus', 'short', 'толпа лонг -> шорт'),
                                    ('sell_plus', 'long', 'толпа шорт -> лонг')):
            for sl in (0.0, 200.0, 400.0, 600.0):
                for ms in (1, 3, 5):
                    d = simulate(m, st, col, direction, a.tp, sl, ms, a.mult,
                                 a.warmup, False, a.cost)
                    b = simulate(m, st, col, direction, a.tp, sl, ms, 0.0,
                                 a.warmup, False, a.cost)
                    if d.empty:
                        continue
                    lo, hi = ci(d['pnl'])
                    rows.append({'правило': lab, 'стоп': int(sl), 'сессий': ms,
                                 'сделок': len(d),
                                 'тейк_%': round(100 * (d['reason'] == 'take').mean(), 1),
                                 'итог_п': round(d['pnl'].sum()),
                                 'на_сделку': round(d['pnl'].mean(), 1),
                                 'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                                 'худшая': round(d['pnl'].min()),
                                 'контроль_на_сделку': round(b['pnl'].mean(), 1) if not b.empty else None})
        g = pd.DataFrame(rows)
        print('\n' + '=' * 100)
        print(f'СЕТКА: тейк {a.tp:g} п., издержки {a.cost:g} п./сделку, порог = среднее прошлых дней')
        print('=' * 100)
        print(g.to_string(index=False))
        g.to_csv('fiz_fade_grid.csv', index=False, encoding='utf-8-sig')
        print('\nCSV: fiz_fade_grid.csv')
        return 0

    all_tr = []
    for col, direction, label in (('buy_plus', 'short', 'толпа в лонг -> я шорт'),
                                  ('sell_plus', 'long', 'толпа в шорт -> я лонг')):
        print('\n' + '=' * 74)
        print(label)
        print('=' * 74)
        d = simulate(m, st, col, direction, a.tp, a.sl, a.max_sess, a.mult, a.warmup, False, a.cost)
        report('выше среднего (без заглядывания)', d)
        if not d.empty:
            d['rule'] = label; d['variant'] = 'above_avg'; all_tr.append(d)
        b = simulate(m, st, col, direction, a.tp, a.sl, a.max_sess, 0.0, a.warmup, False, a.cost)
        report('все дни (контроль)', b)
        if not b.empty:
            b['rule'] = label; b['variant'] = 'all_days'; all_tr.append(b)
        f = simulate(m, st, col, direction, a.tp, a.sl, a.max_sess, a.mult, a.warmup, True, a.cost)
        report('выше среднего по ВСЕЙ истории (look-ahead, только справка)', f)

    if all_tr:
        out = pd.concat(all_tr, ignore_index=True)
        out.to_csv(a.csv, index=False, encoding='utf-8-sig')
        print(f'\nCSV: {Path(a.csv).resolve()}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
