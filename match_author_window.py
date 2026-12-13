#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Сопоставление с разметкой автора: находит окно по ценовому конверту скриншота
и печатает наши метки в терминах автора (Ю/Ф, цвет по направлению). Только чтение БД."""
import argparse, sqlite3
import pandas as pd

AUTHOR = {'yur_long': 'Ю ЗЕЛЁНЫЙ (лонг обычного юрика)',
          'yur_short': 'Ю КРАСНЫЙ (шорт обычного юрика)',
          'long': 'Ф ЗЕЛЁНЫЙ (лонг скрытого юрика)',
          'short': 'Ф КРАСНЫЙ (шорт скрытого юрика)'}

con = sqlite3.connect('futoi.db')
ap = argparse.ArgumentParser()
ap.add_argument('--symbol', default='CRZ6')
ap.add_argument('--from', dest='a', default='2026-10-01')
ap.add_argument('--to', dest='b', default='2026-12-01')
ap.add_argument('--lo', type=float, default=12.30, help='низ конверта скриншота')
ap.add_argument('--hi', type=float, default=12.62, help='верх конверта скриншота')
ap.add_argument('--win', type=int, default=5, help='дней в окне')
ap.add_argument('--days', default=None, help='если окно известно: список дней через запятую')
A = ap.parse_args()

if A.days:
    days = [x.strip() for x in A.days.split(',')]
else:
    d = pd.read_sql_query("""SELECT substr(begin,1,10) day, MIN(low) mn, MAX(high) mx
        FROM candles_cache WHERE symbol=? AND period='5min' AND begin>=? AND begin<?
        GROUP BY day ORDER BY day""", con, params=[A.symbol, A.a, A.b])
    dl = d.day.tolist(); found = []
    for i in range(len(dl) - A.win + 1):
        w = dl[i:i + A.win]; sub = d[d.day.isin(w)]
        mn, mx = sub.mn.min(), sub.mx.max()
        if A.lo <= mn <= A.lo + 0.07 and A.hi - 0.07 <= mx <= A.hi:
            found.append((w[0], w[-1], round(mn, 3), round(mx, 3)))
    print(f'=== КАНДИДАТЫ ОКНА ({A.win} дн., конверт {A.lo}–{A.hi}) ===')
    if not found:
        print('не найдено; ослабьте --lo/--hi или измените --win')
        raise SystemExit
    for f in found: print(' ', f)
    days = list(pd.date_range(found[0][0], found[0][1], freq='D').strftime('%Y-%m-%d'))
    print(f'\nБеру первое окно: {days[0]} … {days[-1]} (уточните --days, если видео о другом)')

ph = ','.join('?' * len(days))
wf = pd.read_sql_query(f"""SELECT bar_ts,side,d_cnt,d_num FROM trubin_whale_flow
    WHERE symbol=? AND flag=1 AND side IN ('yur_long','yur_short','long','short')
    AND substr(bar_ts,1,10) IN ({ph}) ORDER BY bar_ts""", con, params=[A.symbol] + days)
px = pd.read_sql_query(f"""SELECT begin,open,high,low,close FROM candles_cache
    WHERE symbol=? AND period='5min' AND substr(begin,1,10) IN ({ph}) ORDER BY begin""",
    con, params=[A.symbol] + days).set_index('begin')
print(f'\n=== НАШИ МЕТКИ В ОКНЕ: {len(wf)} ===')
for r in wf.itertuples(index=False):
    b = px.loc[r.bar_ts] if r.bar_ts in px.index else None
    pos = ('под свечой (low ' + str(b.low) + ')') if r.side in ('yur_long', 'long') else ('над свечой (high ' + str(b.high) + ')')
    print(f'  {r.bar_ts}  {AUTHOR[r.side]:38s} контрактов {r.d_cnt:>9.0f}  счетов {r.d_num:>6.0f}  {pos}')
by = wf.groupby(wf.bar_ts.str[:10]).side.value_counts().unstack(fill_value=0)
print('\n=== СВОДКА ПО ДНЯМ ==='); print(by.to_string())
con.close()
