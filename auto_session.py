#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Авто-сессия реплея: проходит график сам по извлечённому принципу с
поведенческими правилами (одна позиция, без доливок, выход по встречной метке <=6 баров
или в конце суток, кулдаун после минуса, без часов 07/13/15/20). Пишет CSV в формате
ручной сессии и печатает сопоставимую статистику + вариант удержания +1 сессия."""
import sqlite3, sys
import pandas as pd, numpy as np
from pathlib import Path
SYM = sys.argv[1].upper() if len(sys.argv) > 1 else 'CRZ6'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}
COST = {'SiZ6': 4.85, 'CRZ6': 1.57}
BAD = {7, 13, 15, 20}
con = sqlite3.connect(Path(__file__).resolve().parent / 'futoi.db')
b = pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? "
    "AND period='5min' AND begin>='2026-09-01' ORDER BY begin", con, params=[SYM]).reset_index(drop=True)
wf = pd.read_sql_query("SELECT bar_ts,side FROM trubin_whale_flow WHERE symbol=? AND flag=1 "
    "AND tradedate>='2026-09-01'", con, params=[SYM])
dl = pd.read_sql_query("SELECT tradedate,crowd_long,crowd_short FROM trubin_daily WHERE symbol=? "
    "AND tradedate>='2026-09-01'", con, params=[SYM])
con.close()
b['begin'] = pd.to_datetime(b['begin']); b['day'] = b['begin'].dt.strftime('%Y-%m-%d')
idx = {t: i for i, t in enumerate(b.begin)}
C = b.close.to_numpy(); day = b.day.to_numpy(); ts = b.begin.to_numpy(); hrs = b.begin.dt.hour.to_numpy(); n = len(b)
crowd = {r.tradedate: ('long' if r.crowd_long else 'short') for r in dl.itertuples(index=False) if r.crowd_long or r.crowd_short}
marks = {}
for r in wf.itertuples(index=False):
    i = idx.get(r.bar_ts)
    if i is not None: marks.setdefault(i, []).append(r.side)
day_last = {}
for i in range(n): day_last[day[i]] = i
days_sorted = sorted(day_last, key=lambda d: day_last[d])
next_day = {days_sorted[k]: days_sorted[k + 1] for k in range(len(days_sorted) - 1)}
rows = []; pos = None; prev_loss = False
for i in range(n):
    d = day[i]
    if pos is not None:
        opp = 'long' if pos['side'] == 'SHORT' else 'short'
        xi = None
        for j in range(pos['i'] + 1, min(i + 1, day_last[d] + 1)):
            if any(s in (opp, 'yur_' + opp) for s in marks.get(j, [])):
                xi = j; break
        if xi is None and i >= day_last[d]:
            xi = i
        if xi is not None:
            sgn = 1 if pos['side'] == 'LONG' else -1
            pnl = sgn * (C[xi] - pos['px']) * MULT[SYM] - 2 * COST[SYM]
            rows.append(dict(entry=str(ts[pos['i']]), exit=str(ts[xi]), side=pos['side'],
                             entry_px=float(pos['px']), exit_px=float(C[xi]), pnl_rub=round(float(pnl), 1)))
            prev_loss = pnl < 0; pos = None
        continue
    cs = crowd.get(d); ms = marks.get(i)
    if cs is None or not ms or day_last[d] - i < 6 or hrs[i] in BAD or prev_loss:
        prev_loss = False if prev_loss else prev_loss
        continue
    side = None
    if cs == 'long' and any(s in ('short', 'yur_short') for s in ms): side = 'SHORT'
    elif cs == 'short' and any(s in ('long', 'yur_long') for s in ms): side = 'LONG'
    if side is None: continue
    pos = dict(i=i, px=C[i], side=side)
if pos is not None:
    sgn = 1 if pos['side'] == 'LONG' else -1
    rows.append(dict(entry=str(ts[pos['i']]), exit=str(ts[-1]), side=pos['side'],
                     entry_px=float(pos['px']), exit_px=float(C[-1]),
                     pnl_rub=round(float(sgn * (C[-1] - pos['px']) * MULT[SYM] - 2 * COST[SYM]), 1)))
df = pd.DataFrame(rows)
if not len(df):
    print(f'{SYM}: сделок нет'); raise SystemExit
df['entry'] = pd.to_datetime(df.entry); df['exit'] = pd.to_datetime(df.exit)
df['hold_h'] = (df.exit - df.entry).dt.total_seconds() / 3600
df['mon'] = df.entry.dt.strftime('%Y-%m')
df['win'] = df.pnl_rub > 0
def nxt(row):
    d = row.exit.strftime('%Y-%m-%d'); nd = next_day.get(d)
    return C[day_last[nd]] if nd else C[-1]
df['pnl_next'] = [round(float((1 if r.side == 'LONG' else -1) * (nxt(r) - r.entry_px) * MULT[SYM] - 2 * COST[SYM]), 1) for r in df.itertuples()]
eq = df.sort_values('exit').pnl_rub.cumsum(); dd = float((eq.cummax() - eq).max())
w = df[df.win]; l = df[~df.win]
print(f"\n{'='*78}\n{SYM} · АВТО-СЕССИЯ по принципу (вход против толпы, выход mark/eod)\n{'='*78}")
print(f"сделок {len(df)}  net {df.pnl_rub.sum():.1f} ₽  wr {100*df.win.mean():.1f}%  "
      f"pf {w.pnl_rub.sum()/abs(l.pnl_rub.sum()) if len(l) else 99:.2f}  avg {df.pnl_rub.mean():.1f}  maxDD {dd:.1f}")
print(f"удержание +1 сессия: net {df.pnl_next.sum():.1f} ₽  wr {100*(df.pnl_next>0).mean():.1f}%")
print('\nпо месяцам:'); print(df.groupby('mon').agg(n=('pnl_rub','size'), net=('pnl_rub','sum'), next=('pnl_next','sum'), wr=('win','mean')).round(1).to_string())
print('\nпо стороне:'); print(df.groupby('side').agg(n=('pnl_rub','size'), net=('pnl_rub','sum'), wr=('win','mean')).round(2).to_string())
def bk(h): return '<2h' if h<2 else '2-8h' if h<8 else '8-24h' if h<24 else '>24h'
print('\nпо удержанию:'); print(df.assign(hb=df.hold_h.map(bk)).groupby('hb').agg(n=('pnl_rub','size'), net=('pnl_rub','sum'), wr=('win','mean')).round(2).to_string())
print('\nхудшие 5:'); print(df.nsmallest(5,'pnl_rub')[['entry','exit','side','hold_h','pnl_rub']].to_string(index=False))
df.to_csv(f'auto_session_{SYM.lower()}.csv', index=False)
print(f'\nфайл: auto_session_{SYM.lower()}.csv')
