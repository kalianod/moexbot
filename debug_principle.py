#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Диагностика: почему backtest_principle возвращает 0 сделок."""
import sqlite3
import pandas as pd
from pathlib import Path

DB = Path(__file__).resolve().parent / 'futoi.db'

for symbol in ['SiZ6', 'CRZ6']:
    print(f"\n{'='*70}\n{symbol}\n{'='*70}")
    
    con = sqlite3.connect(DB)
    b = pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache "
        "WHERE symbol=? AND period='5min' AND begin>='2026-09-01' ORDER BY begin", con, params=[symbol])
    tb = pd.read_sql_query("SELECT bar_ts FROM trubin_bars WHERE symbol=? AND bar_ts>='2026-09-01'",
        con, params=[symbol]).set_index('bar_ts')
    wf = pd.read_sql_query("SELECT bar_ts,side FROM trubin_whale_flow WHERE symbol=? AND flag=1 AND bar_ts>='2026-09-01'",
        con, params=[symbol])
    dl = pd.read_sql_query("SELECT tradedate,crowd_long,crowd_short FROM trubin_daily WHERE symbol=? AND tradedate>='2026-09-01'",
        con, params=[symbol])
    con.close()
    
    print(f"Свечей: {len(b)}")
    print(f"Баров с OI: {len(tb)}")
    print(f"Меток юриков: {len(wf)}")
    print(f"Дней с толпой: {len(dl)}")
    
    b['begin'] = pd.to_datetime(b['begin'])
    tb.index = pd.to_datetime(tb.index)
    b = b.merge(tb, left_on='begin', right_index=True, how='left')
    b['day'] = b['begin'].dt.date
    
    print(f"\nПосле слияния: {len(b)} баров")
    
    idx = {ts: i for i, ts in enumerate(b['begin'])}
    print(f"Индексов: {len(idx)}")
    
    crowd = {r.tradedate: ('long' if r.crowd_long else 'short')
             for r in dl.itertuples(index=False) if r.crowd_long or r.crowd_short}
    print(f"Дней с толпой (dict): {len(crowd)}")
    
    marks = {}
    for r in wf.itertuples(index=False):
        i = idx.get(pd.Timestamp(r.bar_ts))
        if i is not None:
            marks.setdefault(i, []).append(r.side)
    print(f"Баров с метками: {len(marks)}")
    
    day_last = {}
    for i in range(len(b)):
        day_last[str(b.iloc[i]['day'])] = i
    print(f"Дней (day_last): {len(day_last)}")
    
    candidates = 0
    for i in range(len(b)):
        row = b.iloc[i]
        d = str(row['day'])
        cs = crowd.get(d)
        ms = marks.get(i)
        if cs is None or not ms:
            continue
        if day_last[d] - i < 6:
            continue
        side = None
        if cs == 'long' and any(s in ('short', 'yur_short') for s in ms):
            side = -1
        elif cs == 'short' and any(s in ('long', 'yur_long') for s in ms):
            side = 1
        if side is None:
            continue
        candidates += 1
        if candidates <= 5:
            print(f"  Кандидат {candidates}: бар {i}, {row['begin']}, толпа={cs}, метки={ms}, сторона={side}")
    
    print(f"\nВсего кандидатов: {candidates}")
