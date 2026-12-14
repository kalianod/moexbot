#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Бэктест ТРУБИНА с тейком 500 ₽.
ВХОД: метка юрика ≤12 баров + против толпы.
ВЫХОД: тейк 500 ₽ / противоположная метка ≤6 баров / конец суток."""
import sqlite3
import pandas as pd
from pathlib import Path

DB = Path(__file__).resolve().parent / 'futoi.db'
TARGET_PROFIT = 500.0

def run_backtest(symbol):
    con = sqlite3.connect(DB)
    b = pd.read_sql_query(f"""SELECT begin,open,high,low,close,volume 
        FROM candles_cache WHERE symbol='{symbol}' AND period='5min' AND begin>='2026-09-01' 
        ORDER BY begin""", con).reset_index(drop=True)
    wf = pd.read_sql_query(f"""SELECT bar_ts,side,d_cnt 
        FROM trubin_whale_flow WHERE symbol='{symbol}' AND flag=1 AND bar_ts>='2026-09-01'""", con)
    dl = pd.read_sql_query(f"""SELECT tradedate,crowd_long,crowd_short 
        FROM trubin_daily WHERE symbol='{symbol}' AND tradedate>='2026-09-01'""", con)
    con.close()
    
    b['begin'] = pd.to_datetime(b['begin'])
    b['day'] = b['begin'].dt.date
    idx = {ts: i for i, ts in enumerate(b['begin'])}
    
    crowd = {r.tradedate: ('long' if r.crowd_long else 'short') 
             for r in dl.itertuples(index=False) if r.crowd_long or r.crowd_short}
    
    marks_by_i = {}
    for r in wf.itertuples(index=False):
        i = idx.get(pd.Timestamp(r.bar_ts))
        if i is not None:
            marks_by_i.setdefault(i, []).append(r.side)
    
    day_last = {}
    for i in range(len(b)):
        d = str(b.iloc[i]['day'])
        day_last[d] = i
    
    mult = 1000.0 if symbol == 'CRZ6' else 1.0
    trades = []
    
    for i in range(len(b) - 1):
        row = b.iloc[i]
        d = str(row['day'])
        cs = crowd.get(d)
        
        if cs is None:
            continue
        
        recent_marks = []
        for j in range(max(0, i - 12), i + 1):
            recent_marks.extend(marks_by_i.get(j, []))
        
        if not recent_marks:
            continue
        
        side = None
        if cs == 'long' and any(s in ('short', 'yur_short') for s in recent_marks):
            side = -1
        elif cs == 'short' and any(s in ('long', 'yur_long') for s in recent_marks):
            side = 1
        
        if side is None:
            continue
        
        entry_px = row['close']
        target_move = TARGET_PROFIT / mult
        target_px = entry_px + side * target_move
        
        exit_px = None
        exit_kind = None
        exit_i = None
        
        for j in range(i + 1, day_last[d] + 1):
            curr_px = b.iloc[j]['close']
            curr_move = side * (curr_px - entry_px)
            
            if curr_move >= TARGET_PROFIT / mult:
                exit_px = curr_px
                exit_kind = 'take_500'
                exit_i = j
                break
            
            opp = 'long' if side < 0 else 'short'
            jm = marks_by_i.get(j, [])
            if any(s in (opp, 'yur_' + opp) for s in jm):
                exit_px = curr_px
                exit_kind = 'opposite_mark'
                exit_i = j
                break
        
        if exit_px is None:
            exit_px = b.iloc[day_last[d]]['close']
            exit_kind = 'eod'
            exit_i = day_last[d]
        
        pnl = side * (exit_px - entry_px) * mult - 9.7
        hold_hours = (b.iloc[exit_i]['begin'] - row['begin']).total_seconds() / 3600
        
        trades.append({
            'entry': str(row['begin']),
            'exit': str(b.iloc[exit_i]['begin']),
            'side': 'LONG' if side > 0 else 'SHORT',
            'entry_px': entry_px,
            'exit_px': exit_px,
            'pnl_rub': round(pnl, 1),
            'exit_kind': exit_kind,
            'hold_hours': round(hold_hours, 2)
        })
    
    df = pd.DataFrame(trades)
    print(f"\n{'='*78}\n{symbol} · Тейк {TARGET_PROFIT:.0f} ₽\n{'='*78}")
    print(f"Сделок: {len(df)}")
    if len(df) > 0:
        print(f"Net P&L: {df['pnl_rub'].sum():.1f} ₽")
        print(f"Winrate: {100*(df['pnl_rub']>0).mean():.1f}%")
        print(f"Средняя: {df['pnl_rub'].mean():.1f} ₽")
        print(f"Среднее удержание: {df['hold_hours'].mean():.1f} ч")
        print(f"\nПо типу выхода:")
        print(df.groupby('exit_kind').agg(
            n=('pnl_rub','count'), net=('pnl_rub','sum'), wr=('pnl_rub',lambda x:100*(x>0).mean())
        ).round(1).to_string())
        print(f"\nПо стороне:")
        for sd in ['LONG','SHORT']:
            g = df[df['side']==sd]
            if len(g):
                print(f"  {sd}: {len(g)} сделок, {g['pnl_rub'].sum():.1f} ₽, WR {100*(g['pnl_rub']>0).mean():.1f}%")
        print(f"\nТоп-5 лучших:")
        print(df.nlargest(5,'pnl_rub')[['entry','exit','side','pnl_rub','exit_kind','hold_hours']].to_string(index=False))
        print(f"\nТоп-5 худших:")
        print(df.nsmallest(5,'pnl_rub')[['entry','exit','side','pnl_rub','exit_kind','hold_hours']].to_string(index=False))
    df.to_csv(f'take500_{symbol.lower()}.csv', index=False)
    print(f"\nФайл: take500_{symbol.lower()}.csv")

for sym in ['SiZ6', 'CRZ6']:
    run_backtest(sym)
print("\n" + "="*78)
