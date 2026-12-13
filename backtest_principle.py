#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Автоматический бэктест принципа + опционный слой (исправлено)."""
import sqlite3
import pandas as pd
from pathlib import Path

DB = Path(__file__).resolve().parent / 'futoi.db'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}
COST = {'SiZ6': 9.7, 'CRZ6': 3.14}
OPTION_PREMIUM = 400.0

def run(symbol, start='2026-09-01'):
    con = sqlite3.connect(DB)
    b = pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache "
        "WHERE symbol=? AND period='5min' AND begin>=? ORDER BY begin", con,
        params=[symbol, start]).reset_index(drop=True)
    tb = pd.read_sql_query("SELECT bar_ts FROM trubin_bars WHERE symbol=? AND bar_ts>=?",
        con, params=[symbol, start]).set_index('bar_ts')
    tb.index = pd.to_datetime(tb.index)
    b['begin'] = pd.to_datetime(b['begin'])
    b = b.merge(tb, left_on='begin', right_index=True, how='left')
    b['day'] = b['begin'].dt.date
    wf = pd.read_sql_query("SELECT bar_ts,side FROM trubin_whale_flow "
        "WHERE symbol=? AND flag=1 AND bar_ts>=?", con, params=[symbol, start])
    dl = pd.read_sql_query("SELECT tradedate,crowd_long,crowd_short FROM trubin_daily "
        "WHERE symbol=? AND tradedate>=?", con, params=[symbol, start])
    con.close()
    idx = {ts: i for i, ts in enumerate(b['begin'])}
    n = len(b)
    crowd = {r.tradedate: ('long' if r.crowd_long else 'short')
             for r in dl.itertuples(index=False) if r.crowd_long or r.crowd_short}
    marks = {}
    for r in wf.itertuples(index=False):
        i = idx.get(pd.Timestamp(r.bar_ts))
        if i is not None:
            marks.setdefault(i, []).append(r.side)
    day_last = {}
    for i in range(n):
        d = str(b.iloc[i]['day'])
        day_last[d] = i
    rows = []
    for i in range(n):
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
        opp = 'long' if side < 0 else 'short'
        xi, kind = None, None
        for j in range(i + 1, min(i + 7, day_last[d] + 1)):
            jm = marks.get(j, [])
            if any(s in (opp, 'yur_' + opp) for s in jm):
                xi, kind = j, 'mark'
                break
        if xi is None:
            xi, kind = day_last[d], 'eod'
        if xi <= i:
            continue
        xi2 = xi
        if xi + 1 < n and str(b.iloc[xi + 1]['day']) != str(b.iloc[xi]['day']):
            xi2 = day_last[str(b.iloc[xi + 1]['day'])]
        entry_px = row['close']
        exit_px = b.iloc[xi]['close']
        entry_ts = row['begin']
        exit_ts = b.iloc[xi]['begin']
        dir_mult = 1 if side > 0 else -1
        linear_pnl = dir_mult * (exit_px - entry_px) * MULT[symbol] - COST[symbol]
        
        # Опцион: экспирация ближайший четверг 18:45
        entry_dt = pd.to_datetime(entry_ts)
        days_to_thu = (3 - entry_dt.weekday()) % 7
        if days_to_thu == 0 and entry_dt.hour >= 18:
            days_to_thu = 7
        exp_date = (entry_dt + pd.Timedelta(days=days_to_thu)).date()
        exp_ts = f"{exp_date} 18:45:00"
        exp_bars = b[pd.to_datetime(b['begin']) == pd.to_datetime(exp_ts)]
        if len(exp_bars) > 0:
            exp_price = exp_bars.iloc[0]['close']
        else:
            exp_price = exit_px  # fallback
        
        # Опционный payoff
        if side > 0:  # long call
            payoff = max(0.0, (exp_price - entry_px) * MULT[symbol])
        else:  # long put
            payoff = max(0.0, (entry_px - exp_price) * MULT[symbol])
        option_pnl = payoff - OPTION_PREMIUM
        
        rows.append({
            'entry': str(entry_ts), 'exit': str(exit_ts), 'side': side,
            'entry_px': entry_px, 'exit_px': exit_px, 'exit_kind': kind,
            'linear_pnl': linear_pnl, 'option_pnl': option_pnl,
            'exp_price': exp_price, 'payoff': payoff
        })
    
    df = pd.DataFrame(rows)
    print(f"\n{'='*78}\n{symbol} · автоматический бэктест принципа\n{'='*78}")
    print(f"Сделок: {len(df)}")
    if len(df) > 0:
        print(f"\nЛинейная стратегия:")
        print(f"  Net P&L: {df['linear_pnl'].sum():.1f} ₽")
        print(f"  Winrate: {100*(df['linear_pnl']>0).mean():.1f}%")
        print(f"  Avg: {df['linear_pnl'].mean():.1f} ₽")
        print(f"\nОпционная стратегия (премия {OPTION_PREMIUM} ₽):")
        print(f"  Net P&L: {df['option_pnl'].sum():.1f} ₽")
        print(f"  Winrate: {100*(df['option_pnl']>0).mean():.1f}%")
        print(f"  Avg: {df['option_pnl'].mean():.1f} ₽")
        print(f"  Средний payoff: {df['payoff'].mean():.1f} ₽")
    return df

if __name__ == '__main__':
    for sym in ('SiZ6', 'CRZ6'):
        df = run(sym)
        df.to_csv(f'principle_{sym.lower()}_fixed.csv', index=False)
    print('\nРезультаты сохранены: principle_siz6_fixed.csv, principle_crz6_fixed.csv')
