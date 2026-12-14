#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Бэктест формальной стратегии ТРУБИНА.
ВХОД: метка юрика ≤12 баров + против толпы + толпа закрывает счета.
ВЫХОД: толпа открывает в наше направление OR большой OTC OR противоположная метка ≤6 баров."""
import sqlite3
import pandas as pd
from pathlib import Path

DB = Path(__file__).resolve().parent / 'futoi.db'

def run_backtest(symbol, start='2026-09-01'):
    con = sqlite3.connect(DB)
    b = pd.read_sql_query(f"""SELECT begin,open,high,low,close,volume 
        FROM candles_cache WHERE symbol='{symbol}' AND period='5min' AND begin>=? 
        ORDER BY begin""", con, params=[start]).reset_index(drop=True)
    tb = pd.read_sql_query(f"""SELECT bar_ts,d_fiz_long,d_fiz_short,d_fiz_long_num,d_fiz_short_num,d_yur_long,d_yur_short,d_oi 
        FROM trubin_bars WHERE symbol='{symbol}' AND bar_ts>=?""", con, params=[start]).set_index('bar_ts')
    tb.index = pd.to_datetime(tb.index)
    wf = pd.read_sql_query(f"""SELECT bar_ts,side,d_cnt 
        FROM trubin_whale_flow WHERE symbol='{symbol}' AND flag=1 AND bar_ts>=?""", con, params=[start])
    dl = pd.read_sql_query(f"""SELECT tradedate,crowd_long,crowd_short 
        FROM trubin_daily WHERE symbol='{symbol}' AND tradedate>=?""", con, params=[start])
    con.close()
    
    b['begin'] = pd.to_datetime(b['begin'])
    b = b.merge(tb, left_on='begin', right_index=True, how='left').fillna(0)
    b['day'] = b['begin'].dt.date
    
    crowd = {r.tradedate: ('long' if r.crowd_long else 'short') 
             for r in dl.itertuples(index=False) if r.crowd_long or r.crowd_short}
    
    marks_by_i = {}
    for r in wf.itertuples(index=False):
        idx = b[b['begin'] == pd.Timestamp(r.bar_ts)].index
        if len(idx) > 0:
            i = idx[0]
            marks_by_i.setdefault(i, []).append(r.side)
    
    trades = []
    position = None
    
    for i in range(len(b)):
        row = b.iloc[i]
        d = str(row['day'])
        cs = crowd.get(d)
        ms = marks_by_i.get(i, [])
        
        if position is not None:
            # Удерживаем позицию
            opp = 'long' if position['side'] == 'SHORT' else 'short'
            exit_i = None
            exit_kind = None
            
            # Проверка 1: противоположная метка юрика ≤6 баров
            for j in range(position['i'] + 1, min(i + 1, position['i'] + 7)):
                jm = marks_by_i.get(j, [])
                if any(s in (opp, 'yur_' + opp) for s in jm):
                    exit_i = j
                    exit_kind = 'opposite_mark'
                    break
            
            # Проверка 2: толпа начала открывать в наше направление
            if exit_i is None and i > position['i']:
                prev_accounts = b.iloc[i-1][f'd_fiz_{position["side"].lower()}_num']
                curr_accounts = row[f'd_fiz_{position["side"].lower()}_num']
                if curr_accounts > prev_accounts * 1.05:  # рост 5%
                    exit_i = i
                    exit_kind = 'crowd_opens'
            
            # Проверка 3: большой OTC
            if exit_i is None:
                oi_change = abs(row['d_oi'])
                volume = row['volume']
                if volume > 0 and oi_change / volume > 2.0 and oi_change > 10000:
                    exit_i = i
                    exit_kind = 'otc'
            
            if exit_i is not None:
                entry_px = position['px']
                exit_px = b.iloc[exit_i]['close']
                side_mult = 1 if position['side'] == 'LONG' else -1
                pnl = side_mult * (exit_px - entry_px) - 9.7  # комиссии
                
                trades.append({
                    'entry': str(b.iloc[position['i']]['begin']),
                    'exit': str(b.iloc[exit_i]['begin']),
                    'side': position['side'],
                    'entry_px': entry_px,
                    'exit_px': exit_px,
                    'pnl_rub': round(pnl, 1),
                    'exit_kind': exit_kind,
                    'hold_bars': exit_i - position['i']
                })
                position = None
        
        else:
            # Ищем сигнал входа
            if cs is None or not ms:
                continue
            
            # Метка юрика ≤12 баров назад
            recent_marks = []
            for j in range(max(0, i - 12), i + 1):
                recent_marks.extend(marks_by_i.get(j, []))
            
            if not recent_marks:
                continue
            
            # Проверка направления против толпы
            side = None
            if cs == 'long' and any(s in ('short', 'yur_short') for s in recent_marks):
                side = 'SHORT'
            elif cs == 'short' and any(s in ('long', 'yur_long') for s in recent_marks):
                side = 'LONG'
            
            if side is None:
                continue
            
            # Проверка: толпа закрывает счета (количество снижается)
            if i > 0:
                prev_accounts = b.iloc[i-1][f'd_fiz_{side.lower()}_num']
                curr_accounts = row[f'd_fiz_{side.lower()}_num']
                if curr_accounts < prev_accounts * 0.95:  # снижение 5%
                    position = {'i': i, 'px': row['close'], 'side': side}
    
    # Закрыть открытую позицию в конце
    if position is not None:
        entry_px = position['px']
        exit_px = b.iloc[-1]['close']
        side_mult = 1 if position['side'] == 'LONG' else -1
        pnl = side_mult * (exit_px - entry_px) - 9.7
        trades.append({
            'entry': str(b.iloc[position['i']]['begin']),
            'exit': str(b.iloc[-1]['begin']),
            'side': position['side'],
            'entry_px': entry_px,
            'exit_px': exit_px,
            'pnl_rub': round(pnl, 1),
            'exit_kind': 'end',
            'hold_bars': len(b) - 1 - position['i']
        })
    
    return pd.DataFrame(trades)

if __name__ == '__main__':
    print("="*78)
    print("БЭКТЕСТ ФОРМАЛЬНОЙ СТРАТЕГИИ ТРУБИНА")
    print("ВХОД: метка юрика ≤12 баров + против толпы + толпа закрывает")
    print("ВЫХОД: толпа открывает OR OTC OR противоположная метка")
    print("="*78)
    
    for symbol in ['SiZ6', 'CRZ6']:
        df = run_backtest(symbol)
        print(f"\n{'='*78}\n{symbol}\n{'='*78}")
        print(f"Сделок: {len(df)}")
        if len(df) > 0:
            print(f"Net P&L: {df['pnl_rub'].sum():.1f} ₽")
            print(f"Winrate: {100*(df['pnl_rub']>0).mean():.1f}%")
            print(f"Средняя: {df['pnl_rub'].mean():.1f} ₽")
            print(f"\nПо типу выхода:")
            print(df.groupby('exit_kind').agg(
                n=('pnl_rub', 'count'),
                net=('pnl_rub', 'sum'),
                wr=('pnl_rub', lambda x: 100*(x>0).mean())
            ).round(1).to_string())
            print(f"\nТоп-5 лучших:")
            print(df.nlargest(5, 'pnl_rub')[['entry','exit','side','pnl_rub','exit_kind']].to_string(index=False))
            print(f"\nТоп-5 худших:")
            print(df.nsmallest(5, 'pnl_rub')[['entry','exit','side','pnl_rub','exit_kind']].to_string(index=False))
        
        df.to_csv(f'formal_{symbol.lower()}.csv', index=False)
    
    print(f"\n{'='*78}")
    print("Результаты: formal_siz6.csv, formal_crz6.csv")
