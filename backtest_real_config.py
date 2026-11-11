#!/usr/bin/env python3
"""
Бэктест для реальной торговли с консервативными параметрами:
- max_concurrent_positions = 1
- max_daily_losses = 2 (дневной kill-switch)
"""
import sqlite3
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

# Спецификация Si
POINT_COST = 1.0
COMMISSION = 15.0
SLIPPAGE_POINTS = 2.0

# НОВАЯ КОНФИГУРАЦИЯ ДЛЯ РЕАЛЬНОЙ ТОРГОВЛИ
MAX_POSITIONS = 1  # Было 2
MAX_DAILY_LOSSES = 2  # Было 4

def run_backtest(symbol, strategy_type, sl_mult=None):
    conn = sqlite3.connect('/home/kalian/moexbot/futoi.db')
    candles = pd.read_sql_query(
        f"SELECT begin, open, high, low, close FROM candles_cache WHERE symbol='{symbol}' AND period='5min' ORDER BY begin",
        conn, parse_dates=['begin']
    )
    squeeze = pd.read_sql_query(
        f"SELECT bar_ts, direction FROM squeeze_events WHERE symbol='{symbol}' ORDER BY bar_ts",
        conn, parse_dates=['bar_ts']
    )
    conn.close()

    if candles.empty:
        return None

    # Расчет ATR если нужно
    if strategy_type == 'ATR' and sl_mult:
        prev_close = candles['close'].shift(1)
        tr1 = candles['high'] - candles['low']
        tr2 = (candles['high'] - prev_close).abs()
        tr3 = (candles['low'] - prev_close).abs()
        candles['tr'] = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
        candles['atr'] = candles['tr'].rolling(window=14).mean().fillna(100.0)
        trail_mult = 1.0
    else:
        sl_points = 100.0
        trail_points = 150.0

    squeeze['begin'] = squeeze['bar_ts'] - pd.Timedelta(minutes=5)
    
    trades = []
    open_positions = []
    daily_losses = 0
    current_date = None
    stop_trading_today = False

    for i in range(1, len(candles)):
        bar = candles.iloc[i]
        prev_bar = candles.iloc[i-1]
        
        # Сброс дневных лимитов
        bar_date = bar['begin'].date()
        if current_date != bar_date:
            current_date = bar_date
            daily_losses = 0
            stop_trading_today = False
        
        # Проверка дневного kill-switch
        if stop_trading_today:
            continue
        
        signals = squeeze[squeeze['begin'] == prev_bar['begin']]
        for _, sig in signals.iterrows():
            # НОВОЕ: только 1 позиция одновременно
            if len(open_positions) >= MAX_POSITIONS:
                continue
            
            direction = sig['direction']
            entry_price = bar['open'] + SLIPPAGE_POINTS if direction == 'LONG' else bar['open'] - SLIPPAGE_POINTS
            
            if strategy_type == 'ATR' and sl_mult:
                atr_val = float(prev_bar['atr'])
                sl_dist = atr_val * sl_mult
                trail_dist = sl_dist * trail_mult
            else:
                sl_dist = sl_points
                trail_dist = trail_points
            
            if direction == 'LONG':
                current_sl = entry_price - sl_dist
                extremum = entry_price
            else:
                current_sl = entry_price + sl_dist
                extremum = entry_price
                
            open_positions.append({
                'direction': direction,
                'entry_price': entry_price,
                'current_sl': current_sl,
                'trail_distance': trail_dist if strategy_type == 'ATR' else None,
                'extremum': extremum
            })

        still_open = []
        is_eod = bar['begin'].hour >= 18 and bar['begin'].minute >= 55 
        
        for pos in open_positions:
            direction = pos['direction']
            exited = False
            exit_price = 0.0

            if is_eod:
                exit_price = bar['close'] - SLIPPAGE_POINTS if direction == 'LONG' else bar['close'] + SLIPPAGE_POINTS
                exited = True
            else:
                if direction == 'LONG':
                    pos['extremum'] = max(pos['extremum'], bar['high'])
                    new_sl = pos['extremum'] - (pos['trail_distance'] if strategy_type == 'ATR' else trail_points)
                    pos['current_sl'] = max(pos['current_sl'], new_sl)
                    if bar['low'] <= pos['current_sl']:
                        exit_price = pos['current_sl'] - SLIPPAGE_POINTS
                        exited = True
                else:
                    pos['extremum'] = min(pos['extremum'], bar['low'])
                    new_sl = pos['extremum'] + (pos['trail_distance'] if strategy_type == 'ATR' else trail_points)
                    pos['current_sl'] = min(pos['current_sl'], new_sl)
                    if bar['high'] >= pos['current_sl']:
                        exit_price = pos['current_sl'] + SLIPPAGE_POINTS
                        exited = True

            if exited:
                pnl = (exit_price - pos['entry_price']) * POINT_COST - COMMISSION if direction == 'LONG' else (pos['entry_price'] - exit_price) * POINT_COST - COMMISSION
                trades.append({'pnl': pnl, 'date': bar_date})
                
                # НОВОЕ: подсчет дневных убытков
                if pnl < 0:
                    daily_losses += 1
                    # НОВОЕ: kill-switch после 2 убытков
                    if daily_losses >= MAX_DAILY_LOSSES:
                        stop_trading_today = True
            else:
                still_open.append(pos)
        open_positions = still_open

    if not trades:
        return {'trades': 0, 'wins': 0, 'win_rate': 0.0, 'pnl': 0.0, 'max_dd': 0.0}
    
    total_pnl = sum(t['pnl'] for t in trades)
    wins = sum(1 for t in trades if t['pnl'] > 0)
    
    # Расчет MaxDD
    equity = 0.0
    peak = 0.0
    max_dd = 0.0
    for t in trades:
        equity += t['pnl']
        if equity > peak:
            peak = equity
        dd = peak - equity
        if dd > max_dd:
            max_dd = dd
    
    return {
        'trades': len(trades),
        'wins': wins,
        'win_rate': (wins / len(trades)) * 100,
        'pnl': total_pnl,
        'max_dd': max_dd
    }

if __name__ == "__main__":
    symbols = ['SiZ6', 'SiU6']
    
    print("🔍 Бэктест для РЕАЛЬНОЙ торговли (max_pos=1, max_daily_losses=2)\n")
    
    for symbol in symbols:
        print(f"\n{'='*70}")
        print(f"📊 {symbol}")
        print(f"{'='*70}")
        print(f"{'Стратегия':<15} | {'Сделок':<8} | {'Побед':<8} | {'Win Rate':<10} | {'PnL':<12} | {'MaxDD'}")
        print("-" * 70)
        
        # FIXED стратегия
        res_fixed = run_backtest(symbol, 'FIXED')
        if res_fixed:
            print(f"{'FIXED':<15} | {res_fixed['trades']:<8} | {res_fixed['wins']:<8} | {res_fixed['win_rate']:<9.1f}% | {res_fixed['pnl']:+<11.1f} | {res_fixed['max_dd']:.1f}")
        
        # ATR стратегия с разными множителями
        for mult in [3.0, 4.0, 5.0]:
            res_atr = run_backtest(symbol, 'ATR', sl_mult=mult)
            if res_atr:
                print(f"{'ATR x'+str(mult):<15} | {res_atr['trades']:<8} | {res_atr['wins']:<8} | {res_atr['win_rate']:<9.1f}% | {res_atr['pnl']:+<11.1f} | {res_atr['max_dd']:.1f}")
    
    print(f"\n{'='*70}")
    print("💡 Вывод: Сравниваем стратегии для выбора оптимальной для live")
