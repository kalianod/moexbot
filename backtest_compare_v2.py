#!/usr/bin/env python3
"""
Универсальный скрипт сравнения FIXED и ATR стратегий с учетом спецификации инструмента.
"""
import sqlite3
import pandas as pd
import numpy as np
import sys

# Спецификации инструментов
INSTRUMENTS = {
    'SiZ6': {'point_cost': 1.0, 'commission': 15.0, 'slippage_points': 2.0},
    'SiU6': {'point_cost': 1.0, 'commission': 15.0, 'slippage_points': 2.0},
    'MXZ6': {'point_cost': 1.0, 'commission': 15.0, 'slippage_points': 25.0} # 1 шаг мин. цены
}

def run_backtest(symbol, strategy_type):
    if symbol not in INSTRUMENTS:
        print(f"❌ Неизвестный инструмент: {symbol}")
        return None
        
    spec = INSTRUMENTS[symbol]
    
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

    # Расчет ATR
    if strategy_type == 'ATR':
        prev_close = candles['close'].shift(1)
        tr1 = candles['high'] - candles['low']
        tr2 = (candles['high'] - prev_close).abs()
        tr3 = (candles['low'] - prev_close).abs()
        candles['tr'] = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
        candles['atr'] = candles['tr'].rolling(window=14).mean().fillna(250.0) # Fallback для MXZ6
        sl_mult = 5.0
        trail_mult = 5.0  # trail = 1.0 * SL
    else:
        sl_points = 100.0
        trail_points = 150.0

    squeeze['begin'] = squeeze['bar_ts'] - pd.Timedelta(minutes=5)
    
    trades = []
    open_positions = []
    MAX_POSITIONS = 2

    for i in range(1, len(candles)):
        bar = candles.iloc[i]
        prev_bar = candles.iloc[i-1]
        
        signals = squeeze[squeeze['begin'] == prev_bar['begin']]
        for _, sig in signals.iterrows():
            if len(open_positions) < MAX_POSITIONS:
                direction = sig['direction']
                entry_price = bar['open'] + spec['slippage_points'] if direction == 'LONG' else bar['open'] - spec['slippage_points']
                
                if strategy_type == 'ATR':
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
                    'entry_time': bar['begin'],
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
                exit_price = bar['close'] - spec['slippage_points'] if direction == 'LONG' else bar['close'] + spec['slippage_points']
                exited = True
            else:
                if direction == 'LONG':
                    pos['extremum'] = max(pos['extremum'], bar['high'])
                    new_sl = pos['extremum'] - (pos['trail_distance'] if strategy_type == 'ATR' else trail_points)
                    pos['current_sl'] = max(pos['current_sl'], new_sl)
                    if bar['low'] <= pos['current_sl']:
                        exit_price = pos['current_sl'] - spec['slippage_points']
                        exited = True
                else:
                    pos['extremum'] = min(pos['extremum'], bar['low'])
                    new_sl = pos['extremum'] + (pos['trail_distance'] if strategy_type == 'ATR' else trail_points)
                    pos['current_sl'] = min(pos['current_sl'], new_sl)
                    if bar['high'] >= pos['current_sl']:
                        exit_price = pos['current_sl'] + spec['slippage_points']
                        exited = True

            if exited:
                pnl = (exit_price - pos['entry_price']) * spec['point_cost'] - spec['commission'] if direction == 'LONG' else (pos['entry_price'] - exit_price) * spec['point_cost'] - spec['commission']
                trades.append({'pnl': pnl})
            else:
                still_open.append(pos)
        open_positions = still_open

    if not trades:
        return {'trades': 0, 'wins': 0, 'win_rate': 0.0, 'pnl': 0.0}
    
    total_pnl = sum(t['pnl'] for t in trades)
    wins = sum(1 for t in trades if t['pnl'] > 0)
    return {
        'trades': len(trades),
        'wins': wins,
        'win_rate': (wins / len(trades)) * 100,
        'pnl': total_pnl
    }

if __name__ == "__main__":
    symbol = sys.argv[1] if len(sys.argv) > 1 else 'SiZ6'
    print(f"🔍 Сравнение стратегий для {symbol} (с учетом спецификации: step={INSTRUMENTS[symbol]['slippage_points']} pt)\n")
    
    res_fixed = run_backtest(symbol, 'FIXED')
    res_atr = run_backtest(symbol, 'ATR')
    
    if res_fixed and res_atr:
        print(f"{'Стратегия':<10} | {'Сделок':<8} | {'Побед':<8} | {'Win Rate':<10} | {'Общий PnL (RUB)'}")
        print("-" * 65)
        print(f"{'FIXED':<10} | {res_fixed['trades']:<8} | {res_fixed['wins']:<8} | {res_fixed['win_rate']:<9.1f}% | {res_fixed['pnl']:+.1f}")
        print(f"{'ATR':<10} | {res_atr['trades']:<8} | {res_atr['wins']:<8} | {res_atr['win_rate']:<9.1f}% | {res_atr['pnl']:+.1f}")
    else:
        print(f"❌ Недостаточно данных в базе для символа {symbol}")
