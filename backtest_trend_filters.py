#!/usr/bin/env python3
"""
Тест трендовых фильтров для стратегии ATR 5.0.
Конфигурация: max_pos=1, max_daily_losses=2.
"""
import sqlite3
import pandas as pd
import numpy as np

# Спецификация Si
POINT_COST = 1.0
COMMISSION = 15.0
SLIPPAGE_POINTS = 2.0
MAX_POSITIONS = 1
MAX_DAILY_LOSSES = 2
ATR_MULT = 5.0

def run_backtest(symbol, trend_filter):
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

    # 1. Расчет ATR(14)
    prev_close = candles['close'].shift(1)
    tr1 = candles['high'] - candles['low']
    tr2 = (candles['high'] - prev_close).abs()
    tr3 = (candles['low'] - prev_close).abs()
    candles['tr'] = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    candles['atr'] = candles['tr'].rolling(window=14).mean().fillna(100.0)

    # 2. Расчет трендовых индикаторов
    candles['sma_50'] = candles['close'].rolling(window=50).mean()
    candles['ema_20'] = candles['close'].ewm(span=20, adjust=False).mean()

    squeeze['begin'] = squeeze['bar_ts'] - pd.Timedelta(minutes=5)
    
    trades = []
    open_positions = []
    daily_losses = 0
    current_date = None
    stop_trading_today = False

    for i in range(1, len(candles)):
        bar = candles.iloc[i]
        prev_bar = candles.iloc[i-1]
        
        bar_date = bar['begin'].date()
        if current_date != bar_date:
            current_date = bar_date
            daily_losses = 0
            stop_trading_today = False
        
        if stop_trading_today:
            continue
        
        signals = squeeze[squeeze['begin'] == prev_bar['begin']]
        for _, sig in signals.iterrows():
            if len(open_positions) >= MAX_POSITIONS:
                continue
            
            direction = sig['direction']
            
            # === ПРИМЕНЕНИЕ ТРЕНДОВОГО ФИЛЬТРА ===
            if trend_filter == 'SMA50':
                if pd.isna(prev_bar['sma_50']): continue
                if direction == 'LONG' and prev_bar['close'] <= prev_bar['sma_50']: continue
                if direction == 'SHORT' and prev_bar['close'] >= prev_bar['sma_50']: continue
            elif trend_filter == 'EMA20':
                if pd.isna(prev_bar['ema_20']): continue
                if direction == 'LONG' and prev_bar['close'] <= prev_bar['ema_20']: continue
                if direction == 'SHORT' and prev_bar['close'] >= prev_bar['ema_20']: continue
            # ======================================

            entry_price = bar['open'] + SLIPPAGE_POINTS if direction == 'LONG' else bar['open'] - SLIPPAGE_POINTS
            
            atr_val = float(prev_bar['atr'])
            sl_dist = atr_val * ATR_MULT
            trail_dist = sl_dist * 1.0
            
            current_sl = entry_price - sl_dist if direction == 'LONG' else entry_price + sl_dist
            
            open_positions.append({
                'direction': direction,
                'entry_price': entry_price,
                'current_sl': current_sl,
                'trail_distance': trail_dist,
                'extremum': entry_price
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
                    new_sl = pos['extremum'] - pos['trail_distance']
                    pos['current_sl'] = max(pos['current_sl'], new_sl)
                    if bar['low'] <= pos['current_sl']:
                        exit_price = pos['current_sl'] - SLIPPAGE_POINTS
                        exited = True
                else:
                    pos['extremum'] = min(pos['extremum'], bar['low'])
                    new_sl = pos['extremum'] + pos['trail_distance']
                    pos['current_sl'] = min(pos['current_sl'], new_sl)
                    if bar['high'] >= pos['current_sl']:
                        exit_price = pos['current_sl'] + SLIPPAGE_POINTS
                        exited = True

            if exited:
                pnl = (exit_price - pos['entry_price']) * POINT_COST - COMMISSION if direction == 'LONG' else (pos['entry_price'] - exit_price) * POINT_COST - COMMISSION
                trades.append({'pnl': pnl})
                
                if pnl < 0:
                    daily_losses += 1
                    if daily_losses >= MAX_DAILY_LOSSES:
                        stop_trading_today = True
            else:
                still_open.append(pos)
        open_positions = still_open

    if not trades:
        return {'trades': 0, 'wins': 0, 'win_rate': 0.0, 'pnl': 0.0, 'max_dd': 0.0}
    
    total_pnl = sum(t['pnl'] for t in trades)
    wins = sum(1 for t in trades if t['pnl'] > 0)
    
    equity, peak, max_dd = 0.0, 0.0, 0.0
    for t in trades:
        equity += t['pnl']
        if equity > peak: peak = equity
        dd = peak - equity
        if dd > max_dd: max_dd = dd
    
    return {'trades': len(trades), 'wins': wins, 'win_rate': (wins / len(trades)) * 100, 'pnl': total_pnl, 'max_dd': max_dd}

if __name__ == "__main__":
    symbols = ['SiZ6', 'SiU6']
    filters = ['NONE', 'SMA50', 'EMA20']
    
    print("🔍 Тест трендовых фильтров (ATR 5.0, max_pos=1, max_daily_losses=2)\n")
    
    for symbol in symbols:
        print(f"\n{'='*75}")
        print(f"📊 {symbol}")
        print(f"{'='*75}")
        print(f"{'Фильтр':<10} | {'Сделок':<8} | {'Побед':<8} | {'Win Rate':<10} | {'PnL (RUB)':<12} | {'MaxDD'}")
        print("-" * 75)
        
        for f in filters:
            res = run_backtest(symbol, f)
            if res:
                print(f"{f:<10} | {res['trades']:<8} | {res['wins']:<8} | {res['win_rate']:<9.1f}% | {res['pnl']:+<11.1f} | {res['max_dd']:.1f}")

    print(f"\n💡 Цель: Найти фильтр, который повышает Win Rate и снижает MaxDD, не убивая PnL.")
