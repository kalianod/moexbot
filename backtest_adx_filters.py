#!/usr/bin/env python3
"""
Тест фильтров: NONE, SMA50, ADX>20, ADX>25
Конфигурация: ATR 5.0, max_pos=1, max_daily_losses=2.
"""
import sqlite3
import pandas as pd
import numpy as np

POINT_COST = 1.0
COMMISSION = 15.0
SLIPPAGE_POINTS = 2.0
MAX_POSITIONS = 1
MAX_DAILY_LOSSES = 2
ATR_MULT = 5.0

def calculate_adx(df, period=14):
    df = df.copy()
    df['high_low'] = df['high'] - df['low']
    df['high_close'] = (df['high'] - df['close'].shift(1)).abs()
    df['low_close'] = (df['low'] - df['close'].shift(1)).abs()
    df['tr'] = df[['high_low', 'high_close', 'low_close']].max(axis=1)
    
    df['plus_dm'] = np.where((df['high'] - df['high'].shift(1)) > (df['low'].shift(1) - df['low']),
                             np.maximum(df['high'] - df['high'].shift(1), 0), 0)
    df['minus_dm'] = np.where((df['low'].shift(1) - df['low']) > (df['high'] - df['high'].shift(1)),
                              np.maximum(df['low'].shift(1) - df['low'], 0), 0)
    
    # Упрощенное сглаживание Уайлдера через rolling sum для скорости
    df['tr_smooth'] = df['tr'].rolling(window=period).sum()
    df['plus_dm_smooth'] = df['plus_dm'].rolling(window=period).sum()
    df['minus_dm_smooth'] = df['minus_dm'].rolling(window=period).sum()
    
    df['plus_di'] = 100 * (df['plus_dm_smooth'] / df['tr_smooth'])
    df['minus_di'] = 100 * (df['minus_dm_smooth'] / df['tr_smooth'])
    
    df['dx'] = 100 * (df['plus_di'] - df['minus_di']).abs() / (df['plus_di'] + df['minus_di'])
    df['adx'] = df['dx'].rolling(window=period).mean()
    return df

def run_backtest(symbol, filter_type):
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

    # 1. Расчет ATR
    prev_close = candles['close'].shift(1)
    tr1 = candles['high'] - candles['low']
    tr2 = (candles['high'] - prev_close).abs()
    tr3 = (candles['low'] - prev_close).abs()
    candles['tr'] = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    candles['atr'] = candles['tr'].rolling(window=14).mean().fillna(100.0)

    # 2. Расчет индикаторов
    candles['sma_50'] = candles['close'].rolling(window=50).mean()
    candles = calculate_adx(candles, 14)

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
            
            # === ПРИМЕНЕНИЕ ФИЛЬТРОВ ===
            if filter_type == 'SMA50':
                if pd.isna(prev_bar['sma_50']): continue
                if direction == 'LONG' and prev_bar['close'] <= prev_bar['sma_50']: continue
                if direction == 'SHORT' and prev_bar['close'] >= prev_bar['sma_50']: continue
                
            elif filter_type == 'ADX20':
                if pd.isna(prev_bar['adx']) or prev_bar['adx'] < 20.0: continue
                
            elif filter_type == 'ADX25':
                if pd.isna(prev_bar['adx']) or prev_bar['adx'] < 25.0: continue
            # ============================

            entry_price = bar['open'] + SLIPPAGE_POINTS if direction == 'LONG' else bar['open'] - SLIPPAGE_POINTS
            atr_val = float(prev_bar['atr'])
            sl_dist = atr_val * ATR_MULT
            trail_dist = sl_dist * 1.0
            current_sl = entry_price - sl_dist if direction == 'LONG' else entry_price + sl_dist
            
            open_positions.append({
                'direction': direction, 'entry_price': entry_price, 'current_sl': current_sl,
                'trail_distance': trail_dist, 'extremum': entry_price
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
                    pos['current_sl'] = max(pos['current_sl'], pos['extremum'] - pos['trail_distance'])
                    if bar['low'] <= pos['current_sl']:
                        exit_price = pos['current_sl'] - SLIPPAGE_POINTS
                        exited = True
                else:
                    pos['extremum'] = min(pos['extremum'], bar['low'])
                    pos['current_sl'] = min(pos['current_sl'], pos['extremum'] + pos['trail_distance'])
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
    filters = ['NONE', 'SMA50', 'ADX20', 'ADX25']
    
    print("🔍 Тест фильтров: NONE, SMA50, ADX>20, ADX>25 (ATR 5.0, max_pos=1, max_daily_losses=2)\n")
    
    for symbol in symbols:
        print(f"\n{'='*80}")
        print(f"📊 {symbol}")
        print(f"{'='*80}")
        print(f"{'Фильтр':<10} | {'Сделок':<8} | {'Побед':<8} | {'Win Rate':<10} | {'PnL (RUB)':<12} | {'MaxDD'}")
        print("-" * 80)
        
        for f in filters:
            res = run_backtest(symbol, f)
            if res:
                print(f"{f:<10} | {res['trades']:<8} | {res['wins']:<8} | {res['win_rate']:<9.1f}% | {res['pnl']:+<11.1f} | {res['max_dd']:.1f}")

    print(f"\n💡 Цель: Найти фильтр, который спасает SiU6 от просадки, сохраняя доходность SiZ6.")
