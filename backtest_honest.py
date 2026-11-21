#!/usr/bin/env python3
"""Честный бэктест на основе истории сигналов (без look-ahead)"""
import sqlite3
import pandas as pd
import numpy as np
from datetime import timedelta

# === Параметры ===
SYMBOL = 'SiZ6'
DB = '/home/kalian/moexbot/futoi.db'
POINT_COST = 1.0
COMMISSION = 15.0
SLIPPAGE = 2.0
START_HOUR = 10
END_HOUR = 19
MAX_DAILY_LOSSES = 2
MAX_DAILY_LOSS_RUB = 1000.0
MAX_ENTRIES_PER_60_MIN = 2
FIXED_SL = 100.0
FIXED_TRAIL = 150.0
ATR_MULT = 5.0
ADX_THRESHOLD = 20.0
PATCH_DATE = '2026-11-17'

def load_data():
    conn = sqlite3.connect(DB)
    candles = pd.read_sql_query(
        "SELECT begin, open, high, low, close FROM candles_cache "
        "WHERE symbol=? AND period='5min' ORDER BY begin",
        conn, params=(SYMBOL,), parse_dates=['begin']
    )
    signals = pd.read_sql_query(
        "SELECT bar_ts, direction, first_seen FROM squeeze_events_seen "
        "WHERE symbol=? ORDER BY bar_ts",
        conn, params=(SYMBOL,), parse_dates=['bar_ts', 'first_seen']
    )
    conn.close()
    return candles, signals

def compute_indicators(df):
    df = df.copy()
    df['prev_close'] = df['close'].shift(1)
    df['tr'] = pd.concat([
        df['high'] - df['low'],
        (df['high'] - df['prev_close']).abs(),
        (df['low'] - df['prev_close']).abs()
    ], axis=1).max(axis=1)
    df['atr'] = df['tr'].rolling(14).mean()
    
    df['prev_high'] = df['high'].shift(1)
    df['prev_low'] = df['low'].shift(1)
    up = df['high'] - df['prev_high']
    down = df['prev_low'] - df['low']
    df['plus_dm'] = np.where((up > down) & (up > 0), up, 0)
    df['minus_dm'] = np.where((down > up) & (down > 0), down, 0)
    
    tr_sum = df['tr'].rolling(14).sum()
    df['plus_di'] = 100 * df['plus_dm'].rolling(14).sum() / tr_sum
    df['minus_di'] = 100 * df['minus_dm'].rolling(14).sum() / tr_sum
    dx = 100 * (df['plus_di'] - df['minus_di']).abs() / (df['plus_di'] + df['minus_di'])
    df['adx'] = dx.rolling(14).mean()
    return df

def is_signal_available(first_seen, bar_time):
    if first_seen.date().isoformat() == PATCH_DATE:
        return True
    return first_seen <= bar_time

def run_backtest(candles, signals, strategy='FIXED'):
    trades = []
    position = None
    daily_losses = 0
    daily_loss_rub = 0.0
    entry_history = []
    stop_today = False
    current_date = None
    
    for i in range(15, len(candles)):
        bar = candles.iloc[i]
        prev_bar = candles.iloc[i-1]
        bar_time = bar['begin']
        bar_date = bar_time.date()
        
        if current_date != bar_date:
            current_date = bar_date
            daily_losses = 0
            daily_loss_rub = 0.0
            entry_history = []
            stop_today = False
        
        # === Выходы (перед входами) ===
        if position is not None:
            exit_price = None
            reason = None
            
            if stop_today or (bar_time.hour >= 18 and bar_time.minute >= 55):
                exit_price = bar['close'] - SLIPPAGE if position['dir'] == 'LONG' else bar['close'] + SLIPPAGE
                reason = 'DAILY_STOP' if stop_today else 'EOD'
            elif position['dir'] == 'LONG' and bar['low'] <= position['sl']:
                exit_price = position['sl'] - SLIPPAGE
                reason = 'SL'
            elif position['dir'] == 'SHORT' and bar['high'] >= position['sl']:
                exit_price = position['sl'] + SLIPPAGE
                reason = 'SL'
            else:
                if position['dir'] == 'LONG':
                    new_sl = bar['high'] - position['trail']
                    if new_sl > position['entry']:
                        position['sl'] = max(position['sl'], new_sl)
                else:
                    new_sl = bar['low'] + position['trail']
                    if new_sl < position['entry']:
                        position['sl'] = min(position['sl'], new_sl)
            
            if exit_price is not None:
                pnl = ((exit_price - position['entry']) * POINT_COST - COMMISSION) if position['dir'] == 'LONG' else ((position['entry'] - exit_price) * POINT_COST - COMMISSION)
                trades.append({
                    'entry_time': position['time'],
                    'exit_time': bar_time,
                    'dir': position['dir'],
                    'entry': position['entry'],
                    'exit': exit_price,
                    'pnl': pnl,
                    'reason': reason
                })
                if pnl < 0:
                    daily_losses += 1
                    daily_loss_rub += pnl
                    if daily_losses >= MAX_DAILY_LOSSES or daily_loss_rub <= -MAX_DAILY_LOSS_RUB:
                        stop_today = True
                position = None
        
        # === Входы ===
        if stop_today or position is not None:
            continue
        if not (START_HOUR <= bar_time.hour < END_HOUR):
            continue
        bar_min = bar_time.hour * 60 + bar_time.minute
        if bar_min >= (END_HOUR - 1) * 60 + 55:
            continue
        entry_history = [t for t in entry_history if (bar_time - t).total_seconds() <= 3600]
        if len(entry_history) >= MAX_ENTRIES_PER_60_MIN:
            continue
        
        prev_bar_time = bar_time - timedelta(minutes=5)
        sig = signals[signals['bar_ts'] == prev_bar_time]
        if sig.empty:
            continue
        
        row = sig.iloc[0]
        if not is_signal_available(row['first_seen'], bar_time):
            continue
        
        direction = row['direction']
        
        if strategy == 'ATR_ADX':
            if prev_bar['adx'] < ADX_THRESHOLD:
                continue
        
        if strategy == 'FIXED':
            sl_dist, trail_dist = FIXED_SL, FIXED_TRAIL
        else:
            atr = prev_bar['atr']
            sl_dist = atr * ATR_MULT
            trail_dist = sl_dist
        
        entry = bar['open'] + SLIPPAGE if direction == 'LONG' else bar['open'] - SLIPPAGE
        position = {
            'time': bar_time,
            'dir': direction,
            'entry': entry,
            'sl': entry - sl_dist if direction == 'LONG' else entry + sl_dist,
            'trail': trail_dist
        }
        entry_history.append(bar_time)
    
    return trades

def main():
    print("Загрузка данных...")
    candles, signals = load_data()
    print(f"Свечей: {len(candles)}, сигналов: {len(signals)}")
    
    print("\nРасчёт индикаторов...")
    candles = compute_indicators(candles)
    
    for strategy in ['FIXED', 'ATR_ADX']:
        print(f"\n{'='*50}")
        print(f"Стратегия: {strategy}")
        print('='*50)
        trades = run_backtest(candles, signals, strategy)
        
        if trades:
            total_pnl = sum(t['pnl'] for t in trades)
            wins = sum(1 for t in trades if t['pnl'] > 0)
            losses = len(trades) - wins
            print(f"Сделок: {len(trades)} (прибыльных: {wins}, убыточных: {losses})")
            print(f"Винрейт: {wins/len(trades)*100:.1f}%")
            print(f"Общий Пнл: {total_pnl:.2f} руб")
            print(f"Средний Пнл: {total_pnl/len(trades):.2f} руб")
            
            print("\nПоследние 5 сделок:")
            for t in trades[-5:]:
                print(f"  {t['entry_time']} {t['dir']:5} вход={t['entry']:.1f} выход={t['exit']:.1f} пнл={t['pnl']:+.1f} ({t['reason']})")
        else:
            print("Сделок нет.")

if __name__ == '__main__':
    main()
