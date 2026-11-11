#!/usr/bin/env python3
"""
Бэктест ТЕКУЩЕЙ стратегии Squeeze (для сравнения с ATR).
Правила: Фиксированный SL = 100 пунктов, Trailing distance = 150 пунктов.
"""
import sqlite3
import pandas as pd
import numpy as np
from datetime import datetime

# --- ПАРАМЕТРЫ ТЕКУЩЕЙ СТРАТЕГИИ ---
SYMBOL = 'SiZ6'
FIXED_SL_POINTS = 100.0
FIXED_TRAIL_POINTS = 150.0
POINT_COST = 1.0
COMMISSION = 15.0
SLIPPAGE = 2.0
MAX_POSITIONS = 2  # Как в валидированной конфигурации

def run_backtest():
    print("🔌 Загрузка исторических данных из futoi.db...")
    conn = sqlite3.connect('/home/kalian/moexbot/futoi.db')
    
    candles = pd.read_sql_query(
        f"SELECT begin, open, high, low, close FROM candles_cache WHERE symbol='{SYMBOL}' AND period='5min' ORDER BY begin",
        conn, parse_dates=['begin']
    )
    squeeze = pd.read_sql_query(
        f"SELECT bar_ts, direction FROM squeeze_events WHERE symbol='{SYMBOL}' ORDER BY bar_ts",
        conn, parse_dates=['bar_ts']
    )
    conn.close()

    if candles.empty:
        print("❌ Нет данных о свечах в базе.")
        return

    # Сигнал бара T привязываем к begin бара T
    squeeze['begin'] = squeeze['bar_ts'] - pd.Timedelta(minutes=5)
    
    trades = []
    open_positions = []

    print(f"🚀 Запуск бэктеста ТЕКУЩЕЙ стратегии на {len(candles)} барах. Правило: SL={FIXED_SL_POINTS}, Trail={FIXED_TRAIL_POINTS}\n")
    print(f"{'ВХОД':<19} | {'ВЫХОД':<19} | {'ТИП':<6} | {'ВХОД':<8} | {'ВЫХОД':<8} | {'SL':<8} | {'PnL':<7} | {'ПРИЧИНА'}")
    print("-" * 105)

    for i in range(1, len(candles)):
        bar = candles.iloc[i]
        prev_bar = candles.iloc[i-1]
        
        # 1. Проверка сигналов для входа
        signals = squeeze[squeeze['begin'] == prev_bar['begin']]
        
        for _, sig in signals.iterrows():
            if len(open_positions) < MAX_POSITIONS:
                direction = sig['direction']
                entry_price = bar['open'] + SLIPPAGE if direction == 'LONG' else bar['open'] - SLIPPAGE
                
                if direction == 'LONG':
                    current_sl = entry_price - FIXED_SL_POINTS
                    extremum = entry_price
                else:
                    current_sl = entry_price + FIXED_SL_POINTS
                    extremum = entry_price
                    
                open_positions.append({
                    'entry_time': bar['begin'],
                    'direction': direction,
                    'entry_price': entry_price,
                    'current_sl': current_sl,
                    'extremum': extremum
                })

        # 2. Управление открытыми позициями
        still_open = []
        is_eod = bar['begin'].hour >= 18 and bar['begin'].minute >= 55 
        
        for pos in open_positions:
            direction = pos['direction']
            exited = False
            reason = ""
            exit_price = 0.0

            if is_eod:
                exit_price = bar['close'] - SLIPPAGE if direction == 'LONG' else bar['close'] + SLIPPAGE
                reason = "EOD"
                exited = True
            else:
                if direction == 'LONG':
                    pos['extremum'] = max(pos['extremum'], bar['high'])
                    new_sl = pos['extremum'] - FIXED_TRAIL_POINTS
                    pos['current_sl'] = max(pos['current_sl'], new_sl)
                    
                    if bar['low'] <= pos['current_sl']:
                        exit_price = pos['current_sl'] - SLIPPAGE
                        reason = "SL"
                        exited = True
                else: # SHORT
                    pos['extremum'] = min(pos['extremum'], bar['low'])
                    new_sl = pos['extremum'] + FIXED_TRAIL_POINTS
                    pos['current_sl'] = min(pos['current_sl'], new_sl)
                    
                    if bar['high'] >= pos['current_sl']:
                        exit_price = pos['current_sl'] + SLIPPAGE
                        reason = "SL"
                        exited = True

            if exited:
                if direction == 'LONG':
                    pnl = (exit_price - pos['entry_price']) * POINT_COST - COMMISSION
                else:
                    pnl = (pos['entry_price'] - exit_price) * POINT_COST - COMMISSION
                
                print(f"{str(pos['entry_time']):<19} | {str(bar['begin']):<19} | {direction:<6} | "
                      f"{pos['entry_price']:<8.1f} | {exit_price:<8.1f} | {pos['current_sl']:<8.1f} | {pnl:<+7.1f} | {reason}")
                trades.append({'entry': pos['entry_time'], 'exit': bar['begin'], 'pnl': pnl, 'reason': reason})
            else:
                still_open.append(pos)
                
        open_positions = still_open

    # Итоги
    print("-" * 105)
    if trades:
        total_pnl = sum(t['pnl'] for t in trades)
        wins = sum(1 for t in trades if t['pnl'] > 0)
        win_rate = (wins / len(trades)) * 100
        print(f"✅ ИТОГО (ФИКС): Сделок: {len(trades)}, Побед: {wins} ({win_rate:.1f}%), Общий PnL: {total_pnl:+.1f} RUB")
    else:
        print("⚠️ Сделок не совершено.")

if __name__ == "__main__":
    run_backtest()
