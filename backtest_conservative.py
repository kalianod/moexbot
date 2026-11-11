#!/usr/bin/env python3
"""
Бэктест консервативной стратегии для реальной торговли:
- FIXED логики (SL=100, Trail=150)
- max_concurrent_positions = 1
- max_daily_losses = 2
"""
import sqlite3
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

# Параметры консервативной стратегии
CONFIG = {
    'sl_points': 100.0,
    'trail_points': 150.0,
    'max_concurrent_positions': 1,
    'max_daily_losses': 2,
    'max_entries_per_60_min': 2,
    'commission': 15.0,
    'slippage_points': 2.0,
    'point_cost': 1.0
}

def run_backtest(symbol):
    print(f"\n{'='*80}")
    print(f"🔍 Тестирование {symbol} с консервативными параметрами")
    print(f"{'='*80}\n")
    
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
        print(f"❌ Нет данных для {symbol}")
        return None

    squeeze['begin'] = squeeze['bar_ts'] - pd.Timedelta(minutes=5)
    
    trades = []
    open_positions = []
    entry_history = []
    
    daily_losses = 0
    current_date = None
    stop_trading_today = False
    
    total_trades = 0
    winning_trades = 0
    losing_trades = 0
    total_pnl = 0.0
    max_dd = 0.0
    peak_equity = 0.0
    equity = 0.0
    
    for i in range(1, len(candles)):
        bar = candles.iloc[i]
        prev_bar = candles.iloc[i-1]
        
        # Сброс дневных лимитов
        bar_date = bar['begin'].date()
        if current_date != bar_date:
            current_date = bar_date
            daily_losses = 0
            stop_trading_today = False
        
        # Проверка дневного лимита убытков
        if daily_losses >= CONFIG['max_daily_losses']:
            stop_trading_today = True
        
        # Проверка сигналов для входа
        if not stop_trading_today and len(open_positions) < CONFIG['max_concurrent_positions']:
            signals = squeeze[squeeze['begin'] == prev_bar['begin']]
            
            for _, sig in signals.iterrows():
                # Проверка лимита входов за 60 минут
                current_ts = bar['begin'].timestamp()
                entry_history = [t for t in entry_history if current_ts - t <= 3600]
                
                if len(entry_history) < CONFIG['max_entries_per_60_min']:
                    direction = sig['direction']
                    entry_price = bar['open'] + CONFIG['slippage_points'] if direction == 'LONG' else bar['open'] - CONFIG['slippage_points']
                    
                    if direction == 'LONG':
                        current_sl = entry_price - CONFIG['sl_points']
                        extremum = entry_price
                    else:
                        current_sl = entry_price + CONFIG['sl_points']
                        extremum = entry_price
                        
                    open_positions.append({
                        'entry_time': bar['begin'],
                        'direction': direction,
                        'entry_price': entry_price,
                        'current_sl': current_sl,
                        'extremum': extremum
                    })
                    
                    entry_history.append(current_ts)
                    break  # Только 1 позиция

        # Управление открытыми позициями
        still_open = []
        is_eod = bar['begin'].hour >= 18 and bar['begin'].minute >= 55 
        
        for pos in open_positions:
            direction = pos['direction']
            exited = False
            exit_price = 0.0
            reason = ""

            if is_eod:
                exit_price = bar['close'] - CONFIG['slippage_points'] if direction == 'LONG' else bar['close'] + CONFIG['slippage_points']
                reason = "EOD"
                exited = True
            else:
                if direction == 'LONG':
                    pos['extremum'] = max(pos['extremum'], bar['high'])
                    new_sl = pos['extremum'] - CONFIG['trail_points']
                    if new_sl > pos['entry_price']:
                        pos['current_sl'] = max(pos['current_sl'], new_sl)
                    
                    if bar['low'] <= pos['current_sl']:
                        exit_price = pos['current_sl'] - CONFIG['slippage_points']
                        reason = "SL"
                        exited = True
                else:
                    pos['extremum'] = min(pos['extremum'], bar['low'])
                    new_sl = pos['extremum'] + CONFIG['trail_points']
                    if new_sl < pos['entry_price']:
                        pos['current_sl'] = min(pos['current_sl'], new_sl)
                    
                    if bar['high'] >= pos['current_sl']:
                        exit_price = pos['current_sl'] + CONFIG['slippage_points']
                        reason = "SL"
                        exited = True

            if exited:
                total_trades += 1
                pnl = (exit_price - pos['entry_price']) * CONFIG['point_cost'] - CONFIG['commission'] if direction == 'LONG' else (pos['entry_price'] - exit_price) * CONFIG['point_cost'] - CONFIG['commission']
                
                trades.append({
                    'entry_time': pos['entry_time'],
                    'exit_time': bar['begin'],
                    'direction': direction,
                    'entry_price': pos['entry_price'],
                    'exit_price': exit_price,
                    'pnl': pnl,
                    'reason': reason
                })
                
                if pnl > 0:
                    winning_trades += 1
                else:
                    losing_trades += 1
                    daily_losses += 1
                
                total_pnl += pnl
                equity += pnl
                if equity > peak_equity:
                    peak_equity = equity
                dd = peak_equity - equity
                if dd > max_dd:
                    max_dd = dd
            else:
                still_open.append(pos)
                
        open_positions = still_open

    # Вывод результатов
    win_rate = (winning_trades / total_trades * 100) if total_trades > 0 else 0
    
    print(f"📊 РЕЗУЛЬТАТЫ ДЛЯ {symbol}")
    print(f"{'-'*80}")
    print(f"Всего сделок:              {total_trades}")
    print(f"Прибыльных:               {winning_trades} ({win_rate:.1f}%)")
    print(f"Убыточных:                {losing_trades} ({100-win_rate:.1f}%)")
    print(f"Общий PnL:                {total_pnl:+.2f} RUB")
    print(f"Максимальная просадка:    {max_dd:.2f} RUB")
    print(f"Средний выигрыш:          {total_pnl/winning_trades:+.2f} RUB" if winning_trades > 0 else "Средний выигрыш:          N/A")
    print(f"Средний проигрыш:         {total_pnl/losing_trades:+.2f} RUB" if losing_trades > 0 else "Средний проигрыш:         N/A")
    
    if winning_trades > 0 and losing_trades > 0:
        avg_win = total_pnl / winning_trades
        avg_loss = abs(total_pnl / losing_trades)
        profit_factor = avg_win / avg_loss if avg_loss > 0 else 0
        print(f"Profit Factor:            {profit_factor:.2f}")
    
    print(f"{'='*80}\n")
    
    return {
        'symbol': symbol,
        'total_trades': total_trades,
        'winning_trades': winning_trades,
        'losing_trades': losing_trades,
        'win_rate': win_rate,
        'total_pnl': total_pnl,
        'max_dd': max_dd
    }

if __name__ == "__main__":
    print("\n" + "="*80)
    print("🚀 КОНСЕРВАТИВНАЯ СТРАТЕГИЯ ДЛЯ РЕАЛЬНОЙ ТОРГОВЛИ")
    print("="*80)
    print(f"\nПараметры:")
    print(f"  - Логика: FIXED (SL={CONFIG['sl_points']}, Trail={CONFIG['trail_points']})")
    print(f"  - Макс. одновременных позиций: {CONFIG['max_concurrent_positions']}")
    print(f"  - Макс. убытков в день: {CONFIG['max_daily_losses']}")
    print(f"  - Комиссия: {CONFIG['commission']} RUB")
    print(f"  - Проскальзывание: {CONFIG['slippage_points']} пунктов")
    
    results = {}
    
    # Тест на SiZ6
    results['SiZ6'] = run_backtest('SiZ6')
    
    # Тест на SiU6
    results['SiU6'] = run_backtest('SiU6')
    
    # Итоговая сводка
    print("\n" + "="*80)
    print("📈 ИТОГОВАЯ СВОДКА")
    print("="*80)
    print(f"\n{'Инструмент':<15} {'Сделок':<10} {'Win Rate':<12} {'PnL (RUB)':<15} {'MaxDD (RUB)':<15}")
    print("-"*80)
    
    total_pnl_all = 0
    total_trades_all = 0
    total_wins_all = 0
    
    for symbol, res in results.items():
        if res:
            print(f"{symbol:<15} {res['total_trades']:<10} {res['win_rate']:<11.1f}% {res['total_pnl']:<+14.2f} {res['max_dd']:<14.2f}")
            total_pnl_all += res['total_pnl']
            total_trades_all += res['total_trades']
            total_wins_all += res['winning_trades']
    
    print("-"*80)
    overall_win_rate = (total_wins_all / total_trades_all * 100) if total_trades_all > 0 else 0
    print(f"{'ИТОГО':<15} {total_trades_all:<10} {overall_win_rate:<11.1f}% {total_pnl_all:<+14.2f}")
    print("="*80 + "\n")

