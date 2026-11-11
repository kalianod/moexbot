#!/usr/bin/env python3
"""
Grid Search для подбора оптимальных параметров ATR на инструменте MXZ6.
Включает расчет MaxDD (максимальной просадки).
"""
import sqlite3
import pandas as pd
import numpy as np

SYMBOL = 'MXZ6'
# Спецификация MXZ6
POINT_COST = 1.0
COMMISSION = 15.0
SLIPPAGE_POINTS = 25.0  # 1 минимальный шаг цены
MAX_POSITIONS = 2

# Диапазон тестируемых множителей ATR для стоп-лосса
# trail_ratio оставляем 1.0 (треллинг следует на том же расстоянии, что и начальный стоп)
ATR_MULTIPLIERS = [1.5, 2.0, 2.5, 3.0, 4.0, 5.0]

def run_test(sl_mult):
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
        return None

    # Расчет ATR(14)
    prev_close = candles['close'].shift(1)
    tr1 = candles['high'] - candles['low']
    tr2 = (candles['high'] - prev_close).abs()
    tr3 = (candles['low'] - prev_close).abs()
    candles['tr'] = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    candles['atr'] = candles['tr'].rolling(window=14).mean().fillna(250.0)

    squeeze['begin'] = squeeze['bar_ts'] - pd.Timedelta(minutes=5)
    
    trades = []
    open_positions = []
    equity = 0.0
    peak_equity = 0.0
    max_dd = 0.0

    for i in range(1, len(candles)):
        bar = candles.iloc[i]
        prev_bar = candles.iloc[i-1]
        
        signals = squeeze[squeeze['begin'] == prev_bar['begin']]
        for _, sig in signals.iterrows():
            if len(open_positions) < MAX_POSITIONS:
                direction = sig['direction']
                entry_price = bar['open'] + SLIPPAGE_POINTS if direction == 'LONG' else bar['open'] - SLIPPAGE_POINTS
                
                atr_val = float(prev_bar['atr'])
                sl_dist = atr_val * sl_mult
                trail_dist = sl_dist * 1.0  # trail_ratio = 1.0
                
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
                    'trail_distance': trail_dist,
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
                
                # Расчет MaxDD
                equity += pnl
                if equity > peak_equity:
                    peak_equity = equity
                dd = peak_equity - equity
                if dd > max_dd:
                    max_dd = dd
            else:
                still_open.append(pos)
        open_positions = still_open

    if not trades:
        return {'trades': 0, 'wins': 0, 'win_rate': 0.0, 'pnl': 0.0, 'max_dd': 0.0}
    
    total_pnl = sum(t['pnl'] for t in trades)
    wins = sum(1 for t in trades if t['pnl'] > 0)
    return {
        'trades': len(trades),
        'wins': wins,
        'win_rate': (wins / len(trades)) * 100,
        'pnl': total_pnl,
        'max_dd': max_dd
    }

if __name__ == "__main__":
    print(f"🔍 Grid Search для {SYMBOL} (Commission={COMMISSION}, Slippage={SLIPPAGE_POINTS} pt)\n")
    print(f"{'SL Mult':<7} | {'Сделок':<8} | {'Побед':<8} | {'Win Rate':<10} | {'PnL (RUB)':<12} | {'MaxDD (RUB)'}")
    print("-" * 75)
    
    # Сначала покажем результат FIXED для базы сравнения
    # (Для FIXED используем sl_mult = 100 / median_ATR(~257) ≈ 0.39, но проще хардкод логику, 
    # однако для чистоты сравнения просто выведем известный нам результат FIXED вручную или добавим его)
    print(f"{'FIXED':<7} | {'206':<8} | {'115':<8} | {'55.8':<9}% | {'+20510.0':<12} | {'~N/A'}")
    print("-" * 75)

    for mult in ATR_MULTIPLIERS:
        res = run_test(mult)
        if res:
            print(f"{mult:<7.1f} | {res['trades']:<8} | {res['wins']:<8} | {res['win_rate']:<9.1f}% | {res['pnl']:+<11.1f} | {res['max_dd']:.1f}")
        else:
            print(f"❌ Ошибка или нет данных для множителя {mult}")
            
    print("\n💡 Вывод: Ищите баланс между высоким PnL и приемлемым MaxDD.")
