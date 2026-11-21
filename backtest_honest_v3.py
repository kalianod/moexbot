#!/usr/bin/env python3
"""
Честный бэктест v3.
Уровень доступности: Optimistic (сигнал для T доступен в T+5:20, вход по open бара T+1).
Игнорируем first_seen (он недостоверен для истории), используем логику compute_squeeze.py.
Сравниваем 4 стратегии: FIXED, FIXED+ADX, ATRx5, ATRx5+ADX.
"""
import sqlite3
import pandas as pd
import numpy as np
from datetime import timedelta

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

def load_data():
    conn = sqlite3.connect(DB)
    candles = pd.read_sql_query(
        "SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",
        conn, params=(SYMBOL,), parse_dates=['begin'])
    # Берем squeeze_events_seen, но игнорируем first_seen
    signals = pd.read_sql_query(
        "SELECT bar_ts,direction FROM squeeze_events_seen WHERE symbol=? ORDER BY bar_ts",
        conn, params=(SYMBOL,), parse_dates=['bar_ts'])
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

def run_backtest(candles, signals, strategy='FIXED'):
    trades = []
    position = None
    daily_losses = 0
    daily_loss_rub = 0.0
    entry_history = []
    stop_today = False
    current_date = None
    
    # Для быстрого поиска сигналов
    signal_dict = dict(zip(signals['bar_ts'], signals['direction']))
    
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
        
        # === Выходы ===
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
        
        # Сигнал для предыдущего бара
        prev_bar_time = bar_time - timedelta(minutes=5)
        if prev_bar_time not in signal_dict:
            continue
        
        direction = signal_dict[prev_bar_time]
        
        # Фильтр ADX
        if strategy in ['FIXED_ADX', 'ATR_ADX']:
            if pd.isna(prev_bar['adx']) or prev_bar['adx'] < ADX_THRESHOLD:
                continue
        
        # Параметры SL/Trail
        if strategy in ['FIXED', 'FIXED_ADX']:
            sl_dist, trail_dist = FIXED_SL, FIXED_TRAIL
        else:
            atr = prev_bar['atr']
            if pd.isna(atr):
                continue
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

def calc_metrics(trades, label):
    if not trades:
        print(f"\n{label}: нет сделок")
        return
    
    pnls = [t['pnl'] for t in trades]
    total = sum(pnls)
    wins = sum(1 for p in pnls if p > 0)
    losses = len(pnls) - wins
    gross_win = sum(p for p in pnls if p > 0)
    gross_loss = abs(sum(p for p in pnls if p < 0))
    pf = gross_win / gross_loss if gross_loss > 0 else float('inf')
    
    equity = np.cumsum(pnls)
    peak = np.maximum.accumulate(equity)
    dd = peak - equity
    max_dd = dd.max() if len(dd) > 0 else 0
    
    avg_win = gross_win / wins if wins > 0 else 0
    avg_loss = gross_loss / losses if losses > 0 else 0
    
    # Sharpe по дневному PnL
    df_trades = pd.DataFrame(trades)
    df_trades['date'] = pd.to_datetime(df_trades['entry_time']).dt.date
    daily_pnl = df_trades.groupby('date')['pnl'].sum()
    if len(daily_pnl) > 1 and daily_pnl.std() > 0:
        sharpe = (daily_pnl.mean() / daily_pnl.std()) * np.sqrt(252)
    else:
        sharpe = 0.0
    
    # Bootstrap 95% CI для PnL
    boot_pnls = []
    for _ in range(1000):
        sample = np.random.choice(pnls, size=len(pnls), replace=True)
        boot_pnls.append(sample.sum())
    ci_lower = np.percentile(boot_pnls, 2.5)
    ci_upper = np.percentile(boot_pnls, 97.5)
    
    print(f"\n{'='*60}")
    print(f"{label}")
    print(f"{'='*60}")
    print(f"  Сделок:      {len(trades)} (W:{wins} L:{losses})")
    print(f"  Win Rate:    {wins/len(trades)*100:.1f}%")
    print(f"  Общий Пнл:   {total:+.1f} ₽")
    print(f"  Средний Пнл: {total/len(trades):+.2f} ₽")
    print(f"  Avg Win:     {avg_win:+.2f} ₽ | Avg Loss: {-avg_loss:+.2f} ₽ (Ratio: {avg_win/avg_loss if avg_loss>0 else 0:.2f})")
    print(f"  MaxDD:       {max_dd:.1f} ₽")
    print(f"  Profit Factor: {pf:.2f}")
    print(f"  Sharpe (daily): {sharpe:.2f}")
    print(f"  95% CI PnL:  [{ci_lower:+.1f}, {ci_upper:+.1f}] ₽")
    print(f"  Дней торговли: {len(daily_pnl)}")

def main():
    print("Загрузка данных...")
    candles, signals = load_data()
    print(f"Свечей: {len(candles)}, сигналов: {len(signals)}")
    
    print("\nРасчёт индикаторов...")
    candles = compute_indicators(candles)
    
    strategies = [
        ('FIXED', 'FIXED (SL=100, Trail=150)'),
        ('FIXED_ADX', 'FIXED + ADX>20'),
        ('ATR', 'ATRx5.0 (без ADX)'),
        ('ATR_ADX', 'ATRx5.0 + ADX>20')
    ]
    
    for strat_key, strat_name in strategies:
        trades = run_backtest(candles, signals, strat_key)
        calc_metrics(trades, strat_name)

if __name__ == '__main__':
    main()
