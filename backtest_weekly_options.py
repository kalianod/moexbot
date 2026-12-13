#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Backtest: недельные опционы вместо линейного фьючерса.
Модель: премия 400₽, страйк = цена входа (ATM), экспирация ближайший четверг в конце сессии.
Payoff LONG = max(0, (exp_price - strike) * MULT), SHORT = max(0, (strike - exp_price) * MULT).
P&L = payoff - 400. Максимум убытка = -400₽ (ограниченный downside)."""
import pandas as pd, numpy as np
from pathlib import Path
import sqlite3

ROOT = Path(__file__).resolve().parent
trades = pd.read_csv(ROOT / 'replay_user_trades.csv', parse_dates=['entry', 'exit'])
con = sqlite3.connect(ROOT / 'futoi.db')
candles = pd.read_sql_query("""SELECT begin,close FROM candles_cache 
    WHERE symbol='SiZ6' AND period='5min' AND begin >= '2026-09-01' ORDER BY begin""", con)
con.close()
candles['begin'] = pd.to_datetime(candles['begin'])
candles = candles.set_index('begin')

def next_thursday(dt):
    """Ближайший четверг после dt (включая сам день если четверг)."""
    days_ahead = (3 - dt.weekday()) % 7
    if days_ahead == 0 and dt.hour >= 18:  # после 18:00 берём следующий четверг
        days_ahead = 7
    return dt + pd.Timedelta(days=days_ahead)

def end_of_day(dt):
    """Конец торговой сессии (18:45 для SiZ6)."""
    return dt.replace(hour=18, minute=45, second=0, microsecond=0)

PREMIUM = 400
MULT = 1.0
results = []

for idx, t in trades.iterrows():
    entry_ts = t['entry']
    strike = t['entry_px']
    side = t['side']
    expiry_date = next_thursday(entry_ts)
    expiry_ts = end_of_day(expiry_date)
    
    if expiry_ts not in candles.index:
        candles_near = candles.loc[:expiry_ts]
        if len(candles_near) == 0:
            continue
        exp_price = candles_near['close'].iloc[-1]
    else:
        exp_price = candles.loc[expiry_ts, 'close']
    
    if side == 'LONG':
        payoff = max(0, (exp_price - strike) * MULT)
    else:  # SHORT
        payoff = max(0, (strike - exp_price) * MULT)
    
    pnl = payoff - PREMIUM
    results.append({
        'entry': entry_ts,
        'expiry': expiry_ts,
        'side': side,
        'strike': strike,
        'exp_price': exp_price,
        'linear_pnl': t['pnl_rub'],
        'option_payoff': payoff,
        'option_pnl': pnl,
        'days_to_expiry': (expiry_ts - entry_ts).days
    })

df = pd.DataFrame(results)
print(f"Сделок проанализировано: {len(df)}")
print(f"\nЛинейная стратегия:")
print(f"  Net P&L: {df['linear_pnl'].sum():.1f} ₽")
print(f"  Winrate: {100*(df['linear_pnl'] > 0).mean():.1f}%")
print(f"  Max DD: {df['linear_pnl'].cumsum().cummax().sub(df['linear_pnl'].cumsum()).max():.1f} ₽")

print(f"\nОпционная стратегия:")
print(f"  Net P&L: {df['option_pnl'].sum():.1f} ₽")
print(f"  Winrate: {100*(df['option_pnl'] > 0).mean():.1f}%")
print(f"  Max DD: {df['option_pnl'].cumsum().cummax().sub(df['option_pnl'].cumsum()).max():.1f} ₽")
print(f"  Profit factor: {df.loc[df['option_pnl']>0, 'option_pnl'].sum() / abs(df.loc[df['option_pnl']<0, 'option_pnl'].sum()):.2f}")

print(f"\nСравнение:")
better = df[df['option_pnl'] > df['linear_pnl']]
worse = df[df['option_pnl'] < df['linear_pnl']]
print(f"  Опцион лучше линейной: {len(better)} сделок")
print(f"  Опцион хуже линейной: {len(worse)} сделок")
print(f"  Средняя разница: {(df['option_pnl'] - df['linear_pnl']).mean():.1f} ₽")

print(f"\nТоп-5 сделок, где опцион сильно выиграл:")
top5 = df.nlargest(5, 'option_pnl').sub(df['linear_pnl'], axis=0)[['entry', 'side', 'linear_pnl', 'option_pnl', 'days_to_expiry']]
print(top5.to_string())

print(f"\nТоп-5 сделок, где опцион сильно проиграл:")
bot5 = df.nsmallest(5, 'option_pnl').sub(df['linear_pnl'], axis=0)[['entry', 'side', 'linear_pnl', 'option_pnl', 'days_to_expiry']]
print(bot5.to_string())

df.to_csv(ROOT / 'weekly_options_results.csv', index=False)
print(f"\nРезультаты сохранены: weekly_options_results.csv")
