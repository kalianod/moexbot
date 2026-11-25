#!/usr/bin/env python3
"""parity_check.py — сверка расчётов бота и бэктест-движка на одинаковых данных.
Свечи из backtest_2026.db на дату TARGET, время заморожено.
Сеть отключена, Telegram не вызывается, состояние НЕ пишется, сигналы НЕ генерируются.
"""
import os, json, sqlite3
os.environ['SECTORS_CONFIG_FILE'] = 'sectors_config_hybrid.json'
from datetime import datetime
import pandas as pd
import moexmomentumbot_sectors as M
import backtest_engine as E

TARGET = '2026-11-05'
class FrozenDT(datetime):
    @classmethod
    def now(cls, tz=None): return cls(2026, 11, 5, 19, 10, 0)
M.datetime = FrozenDT
M.MOEXDataFetcher.test_moex_connection = lambda self: True

bot = M.MomentumBotMOEX()
uni = bot.data_fetcher.get_assets_from_config()
print('вселенная бота (после фильтра эшелона):', len(uni))
print('min_hold_days =', bot.min_hold_days, '| bench =', bot.benchmark_symbol)

con = sqlite3.connect(E.DB_FILE)
def df_from_db(sym, days=400):
    rows = con.execute("SELECT date,open,high,low,close FROM daily_candles "
                       "WHERE symbol=? AND date<=? ORDER BY date", (sym, TARGET)).fetchall()
    if not rows: return None
    df = pd.DataFrame(rows, columns=['timestamp','open','high','low','close'])
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    for c in ('open','high','low','close'): df[c] = pd.to_numeric(df[c], errors='coerce')
    return df
bot.get_cached_historical_data = df_from_db

smap = json.load(open('sectors_config_hybrid.json', encoding='utf-8'))
loader = E.DataLoader(E.DB_FILE)
probe = E.BacktestSectors(loader, 'A', [], smap)

bd = bot.get_benchmark_data()
print('бот: bench 6M календ. =', round(bd['absolute_momentum_6m'], 3),
      '| планка 179 баров =', round(bd['bench_hurdle'], 3) if bd.get('bench_hurdle') is not None else None)
print('движок: планка =', round(probe._check_bench(TARGET), 3))

print(f"\n{'тикер':<7}{'поле':<10}{'бот':>12}{'движок':>12}{'Δ':>10}")
bad = 0
for sym in ('SBER','LKOH','MRKV','SELG','PLZL','GAZP'):
    info = {'symbol': sym, 'name': sym, 'sector': '', 'source': 'db', 'market_type': 'stock', 'volume_24h': 0}
    a = bot.calculate_momentum_values(info)
    s = probe._mom_by_calendar(sym, TARGET)
    if a is None or s is None:
        print(f'{sym:<7}НЕТ ДАННЫХ bot={a is not None} eng={s is not None}'); continue
    pairs = [('m12', a.absolute_momentum, s['m12']), ('m6', a.absolute_momentum_6m, s['m6']),
             ('comb', a.combined_momentum, s['comb']), ('sma_f', a.sma_fast, s['sf']),
             ('sma_s', a.sma_slow, s['ss']), ('atr', a.atr, s['atr']), ('price', a.current_price, s['price'])]
    for name, bv, ev in pairs:
        d = bv - ev
        flag = '' if abs(d) < 0.01 else '  <-- РАСХОЖДЕНИЕ'
        if abs(d) >= 0.01: bad += 1
        print(f'{sym:<7}{name:<10}{bv:>12.4f}{ev:>12.4f}{d:>10.4f}{flag}')
print(f'\nрасхождений >= 0.01: {bad}')
