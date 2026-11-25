#!/usr/bin/env python3
"""parity2.py — сверка при ДВУХ составах серии: все бары / только будни.
Если при будних расхождений 0 — формулы идентичны, разница только в выходных барах.
Плюс: сколько выходных баров по годам в обеих БД.
Сеть отключена, состояние не пишется.
"""
import os, json, sqlite3
os.environ['SECTORS_CONFIG_FILE'] = 'sectors_config_hybrid.json'
from datetime import datetime, date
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
con = sqlite3.connect(E.DB_FILE)
smap = json.load(open('sectors_config_hybrid.json', encoding='utf-8'))
loader = E.DataLoader(E.DB_FILE)
probe = E.BacktestSectors(loader, 'A', [], smap)
SYMS = ('SBER','LKOH','MRKV','SELG','PLZL','GAZP')

def make_df(sym, weekdays_only):
    rows = con.execute("SELECT date,open,high,low,close FROM daily_candles "
                       "WHERE symbol=? AND date<=? ORDER BY date", (sym, TARGET)).fetchall()
    if weekdays_only:
        rows = [r for r in rows if date.fromisoformat(r[0]).weekday() < 5]
    if not rows: return None
    df = pd.DataFrame(rows, columns=['timestamp','open','high','low','close'])
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df

for wd in (False, True):
    bot.get_cached_historical_data = lambda s, days=400, _wd=wd: make_df(s, _wd)
    bad = 0; checked = 0
    for sym in SYMS:
        a = bot.calculate_momentum_values({'symbol': sym, 'name': sym, 'sector': '',
                                           'source': 'db', 'market_type': 'stock', 'volume_24h': 0})
        s = probe._mom_by_calendar(sym, TARGET)
        if a is None or s is None: continue
        for bv, ev in ((a.absolute_momentum, s['m12']), (a.absolute_momentum_6m, s['m6']),
                       (a.combined_momentum, s['comb']), (a.sma_fast, s['sf']),
                       (a.sma_slow, s['ss']), (a.atr, s['atr']), (a.current_price, s['price'])):
            checked += 1
            if abs(bv - ev) >= 0.01: bad += 1
    print(f"серия {'ТОЛЬКО БУДНИ' if wd else 'ВСЕ БАРЫ   '}: проверок {checked} | расхождений {bad}")

print('\nвыходные бары по годам:')
for db in ('backtest_2026.db', 'futoi.db'):
    try:
        c = sqlite3.connect(db)
        rows = c.execute("SELECT date FROM daily_candles").fetchall()
        from collections import Counter
        cnt = Counter(r[0][:4] for r in rows if date.fromisoformat(r[0]).weekday() >= 5)
        tot = Counter(r[0][:4] for r in rows)
        print(f'  {db}: ' + ', '.join(f'{y}: {cnt.get(y,0)}/{tot[y]}' for y in sorted(tot)))
    except Exception as e:
        print(f'  {db}: {type(e).__name__} {e}')
