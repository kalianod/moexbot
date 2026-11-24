#!/usr/bin/env python3
"""backfill_candles_gaps.py — точечная дозагрузка недостающих дневных баров в futoi.db.
Scope (подтверждён пользователем): 2023-01..2023-08 и 2025 полный для level12;
индексы IMOEX2, MCFTR 2021-01-01..2026-11-22 чанками по годам.
Только INSERT OR REPLACE недостающего; существующие строки не трогаются.
Источник: moexalgo candles; fallback — ISS history (пагинация по 100).
"""
import ssl, os, time, sqlite3
_dc = ssl.create_default_context
def _nv(*a, **k):
    c = _dc(*a, **k); c.check_hostname = False; c.verify_mode = ssl.CERT_NONE; return c
ssl.create_default_context = _nv
from dotenv import load_dotenv
load_dotenv('/home/kalian/moexbot/.env')
from moexalgo import Ticker, session
session.TOKEN = os.getenv('MOEXALGOPACK_TOKEN')
import pandas as pd, requests
requests.packages.urllib3.disable_warnings()

DB = '/home/kalian/moexbot/futoi.db'
con = sqlite3.connect(DB)

def have_count(sym, y):
    return con.execute("SELECT COUNT(*) FROM volume_analyze_daily WHERE secid=? AND tradedate LIKE ?",
                       (sym, y + '-%')).fetchone()[0]

def fetch(sym, start, end, market):
    try:
        df = Ticker(sym).candles(start=start, end=end, period='1D')
        if df is not None and len(df):
            return df
    except Exception as e:
        print('   moexalgo fail:', sym, type(e).__name__)
    url = f'https://iss.moex.com/iss/history/engines/stock/markets/{market}/securities/{sym}.json'
    params = {'from': start, 'till': end, 'limit': 100, 'start': 0}
    rows = []
    while True:
        blk = requests.get(url, params=params, verify=False, timeout=30).json().get('history', {})
        cols, data = blk.get('columns', []), blk.get('data', [])
        if not data: break
        for row in data:
            d = dict(zip(cols, row))
            rows.append({'begin': d['TRADEDATE'], 'open': d.get('OPEN'), 'high': d.get('HIGH'),
                         'low': d.get('LOW'), 'close': d['CLOSE'],
                         'value': d.get('VALUE') or 0, 'volume': d.get('VOLUME') or 0})
        if len(data) < 100: break
        params['start'] += 100; time.sleep(0.15)
    return pd.DataFrame(rows) if rows else None

def insert(sym, df):
    n = 0
    for _, r in df.iterrows():
        d = str(r['begin'])[:10]
        if not r['close']: continue
        con.execute("INSERT OR REPLACE INTO volume_analyze_daily"
                    "(secid,tradedate,open,high,low,close,value_rub,volume_shares) VALUES(?,?,?,?,?,?,?,?)",
                    (sym, d, float(r['open'] or r['close']), float(r['high'] or r['close']),
                     float(r['low'] or r['close']), float(r['close']),
                     float(r['value'] or 0), float(r['volume'] or 0)))
        n += 1
    con.commit()
    return n

t0 = time.time(); tot = 0
l12 = sorted(s for (s,) in sqlite3.connect('/home/kalian/moexbot/backtest_2026.db')
             .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
print('universe level12:', len(l12))
for sym in l12:
    for start, end, y in (('2023-01-01', '2023-08-31', '2023'), ('2025-01-01', '2025-12-31', '2025')):
        if have_count(sym, y) >= 200:
            continue
        df = fetch(sym, start, end, 'shares')
        if df is None or not len(df):
            print(' empty:', sym, y); continue
        n = insert(sym, df); tot += n
        print(f'{sym} {y}: +{n}')
        time.sleep(0.15)
for sym in ('IMOEX2', 'MCFTR'):
    for y in range(2021, 2027):
        start = f'{y}-01-01'
        end = f'{y}-12-31' if y < 2026 else '2026-11-22'
        if y < 2026 and have_count(sym, str(y)) >= 200:
            continue
        df = fetch(sym, start, end, 'index')
        if df is None or not len(df):
            print(' empty index:', sym, y); continue
        n = insert(sym, df); tot += n
        print(f'{sym} {y}: +{n}')
        time.sleep(0.15)
print(f'TOTAL inserted: {tot} rows in {time.time()-t0:.0f}s')
