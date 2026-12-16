"""🔥/🩸 Squeeze: LONG (юрлица закрывают шорты) и SHORT (юрлица закрывают лонги)."""
import sqlite3
import numpy as np
import pandas as pd
from datetime import datetime

DB = '/home/kalian/moexbot/futoi.db'
SYMBOLS = ['SiZ6', 'CRZ6', 'MXZ6', 'SiU6', 'CRU6', 'MXU6', 'BRF7', 'CRH7', 'SiH7']  # [MIGRATION 2026-09-23]
W, MP = 96, 48

conn = sqlite3.connect(DB)
conn.execute("""CREATE TABLE IF NOT EXISTS squeeze_events (
    symbol TEXT, bar_ts TEXT, d_net_y REAL, d_oi REAL, ret_bar REAL, direction TEXT,
    PRIMARY KEY(symbol, bar_ts, direction))""")
conn.execute("DELETE FROM squeeze_events")

# APPEND-ONLY журнал всех когда-либо появившихся сигналов
conn.execute("""CREATE TABLE IF NOT EXISTS squeeze_events_seen (
    symbol TEXT, bar_ts TEXT, direction TEXT, first_seen TEXT,
    PRIMARY KEY(symbol, bar_ts, direction))""")

for sym in SYMBOLS:
    yur = pd.read_sql_query("SELECT systime,pos_long,pos_short FROM futoi_data "
        "WHERE symbol=? AND clgroup='YUR' ORDER BY systime",
        conn, params=(sym,), parse_dates=['systime']).set_index('systime').resample('5min').last().dropna()
    ts = pd.read_sql_query("SELECT tradedate,tradetime,d_oi FROM tradestats_data "
        "WHERE symbol=? ORDER BY tradedate,tradetime", conn, params=(sym,))
    ts['t'] = pd.to_datetime(ts['tradedate'] + ' ' + ts['tradetime']); ts = ts.set_index('t')
    cnd = pd.read_sql_query("SELECT begin,open,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",
        conn, params=(sym,), parse_dates=['begin']).set_index('begin').sort_index()
    yd = yur[['pos_long','pos_short']].diff(); yd['d_net_y'] = yd['pos_long'] - yd['pos_short']
    df = yd.join(ts[['d_oi']], how='inner')
    df['open'] = cnd['open'].reindex(df.index); df['close'] = cnd['close'].reindex(df.index)
    df['ret_bar'] = df['close']/df['open'] - 1
    df = df.dropna()
    df['thr_y'] = df['d_net_y'].abs().rolling(W,MP).quantile(0.90).shift(1)
    df = df.dropna()

    rows = []
    up = (df['d_net_y'] > df['thr_y']) & (df['d_oi'] < 0) & (df['ret_bar'] > 0)   # short squeeze → ЛОНГ
    dn = (df['d_net_y'] < -df['thr_y']) & (df['d_oi'] < 0) & (df['ret_bar'] < 0)  # long squeeze → ШОРТ
    for t, r in df[up].iterrows():
        rows.append((sym, t.strftime('%Y-%m-%d %H:%M:00'), float(r['d_net_y']), float(r['d_oi']), float(r['ret_bar']), 'LONG'))
    for t, r in df[dn].iterrows():
        rows.append((sym, t.strftime('%Y-%m-%d %H:%M:00'), float(r['d_net_y']), float(r['d_oi']), float(r['ret_bar']), 'SHORT'))
    conn.executemany("INSERT OR REPLACE INTO squeeze_events VALUES(?,?,?,?,?,?)", rows)
    # APPEND-ONLY: фиксируем первое появление сигнала (never delete)
    now = datetime.now().isoformat(timespec="seconds")
    seen_rows = [(r[0], r[1], r[5], now) for r in rows]  # (symbol, bar_ts, direction, first_seen)
    conn.executemany("INSERT OR IGNORE INTO squeeze_events_seen VALUES(?,?,?,?)", seen_rows)
    conn.commit()
    print(f"[{sym}] squeeze: LONG={int(up.sum())}, SHORT={int(dn.sum())}, new_seen={len(seen_rows)}")
conn.close()
print("✅ squeeze_events (оба направления)")
