#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Устойчивость f_follow/mom по месяцам и часам входа. Только чтение БД."""
import sqlite3
import pandas as pd, numpy as np
from pathlib import Path
DB = Path(__file__).resolve().parent / 'futoi.db'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}
COST = {'SiZ6': 4.85, 'CRZ6': 1.57}
CASES = [('CRZ6', 'f_follow', 12, 96), ('CRZ6', 'f_follow', 24, 96), ('CRZ6', 'f_follow', 6, 96),
         ('SiZ6', 'f_follow', 24, 48), ('SiZ6', 'f_follow', 12, 96),
         ('CRZ6', 'mom', 12, 96), ('SiZ6', 'mom', 24, 48),
         ('CRZ6', 'j_contra', 12, 48), ('CRZ6', 'j_contra', 12, 96),
         ('SiZ6', 'j_contra', 12, 576), ('SiZ6', 'j_contra', 24, 576),
         ('CRZ6', 'h_follow', 12, 288), ('CRZ6', 'h_follow', 12, 576)]
con = sqlite3.connect(DB)
for sym, ind, W, H in CASES:
    b = pd.read_sql_query("SELECT bar_ts,tradedate,d_fiz_long_num,d_fiz_short_num FROM trubin_bars "
        "WHERE symbol=? ORDER BY bar_ts", con, params=[sym])
    px = pd.read_sql_query("SELECT begin,open,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",
        con, params=[sym]).set_index('begin')
    b = b.merge(px, left_on='bar_ts', right_index=True, how='inner').reset_index(drop=True)
    wf = pd.read_sql_query("SELECT bar_ts,side,d_cnt FROM trubin_whale_flow WHERE symbol=? AND flag=1", con, params=[sym])
    g = wf.groupby(['bar_ts','side']).d_cnt.sum().unstack(fill_value=0)
    b = b.merge(g, left_on='bar_ts', right_index=True, how='left').fillna(0)
    fa = (b.d_fiz_long_num - b.d_fiz_short_num).rolling(W, min_periods=W).sum()
    if ind == 'f_follow':
        mu = fa.rolling(200, min_periods=60).mean(); sd = fa.rolling(200, min_periods=60).std()
        val = ((fa - mu) / sd.replace(0, np.nan)).to_numpy(); need = 1.0
    elif ind == 'mom':
        val = np.sign(b.close.diff(W).fillna(0).to_numpy()); need = 0.0
    elif ind == 'j_contra':
        jv = (b.get('yur_long', 0) - b.get('yur_short', 0)).rolling(W, min_periods=W).sum().to_numpy()
        val = -np.sign(jv); need = 0.0
    else:
        hv = (b.get('long', 0) - b.get('short', 0)).rolling(W, min_periods=W).sum().to_numpy()
        val = np.sign(hv); need = 0.0
    v = np.nan_to_num(val, nan=0.0); d = np.sign(v)
    n = len(b) - H - 1
    m = (np.abs(v[:n]) > need) & (d[:n] != 0)
    idx = np.arange(n)[m]
    pnl = d[:n][m] * (b.close.to_numpy()[idx + H] - b.open.to_numpy()[idx + 1]) * MULT[sym] - 2 * COST[sym]
    mon = b.tradedate[:n][m].str[:7]
    hour = b.bar_ts[:n][m].str[11:13]
    t = pd.DataFrame({'mon': mon, 'hour': hour, 'pnl': pnl})
    g = t.groupby('mon').pnl.agg(['count', 'mean'])
    g['t'] = t.groupby('mon').pnl.apply(lambda x: x.mean() / (x.std() / np.sqrt(len(x))) if len(x) > 5 and x.std() > 0 else 0)
    print(f'\n=== {sym} {ind} W={W} H={H} · по месяцам ===')
    print(g.round(2).to_string())
    h = t.groupby('hour').pnl.agg(['count', 'mean']).round(1)
    print('по часам входа (mean ₽):'); print(h.T.to_string())
con.close()
