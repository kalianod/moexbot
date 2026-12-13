#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Композитные индикаторы: перевес юриков/скрытых юриков (объём и число меток),
счета физиков выше среднего (контрарно), их комбинации. Только чтение БД.
Вход next open, выход close через H баров; комиссии как у фьючерса; train/test split."""
import sqlite3, itertools
import pandas as pd, numpy as np
from pathlib import Path
DB = Path(__file__).resolve().parent / 'futoi.db'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}
COST = {'SiZ6': 4.85, 'CRZ6': 1.57}
SPLIT = '2026-10-01'
con = sqlite3.connect(DB)
rows = []
for sym in ('CRZ6', 'SiZ6'):
    b = pd.read_sql_query("SELECT bar_ts,tradedate,d_fiz_long,d_fiz_short,d_fiz_long_num,d_fiz_short_num,"
        "d_yur_long,d_yur_short,d_oi,vol FROM trubin_bars WHERE symbol=? ORDER BY bar_ts", con, params=[sym])
    px = pd.read_sql_query("SELECT begin,open,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",
        con, params=[sym]).set_index('begin')
    wf = pd.read_sql_query("SELECT bar_ts,side,d_cnt FROM trubin_whale_flow WHERE symbol=? AND flag=1", con, params=[sym])
    g = wf.groupby(['bar_ts', 'side']).agg(cnt=('d_cnt', 'sum'), n=('d_cnt', 'size')).unstack(fill_value=0)
    g.columns = [f'{a}_{bb}' for a, bb in g.columns]
    b = b.merge(g, left_on='bar_ts', right_index=True, how='left').fillna({c: 0 for c in g.columns})
    b = b.merge(px, left_on='bar_ts', right_index=True, how='inner').reset_index(drop=True)
    O = b.open.to_numpy(); C = b.close.to_numpy(); day = b.tradedate.to_numpy()
    def rs(col, W): return b[col].rolling(W, min_periods=W).sum().to_numpy()
    feat = {}
    for W in (6, 12, 24):
        feat[('j_net', W)] = rs('d_yur_long', W) - rs('d_yur_short', W)
        feat[('j_vol', W)] = rs('cnt_yur_long', W) - rs('cnt_yur_short', W)
        feat[('j_cnt', W)] = rs('n_yur_long', W) - rs('n_yur_short', W)
        feat[('h_vol', W)] = rs('cnt_long', W) - rs('cnt_short', W)
        feat[('h_cnt', W)] = rs('n_long', W) - rs('n_short', W)
        fa = rs('d_fiz_long_num', W) - rs('d_fiz_short_num', W)
        s = pd.Series(fa); mu = s.rolling(200, min_periods=60).mean(); sd = s.rolling(200, min_periods=60).std()
        feat[('f_acc', W)] = -((s - mu) / sd.replace(0, np.nan)).to_numpy()   # контрарно: z>0 -> вниз
        fc = rs('d_fiz_long', W) - rs('d_fiz_short', W)
        s2 = pd.Series(fc); mu2 = s2.rolling(200, min_periods=60).mean(); sd2 = s2.rolling(200, min_periods=60).std()
        feat[('f_cnt', W)] = -((s2 - mu2) / sd2.replace(0, np.nan)).to_numpy()
        feat[('f_follow', W)] = ((s - mu) / sd.replace(0, np.nan)).to_numpy()
        feat[('mom', W)] = np.sign(b.close.diff(W).fillna(0).to_numpy())
    def evaluate(name, val, W, H, need=0.0):
        v = np.nan_to_num(val, nan=0.0)
        d = np.sign(v)
        mask = np.abs(v) > need if need else v != 0
        n = len(O) - H - 1
        idx = np.arange(n)
        m = mask[:n] & (d[:n] != 0)
        if m.sum() < 30: return
        pnl = d[:n][m] * (C[idx[m] + H] - O[idx[m] + 1]) * MULT[sym] - 2 * COST[sym]
        dd = day[:n][m]
        tr = dd < SPLIT; te = ~tr
        def st(x):
            if len(x) < 10: return (len(x), 0, 0, 0)
            return (len(x), round(x.mean(), 1), round(x.mean() / (x.std() / np.sqrt(len(x))), 2), round(100 * (x > 0).mean(), 1))
        a, bb, c, e = st(pnl[tr]); f, gg, h, i2 = st(pnl[te])
        rows.append(dict(sym=sym, ind=name, W=W, H=H, n_tr=a, mean_tr=bb, t_tr=c, wr_tr=e,
                         n_te=f, mean_te=gg, t_te=h, wr_te=i2))
    for (name, W), val in feat.items():
        for H in (12, 48, 96):
            evaluate(name, val, W, H, need=1.0 if name.startswith('f_') else 0.0)
    for combo, k in [(('j_vol', 'h_vol'), 2), (('j_vol', 'f_acc'), 2), (('j_vol', 'h_vol', 'f_acc'), 2),
                     (('j_cnt', 'h_cnt', 'f_acc'), 2), (('j_net', 'h_vol', 'f_cnt'), 2)]:
        for W in (6, 12, 24):
            for H in (12, 48, 96):
                ssum = sum(np.sign(np.nan_to_num(feat[(c, W)], nan=0.0)) for c in combo)
                evaluate('+'.join(combo), ssum, W, H, need=k - 0.5)
con.close()
df = pd.DataFrame(rows)
df.to_csv('composite_results.csv', index=False)
print(f'строк: {len(df)}; критерий: mean_tr>0 И mean_te>0 при n>=30')
both = df[(df.mean_tr > 0) & (df.mean_te > 0) & (df.n_tr >= 30) & (df.n_te >= 30)]
print(f'положительны обе половины: {len(both)}')
print(both.to_string(index=False))
print('\n=== ТОП-12 ПО TEST (смотреть train!) ===')
print(df[df.n_te >= 30].sort_values('mean_te', ascending=False).head(12).to_string(index=False))
print('\n=== ОДИНОЧНЫЕ ИНДИКАТОРЫ W=12 H=48 ===')
print(df[(df.W == 12) & (df.H == 48) & (~df.ind.str.contains(r'\+'))].to_string(index=False))
print('\nполная таблица: composite_results.csv')
