#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Инерция и продолжение: event-study траектории, отложенные входы, вход после встряски.
Только чтение БД. bp = базисные пункты от цены входа; комиссии как у фьючерса."""
import sqlite3
import pandas as pd, numpy as np
from pathlib import Path
DB = Path(__file__).resolve().parent / 'futoi.db'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}
COST = {'SiZ6': 4.85, 'CRZ6': 1.57}
SPLIT = '2026-10-01'
T = 576
TS = [0, 6, 12, 24, 48, 96, 144, 192, 288, 384, 576]
con = sqlite3.connect(DB)
for sym in ('CRZ6', 'SiZ6'):
    b = pd.read_sql_query("SELECT bar_ts,tradedate,d_fiz_long_num,d_fiz_short_num,d_yur_long,d_yur_short "
        "FROM trubin_bars WHERE symbol=? ORDER BY bar_ts", con, params=[sym])
    px = pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",
        con, params=[sym]).set_index('begin')
    wf = pd.read_sql_query("SELECT bar_ts,side,d_cnt FROM trubin_whale_flow WHERE symbol=? AND flag=1", con, params=[sym])
    dl = pd.read_sql_query("SELECT tradedate,crowd_long,crowd_short,liquidity_case FROM trubin_daily WHERE symbol=?", con, params=[sym])
    g = wf.groupby(['bar_ts', 'side']).d_cnt.sum().unstack(fill_value=0)
    b = b.merge(g, left_on='bar_ts', right_index=True, how='left').fillna(0)
    b = b.merge(px, left_on='bar_ts', right_index=True, how='inner').reset_index(drop=True)
    O = b.open.to_numpy(); C = b.close.to_numpy(); L = b.low.to_numpy(); Hh = b.high.to_numpy()
    day = b.tradedate.to_numpy(); n = len(b)
    W = 12
    fa = (b.d_fiz_long_num - b.d_fiz_short_num).rolling(W, min_periods=W).sum()
    mu = fa.rolling(200, min_periods=60).mean(); sd = fa.rolling(200, min_periods=60).std()
    zf = ((fa - mu) / sd.replace(0, np.nan)).to_numpy()
    jv = (b.get('yur_long', 0) - b.get('yur_short', 0)).rolling(W, min_periods=W).sum().to_numpy()
    hv = (b.get('long', 0) - b.get('short', 0)).rolling(W, min_periods=W).sum().to_numpy()
    sigs = {'f_follow': [(i, 1 if zf[i] > 1 else -1) for i in range(n) if abs(zf[i]) > 1],
            'j_vol': [(i, 1 if jv[i] > 0 else -1) for i in range(n) if jv[i] != 0],
            'h_vol': [(i, 1 if hv[i] > 0 else -1) for i in range(n) if hv[i] != 0]}
    dfirst = {d: int(b.index[b.tradedate == d][0]) for d in b.tradedate.unique()}
    sigs['crowd'] = [(dfirst[r.tradedate], -1 if r.crowd_long else 1) for r in dl.itertuples(index=False)
                     if (r.crowd_long or r.crowd_short) and r.tradedate in dfirst and r.liquidity_case == 'A']
    print(f'\n########## {sym} ##########')
    for name, ev in sigs.items():
        acc = np.zeros(T + 1); acc2 = np.zeros(T + 1); cnt = np.zeros(T + 1)
        acct = np.zeros(T + 1); acc2t = np.zeros(T + 1); cntt = np.zeros(T + 1)
        for i, d in ev:
            e = i + 1
            if e + T >= n: continue
            path = d * (C[e:e + T + 1] - O[e]) / O[e] * 1e4
            acc[:len(path)] += path; acc2[:len(path)] += path ** 2; cnt[:len(path)] += 1
            if day[e] >= SPLIT:
                acct[:len(path)] += path; acc2t[:len(path)] += path ** 2; cntt[:len(path)] += 1
        print(f'\n--- {name}: средняя траектория, bp (t) · все / test ---')
        for t in TS:
            if cnt[t] < 30: continue
            m = acc[t] / cnt[t]; s = np.sqrt(max(acc2[t] / cnt[t] - m * m, 0))
            tt = m / (s / np.sqrt(cnt[t])) if s > 0 else 0
            mt = acct[t] / cntt[t] if cntt[t] > 30 else float('nan')
            st = np.sqrt(max(acc2t[t] / cntt[t] - mt * mt, 0)) if cntt[t] > 30 else 0
            ttt = mt / (st / np.sqrt(cntt[t])) if cntt[t] > 30 and st > 0 else float('nan')
            print(f'  t={t:4d}  {m:8.1f} (t{tt:6.2f})   test {mt:8.1f} (t{ttt:6.2f})  n={int(cnt[t])}')
    rows = []
    for name, ev in sigs.items():
        for k in (0, 6, 12, 24, 48, 96):
            for H in (48, 96, 192, 288):
                ptr = pte = ntr = nte = 0.0
                for i, d in ev:
                    e = i + 1 + k; x = e + H
                    if x >= n: continue
                    pnl = d * (C[x] - O[e]) * MULT[sym] - 2 * COST[sym]
                    if day[e] < SPLIT: ntr += 1; ptr += pnl
                    else: nte += 1; pte += pnl
                if nte >= 30 and ntr >= 30:
                    rows.append(dict(sig=name, k=k, H=H, n_tr=int(ntr), mean_tr=round(ptr / ntr, 1),
                                     n_te=int(nte), mean_te=round(pte / nte, 1)))
    df = pd.DataFrame(rows).sort_values('mean_te', ascending=False)
    print('\n--- отложенные входы: ТОП-10 по test (train рядом) ---')
    print(df.head(10).to_string(index=False))
    print('\n--- вход после встряски (против >=30bp, разворот 10bp), удержание H ---')
    for name, ev in sigs.items():
        for H in (96, 192, 288):
            ptr = pte = ntr = nte = 0.0
            for i, d in ev:
                e0 = i + 1
                if e0 + 96 + H >= n: continue
                o0 = O[e0]; ext = o0; ei = None
                for j in range(e0, e0 + 96):
                    ext = min(ext, L[j]) if d > 0 else max(ext, Hh[j])
                    adv = (o0 - ext) / o0 * 1e4 if d > 0 else (ext - o0) / o0 * 1e4
                    if adv >= 30:
                        for q in range(j, e0 + 96):
                            rev = (C[q] - ext) / ext * 1e4 if d > 0 else (ext - C[q]) / ext * 1e4
                            if rev >= 10: ei = q; break
                    if ei is not None: break
                if ei is None or ei + H >= n: continue
                pnl = d * (C[ei + H] - C[ei]) * MULT[sym] - 2 * COST[sym]
                if day[ei] < SPLIT: ntr += 1; ptr += pnl
                else: nte += 1; pte += pnl
            if ntr >= 20 and nte >= 20:
                print(f'  {name:9s} H={H:3d}  train {ptr/ntr:8.1f} (n{int(ntr)})   test {pte/nte:8.1f} (n{int(nte)})')
con.close()
