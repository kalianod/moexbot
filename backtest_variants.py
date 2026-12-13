#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Сетка вариантов стратегии автора. Только чтение БД.
Допущения явно: опцион = Black-76 по фьючерсу, IV Si=12%/CR=10%, срок 5 дней,
премия в момент входа, переоценка на выходе; комиссии как у фьючерса; слиппедж=0.
Train = до 2026-10-01, Test = с 2026-10-01."""
import sqlite3, math, itertools
import pandas as pd, numpy as np
from pathlib import Path

DB = Path(__file__).resolve().parent / 'futoi.db'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}
COST = {'SiZ6': 4.85, 'CRZ6': 1.57}
IV = {'SiZ6': 0.12, 'CRZ6': 0.10}
T0 = 5 / 365
SPLIT = '2026-10-01'

def N(x): return 0.5 * (1 + math.erf(x / math.sqrt(2)))
def bs(F, K, T, iv, d):
    if T <= 1e-9: return max(0.0, d * (F - K))
    v = iv * math.sqrt(T); d1 = (math.log(F / K) + 0.5 * v * v) / v; d2 = d1 - v
    return F * N(d1) - K * N(d2) if d > 0 else K * N(-d2) - F * N(-d1)

con = sqlite3.connect(DB)
rows = []
for sym in ('CRZ6', 'SiZ6'):
    b = pd.read_sql_query("SELECT begin,open,high,low,close,volume FROM candles_cache "
        "WHERE symbol=? AND period='5min' ORDER BY begin", con, params=[sym]).reset_index(drop=True)
    tb = pd.read_sql_query("SELECT bar_ts,d_oi,d_fiz_long,d_fiz_short,d_yur_long,d_yur_short "
        "FROM trubin_bars WHERE symbol=?", con, params=[sym]).set_index('bar_ts')
    wf = pd.read_sql_query("SELECT bar_ts,side,d_cnt FROM trubin_whale_flow WHERE symbol=? AND flag=1",
        con, params=[sym])
    dl = pd.read_sql_query("SELECT tradedate,crowd_long,crowd_short,liquidity_case,is_clean "
        "FROM trubin_daily WHERE symbol=?", con, params=[sym])
    b = b.merge(tb, left_on='begin', right_index=True, how='left')
    b['day'] = b.begin.str[:10]
    days = sorted(b.day.unique()); dlast = {d: int(b.index[b.day == d][-1]) for d in days}
    dfirst = {d: int(b.index[b.day == d][0]) for d in days}
    ts = b.begin.tolist(); O = b.open.to_numpy(); H = b.high.to_numpy(); L = b.low.to_numpy(); C = b.close.to_numpy()
    V = b.volume.to_numpy(); OI = b.d_oi.fillna(0).to_numpy()
    idx = {t: i for i, t in enumerate(ts)}
    sig = {'yur': [], 'whale': [], 'crowd': []}
    for r in wf.itertuples(index=False):
        i = idx.get(r.bar_ts)
        if i is None: continue
        d = 1 if r.side in ('long', 'yur_long') else -1
        kind = 'yur' if r.side.startswith('yur') else 'whale'
        own = r.d_cnt
        if kind == 'yur':
            oth = b.d_fiz_long.iloc[i] if d > 0 else b.d_fiz_short.iloc[i]
        else:
            oth = b.d_yur_long.iloc[i] if d > 0 else b.d_yur_short.iloc[i]
        tot = own + oth; sh = own / tot if tot > 0 else 1.0
        rv = own / V[i] if V[i] else 0.0
        strict = (rv >= 0.3) and (OI[i] > 0) and (sh >= 0.8)
        sig[kind].append((i, d, strict))
    for r in dl.itertuples(index=False):
        if not (r.crowd_long or r.crowd_short): continue
        i = dfirst.get(r.tradedate)
        if i is None: continue
        base = -1 if r.crowd_long else 1          # по стороне юрика
        strict = (r.liquidity_case == 'A') and (r.is_clean == 1)
        sig['crowd'].append((i, base, strict))
    for kind in sig: sig[kind].sort()
    for kind, dmult, ent, ex, filt in itertools.product(
            ('yur', 'whale', 'crowd'), (1, -1), ('next', 'pb30', 'delay6'),
            ('flip', 'hold12', 'hold48', 'd5'), ('none', 'strict')):
        S = [(i, d * dmult) for (i, d, st) in sig[kind] if filt == 'none' or st]
        if len(S) < 10: continue
        trades = []
        for k, (i0, d) in enumerate(S):
            px0 = C[i0]
            if ent == 'next': ei = i0 + 1; epx = O[ei] if ei < len(O) else None
            elif ent == 'delay6': ei = i0 + 6; epx = O[ei] if ei < len(O) else None
            else:
                ei = None; epx = None
                lim = px0 * (1 - d * 0.0030)
                for j in range(i0 + 1, min(i0 + 25, len(O))):
                    if (d > 0 and L[j] <= lim) or (d < 0 and H[j] >= lim):
                        ei = j; epx = lim; break
            if ei is None or epx is None or ei >= len(O): continue
            if ex == 'flip':
                xi = next((j for (j, dd) in S[k + 1:] if dd != d and j > ei), len(O) - 1)
            elif ex == 'hold12': xi = min(ei + 12, len(O) - 1)
            elif ex == 'hold48': xi = min(ei + 48, len(O) - 1)
            else:
                target = (pd.Timestamp(ts[ei][:10]) + pd.Timedelta(days=4)).strftime('%Y-%m-%d')
                xi = dlast.get(target)
                if xi is None:
                    cand = [dlast[x] for x in days if x <= target]
                    xi = cand[-1] if cand else len(O) - 1
                xi = max(xi, ei)
            xpx = C[xi]
            held = (pd.Timestamp(ts[xi]) - pd.Timestamp(ts[ei])).total_seconds() / 86400
            trades.append((ts[ei][:10], epx, xpx, d, held))
        if not trades: continue
        for pay in ('lin', 'optATM', 'optOTM'):
            m = 0.0 if pay != 'optOTM' else 0.005
            ptr = ntr = pte = nte = wte = 0.0
            for (day, epx, xpx, d, held) in trades:
                if pay == 'lin':
                    pnl = d * (xpx - epx) * MULT[sym] - 2 * COST[sym]
                else:
                    K = epx * (1 + d * m)
                    prem = bs(epx, K, T0, IV[sym], d)
                    val = bs(xpx, K, max(0.0, T0 - held / 365), IV[sym], d)
                    pnl = (val - prem) * MULT[sym] - 2 * COST[sym]
                if day < SPLIT: ntr += 1; ptr += pnl
                else:
                    nte += 1; pte += pnl; wte += (pnl > 0)
            rows.append(dict(sym=sym, kind=kind, dir='with' if dmult > 0 else 'contra', ent=ent, ex=ex,
                             pay=pay, filt=filt, n_tr=int(ntr), net_tr=round(ptr), n_te=int(nte),
                             net_te=round(pte), wr_te=round(100 * wte / nte, 1) if nte else 0))
con.close()
df = pd.DataFrame(rows)
print(f'конфигураций: {len(df)}  (train до {SPLIT}, test с {SPLIT})')
both = df[(df.net_tr > 0) & (df.net_te > 0)]
print(f'положительны И train И test: {len(both)} из {len(df)}')
top = df[df.n_te >= 20].sort_values('net_te', ascending=False).head(15)
print('\n=== ТОП-15 ПО TEST (обязательно смотреть train!) ===')
print(top.to_string(index=False))
print('\n=== ЛУЧШИЕ ПО TRAIN (для сравнения устойчивости) ===')
print(df[df.n_tr >= 20].sort_values('net_tr', ascending=False).head(8).to_string(index=False))
df.to_csv('variants_results.csv', index=False)
print('\nполная таблица: variants_results.csv')
