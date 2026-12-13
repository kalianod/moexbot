#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Сеточный бот фьючерсом + сигналы как фильтр/перекос/стоп.
Сетка вокруг открытия суток, парные закрытия через шаг, инвентарь-кап, сброс в конце суток.
Сигналы: f_follow z (всплеск счетов физиков), j_contra (контр-юрик), h_follow (скрытый юрик), neutral.
Только чтение БД. Комиссии и MULT как в остальных тестах."""
import sqlite3
import pandas as pd, numpy as np
from pathlib import Path
DB = Path(__file__).resolve().parent / 'futoi.db'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}
COST = {'SiZ6': 4.85, 'CRZ6': 1.57}
SPLIT = '2026-10-01'
K = 3
con = sqlite3.connect(DB)
rows = []
for sym in ('CRZ6', 'SiZ6'):
    b = pd.read_sql_query("SELECT bar_ts,tradedate,d_fiz_long_num,d_fiz_short_num FROM trubin_bars "
        "WHERE symbol=? ORDER BY bar_ts", con, params=[sym])
    px = pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",
        con, params=[sym]).set_index('begin')
    wf = pd.read_sql_query("SELECT bar_ts,side,d_cnt FROM trubin_whale_flow WHERE symbol=? AND flag=1", con, params=[sym])
    g = wf.groupby(['bar_ts', 'side']).d_cnt.sum().unstack(fill_value=0)
    b = b.merge(g, left_on='bar_ts', right_index=True, how='left').fillna(0)
    b = b.merge(px, left_on='bar_ts', right_index=True, how='inner').reset_index(drop=True)
    fa = (b.d_fiz_long_num - b.d_fiz_short_num).rolling(12, min_periods=12).sum()
    mu = fa.rolling(200, min_periods=60).mean(); sd = fa.rolling(200, min_periods=60).std()
    z = ((fa - mu) / sd.replace(0, np.nan)).fillna(0).to_numpy()
    jv = (b.get('yur_long', 0) - b.get('yur_short', 0)).rolling(12, min_periods=12).sum().fillna(0).to_numpy()
    hv = (b.get('long', 0) - b.get('short', 0)).rolling(12, min_periods=12).sum().fillna(0).to_numpy()
    O = b.open.to_numpy(); H = b.high.to_numpy(); L = b.low.to_numpy(); C = b.close.to_numpy()
    day = b.tradedate.to_numpy(); n = len(b)
    dayfirst = {}
    for i, d in enumerate(day):
        if d not in dayfirst: dayfirst[d] = i
    def sim(step_bp, filt, cap, stop_sig):
        step = O[0] * step_bp / 1e4
        longs = {}; shorts = {}
        realized = 0.0; trips = 0; eod = 0.0
        daily = {}; eq = 0.0; peak = 0.0; dd = 0.0
        anchor = O[0]; curday = day[0]
        for i in range(n):
            if day[i] != curday:
                for p in list(longs): eod += (C[i - 1] - p) * MULT[sym] - 2 * COST[sym]; daily[curday] = daily.get(curday, 0) + (C[i - 1] - p) * MULT[sym] - 2 * COST[sym]
                for p in list(shorts): eod += (p - C[i - 1]) * MULT[sym] - 2 * COST[sym]; daily[curday] = daily.get(curday, 0) + (p - C[i - 1]) * MULT[sym] - 2 * COST[sym]
                longs.clear(); shorts.clear(); curday = day[i]; anchor = O[i]
            if stop_sig:
                if z[i] < -1.5 or jv[i] > 0:
                    for p in list(longs): realized += (C[i] - p) * MULT[sym] - 2 * COST[sym]; trips += 1; daily[curday] = daily.get(curday, 0) + (C[i] - p) * MULT[sym] - 2 * COST[sym]
                    longs.clear()
                if z[i] > 1.5 or jv[i] < 0:
                    for p in list(shorts): realized += (p - C[i]) * MULT[sym] - 2 * COST[sym]; trips += 1; daily[curday] = daily.get(curday, 0) + (p - C[i]) * MULT[sym] - 2 * COST[sym]
                    shorts.clear()
            for p in list(longs):
                if H[i] >= p + step:
                    realized += step * MULT[sym] - 2 * COST[sym]; trips += 1
                    daily[curday] = daily.get(curday, 0) + step * MULT[sym] - 2 * COST[sym]; del longs[p]
            for p in list(shorts):
                if L[i] <= p - step:
                    realized += step * MULT[sym] - 2 * COST[sym]; trips += 1
                    daily[curday] = daily.get(curday, 0) + step * MULT[sym] - 2 * COST[sym]; del shorts[p]
            okL = okS = True
            if filt == 'neutral': okL = okS = abs(z[i]) < 1
            elif filt == 'bias_f': okL = z[i] > 0.5; okS = z[i] < -0.5
            elif filt == 'bias_jc': okL = jv[i] < 0; okS = jv[i] > 0
            elif filt == 'bias_h': okL = hv[i] > 0; okS = hv[i] < 0
            inv = len(longs) + len(shorts)
            if okL and inv < cap:
                for k in range(1, K + 1):
                    p = anchor - k * step
                    if L[i] <= p and p not in longs and len(longs) + len(shorts) < cap: longs[p] = 1
            if okS and inv < cap:
                for k in range(1, K + 1):
                    p = anchor + k * step
                    if H[i] >= p and p not in shorts and len(longs) + len(shorts) < cap: shorts[p] = 1
            unrl = sum((C[i] - p) * MULT[sym] for p in longs) + sum((p - C[i]) * MULT[sym] for p in shorts)
            eq = realized + eod + unrl
            peak = max(peak, eq); dd = max(dd, peak - eq)
        for p in list(longs): eod += (C[-1] - p) * MULT[sym] - 2 * COST[sym]
        for p in list(shorts): eod += (p - C[-1]) * MULT[sym] - 2 * COST[sym]
        return trips, realized, eod, dd, daily
    for step_bp in (6, 12, 20):
        for filt in ('none', 'neutral', 'bias_f', 'bias_jc', 'bias_h'):
            for cap in (2, 4, 8):
                for stop_sig in (False, True):
                    tr, re, eo, dd, daily = sim(step_bp, filt, cap, stop_sig)
                    dser = pd.Series(daily).sort_index()
                    trn = dser[dser.index < SPLIT].sum(); ten = dser[dser.index >= SPLIT].sum()
                    rows.append(dict(sym=sym, step=step_bp, filt=filt, cap=cap, stop=int(stop_sig),
                                     trips=tr, net_tr=round(trn), net_te=round(ten), dd=round(dd),
                                     months=';'.join(f'{m}:{v:.0f}' for m, v in dser.groupby(dser.index.str[:7]).sum().items())))
con.close()
df = pd.DataFrame(rows)
df.to_csv('grid_results.csv', index=False)
both = df[(df.net_tr > 0) & (df.net_te > 0)]
print(f'конфигураций: {len(df)}; обе половины плюсом: {len(both)}')
print('\n=== ТОП-12 ПО TEST (train рядом) ===')
print(df.sort_values('net_te', ascending=False).head(12).to_string(index=False))
print('\n=== ТОП-6 BOTH-POSITIVE по минимуму половин ===')
both2 = both.assign(worst=both[['net_tr', 'net_te']].min(axis=1)).sort_values('worst', ascending=False)
print(both2.head(6).to_string(index=False))
print('\nполная таблица: grid_results.csv')
