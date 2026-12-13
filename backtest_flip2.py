#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Flip v2: дедупликация баров с двумя сторонами, мин. удержание, фильтр силы.
Только чтение БД (+ опциональная запись в trubin_flip_trades). Печатает сравнение конфигураций."""
import argparse, sqlite3
from pathlib import Path
import pandas as pd, numpy as np

DB = Path(__file__).resolve().parent / 'futoi.db'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}   # ₽ за 1 пункт цены: CRZ6 лот 1000, шаг 0.001=1₽; SiZ6 шаг 1=1₽
COST = {'SiZ6': 1.0 + 3.85, 'CRZ6': 1.0 + 0.57}   # брокер 1₽ + сбор MOEX за регистрацию, на сторону

def load(syms, a, b):
    con = sqlite3.connect(DB)
    wf = pd.read_sql_query("""SELECT symbol,bar_ts,side,d_cnt FROM trubin_whale_flow
        WHERE symbol IN ({}) AND tradedate BETWEEN ? AND ? AND flag=1
        AND side IN ('yur_long','yur_short')""".format(','.join('?'*len(syms))),
        con, params=[*syms, a, b]).sort_values(['symbol','bar_ts']).reset_index(drop=True)
    px = pd.read_sql_query("""SELECT symbol,begin,open FROM candles_cache
        WHERE symbol IN ({}) AND period='5min' AND begin>=? AND begin<=?""".format(','.join('?'*len(syms))),
        con, params=[*syms, a, b])
    con.close()
    return wf, px

def prep(wf, dedupe, pct):
    w = wf.copy()
    if dedupe:
        n = w.groupby(['symbol','bar_ts']).side.nunique()
        dups = set(n[n > 1].index)
        if dups:
            m = pd.MultiIndex.from_arrays([w.symbol, w.bar_ts]).isin(dups)
            dup = w[m]; keep = dup.assign(_a=dup.d_cnt.abs()).groupby(['symbol','bar_ts'])._a.idxmax()
            w = pd.concat([w[~m], dup.loc[keep]]).sort_values(['symbol','bar_ts']).reset_index(drop=True)
    if pct is not None:
        thr = w.assign(_a=w.d_cnt.abs()).groupby('side')._a.transform(lambda s: s.quantile(pct/100))
        w = w[w.d_cnt.abs() >= thr].reset_index(drop=True)
    return w

def backtest(w, px, com, min_hold):
    out = []
    for sym, g in w.groupby('symbol'):
        g = g.sort_values('bar_ts').reset_index(drop=True)
        bars = px[px.symbol == sym].set_index('begin')['open'].sort_index()
        idx = {t: i for i, t in enumerate(bars.index)}
        cur = None
        for r in g.itertuples(index=False):
            side = 'long' if r.side == 'yur_long' else 'short'
            if cur is None:
                cur = dict(sym=sym, entered_at=r.bar_ts, side=side)
            elif side != cur['side']:
                held = (pd.Timestamp(r.bar_ts) - pd.Timestamp(cur['entered_at'])).total_seconds()/300
                if held < min_hold:
                    continue
                cur['exited_at'] = r.bar_ts
                out.append(cur); cur = dict(sym=sym, entered_at=r.bar_ts, side=side)
        rows = []
        for t in out:
            e, x = bars.get(t['entered_at']), bars.get(t['exited_at'])
            if e is None or x is None: continue
            d = 1 if t['side'] == 'long' else -1
            pts = d*(x - e)*MULT.get(sym, 1.0)   # сразу в рублях на контракт
            rows.append(dict(symbol=sym, entered=t['entered_at'], side=t['side'],
                             pts=pts, rub=pts - 2*COST.get(sym, com),
                             held=idx.get(t['exited_at'], 0) - idx.get(t['entered_at'], 0)))
        if not rows: continue
        df = pd.DataFrame(rows)
        eq = df.pts.cumsum(); dd = float((eq.cummax() - eq).max())
        out_stats = dict(symbol=sym, n=len(df), wr=(df.pts > 0).mean()*100,
                         gross=df.pts.mean(), net_rub=df.rub.sum(), dd=dd,
                         held=df.held.mean())
        yield out_stats, df

CONFIGS = [
    ('base (как v1)',            dict(dedupe=False, pct=None, min_hold=0)),
    ('dedupe',                   dict(dedupe=True,  pct=None, min_hold=0)),
    ('dedupe+hold6',             dict(dedupe=True,  pct=None, min_hold=6)),
    ('dedupe+hold24',            dict(dedupe=True,  pct=None, min_hold=24)),
    ('dedupe+hold6+p90',         dict(dedupe=True,  pct=90,   min_hold=6)),
    ('dedupe+hold24+p90',        dict(dedupe=True,  pct=90,   min_hold=24)),
]

if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbols', nargs='+', default=['CRZ6','SiZ6'])
    ap.add_argument('--from', dest='a', default='2026-06-27')
    ap.add_argument('--to', dest='b', default='2026-12-11')
    ap.add_argument('--commission', type=float, default=1.0)
    A = ap.parse_args()
    wf, px = load(A.symbols, A.a, A.b)
    print(f'флагов всего: {len(wf)}')
    print(f'{"конфиг":22s} {"sym":5s} {"N":>4s} {"win%":>6s} {"gross,₽/сд":>11s} {"итог,₽":>10s} {"просадка,₽":>11s} {"hold,бар":>8s}')
    for name, cfg in CONFIGS:
        w = prep(wf, cfg['dedupe'], cfg['pct'])
        for st, df in backtest(w, px, A.commission, cfg['min_hold']):
            print(f'{name:22s} {st["symbol"]:5s} {st["n"]:4d} {st["wr"]:6.1f} {st["gross"]:9.2f} '
                  f'{st["net_rub"]:10.0f} {st["dd"]:9.1f} {st["held"]:8.1f}')
