#!/usr/bin/env python3
"""Точные величины CRZ6 + чувствительность к издержкам. Только чтение."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
DB='/home/kalian/moexbot/futoi.db'; LAG=2; HOLD=12; WIN=30
conn=sqlite3.connect(DB)
sa=pd.read_sql_query("SELECT symbol,bar_ts FROM yur_limit_absorption WHERE signal_type='YUR_LIMIT_BUY_ABSORPTION' AND status='production' ORDER BY symbol,bar_ts",conn,parse_dates=['bar_ts'])
def tday(v,days):
    if len(v)<5: return float('nan'),0
    g=pd.Series(v).groupby(days).mean().to_numpy()
    if len(g)<3 or g.std(ddof=1)==0: return float('nan'),len(g)
    return g.mean()/(g.std(ddof=1)/sqrt(len(g))),len(g)
for SYM,dec in [('CRZ6',6),('SiZ6',2)]:
    c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
    BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
    O=c['open'].to_numpy(float);H=c['high'].to_numpy(float);L=c['low'].to_numpy(float);C=c['close'].to_numpy(float)
    MON=np.array([str(t.to_period('M')) for t in BEG]); N=len(BEG)
    rng=float(np.median(H-L))
    sub=sa[sa['symbol']==SYM].sort_values('bar_ts').reset_index(drop=True); bts=sub['bar_ts']
    rr=[]
    for j,t in enumerate(bts):
        lo=bts.searchsorted(t-pd.Timedelta(minutes=WIN),side='left'); cnt=j-lo+1
        i=idx.get(t)
        if i is None: continue
        e=i+LAG
        if e+HOLD>=N: continue
        rr.append(dict(dense=cnt>=2,day=BEG[e].date(),mon=MON[e],
                       gross=-(C[e+HOLD-1]-O[e]),mfe=O[e]-L[e:e+HOLD].min(),mae=H[e:e+HOLD].max()-O[e]))
    d=pd.DataFrame(rr)
    mm=d['mon'].mode().iloc[0]
    base=[i for i in range(0,N-HOLD,10) if MON[i]==mm]
    bg=np.array([-(C[i+HOLD-1]-O[i]) for i in base])
    print("="*80)
    print(f"{SYM}  медианный диапазон бара={rng:.{dec}f}  базлайн gross={bg.mean():+.{dec}f} (n={len(bg)})")
    print("="*80)
    for lbl,mask in [('плотные cnt>=2',d['dense']),('одиночные cnt==1',~d['dense'])]:
        g=d[mask]
        if len(g)<5: continue
        v=g['gross'].to_numpy(); t,nd=tday(v,g['day'].to_numpy())
        print(f"  {lbl:<18} n={len(g):>4} дней={nd:>3} gross={v.mean():+.{dec}f}  vs базлайн={v.mean()-bg.mean():+.{dec}f}  в диапазонах бара={(v.mean()-bg.mean())/rng:+.3f}  MFE/MAE={g['mfe'].median()/g['mae'].median():.2f}  t={t:+.2f}")
    if SYM=='SiZ6':
        g=d[d['dense']]; v=g['gross'].to_numpy(); t,nd=tday(v,g['day'].to_numpy())
        print(f"\n  ЧУВСТВИТЕЛЬНОСТЬ К ИЗДЕРЖКАМ (плотные, gross={v.mean():+.2f} пт, t={t:+.2f}):")
        for cost in (2,4,6,10,15,19,25):
            print(f"    издержки {cost:>2} пт -> net={v.mean()-cost:+7.2f} пт/сделку")
        print(f"  Безубыток при gross={v.mean():.2f}: издержки должны быть < {v.mean():.2f} пт")
conn.close()
print("\nВНИМАНИЕ: смена издержек меняет ЗНАК net, но НЕ меняет значимость (t) и не меняет невоспроизводимость на CRZ6.")
