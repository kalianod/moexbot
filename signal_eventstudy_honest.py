#!/usr/bin/env python3
"""Event-study с ДОСТИЖИМЫМ входом: open свечи ПОСЛЕ сигнальной. Только чтение."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt

DB='/home/kalian/moexbot/futoi.db'; SYM='SiZ6'; PATCH='2026-11-17'
conn=sqlite3.connect(DB)
c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
s=pd.read_sql_query("SELECT bar_ts,direction,first_seen FROM squeeze_events_seen WHERE symbol=? ORDER BY bar_ts",conn,params=(SYM,),parse_dates=['bar_ts','first_seen'])
conn.close()

pc=c['close'].shift(1)
tr=pd.concat([c['high']-c['low'],(c['high']-pc).abs(),(c['low']-pc).abs()],axis=1).max(axis=1)
up=c['high']-c['high'].shift(1); dn=c['low'].shift(1)-c['low']
pdm=np.where((up>dn)&(up>0),up,0); mdm=np.where((dn>up)&(dn>0),dn,0)
trs=tr.rolling(14).sum()
pdi=100*pd.Series(pdm).rolling(14).sum()/trs; mdi=100*pd.Series(mdm).rolling(14).sum()/trs
dx=100*(pdi-mdi).abs()/(pdi+mdi)
c['adx']=dx.rolling(14).mean()

BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=c['open'].to_numpy(float); C=c['close'].to_numpy(float)
MON=[t.to_period('M') for t in c['begin']]
ADX=c['adx'].to_numpy(float)
HOR=[1,3,6,12,24]; COST=19.0

base={}
for k in HOR:
    per={}
    for i in range(len(BEG)-1):
        j=idx.get(BEG[i]+pd.Timedelta(minutes=5*(k-1)))
        if j is not None: per.setdefault(MON[i],[]).append(C[j]-O[i])
    base[k]={m:float(np.mean(v)) for m,v in per.items()}

def build(lag):
    rows=[]; art=[]
    for r in s.itertuples(index=False):
        if not (r.first_seen.date().isoformat()==PATCH or r.first_seen<=r.bar_ts): continue
        i=idx.get(r.bar_ts)
        if i is None or i<15: continue
        e=i+lag
        if e>=len(BEG): continue
        sg=1.0 if r.direction=='LONG' else -1.0
        art.append(sg*(C[i]-O[i]))
        rec={'month':str(MON[e]),'adx':ADX[i]}
        for k in HOR:
            j=idx.get(BEG[e]+pd.Timedelta(minutes=5*(k-1)))
            if j is None: rec[f'ex{k}']=None; rec[f'raw{k}']=None; continue
            v=C[j]-O[e]; b=base[k].get(MON[e])
            rec[f'raw{k}']=sg*v
            rec[f'ex{k}']=None if b is None else sg*(v-b)
        rows.append(rec)
    return pd.DataFrame(rows), float(np.mean(art))

def rep(sub,k,label):
    x=pd.to_numeric(sub[f'ex{k}'],errors='coerce').dropna().to_numpy()
    if len(x)<3:
        print(f"  {label:<20} {k*5:>4}мин n={len(x):>3}  мало"); return
    m=x.mean(); sd=x.std(ddof=1); t=m/(sd/sqrt(len(x))) if sd>0 else float('nan')
    star=" <-- значимо" if abs(t)>2 else ""
    print(f"  {label:<20} {k*5:>4}мин n={len(x):>3} excess={m:+7.1f} net={m-COST:+7.1f} t={t:+5.2f}{star}")

for lag in (1,2):
    d,a=build(lag)
    print(f"\n{'='*64}")
    print(f"ВХОД: open свечи +{lag} после сигнальной (задержка {lag*5} мин)")
    print(f"средний ход самой сигнальной свечи (артефакт) = {a:+.1f} пт, n={len(d)}")
    print('='*64)
    for k in HOR: rep(d,k,"все")
    print("  --- ADX>=20 ---")
    for k in (6,12,24): rep(d[d['adx']>=20],k,"ADX>=20")
    print("  --- по месяцам, 30 мин ---")
    for m in sorted(d['month'].unique()): rep(d[d['month']==m],6,m)
print("\n  net = excess - 19 пт (комиссия 15 + проскальзывание 4).")
print("  Эдж есть только если net>0 И |t|>2.")
