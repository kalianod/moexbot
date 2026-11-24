#!/usr/bin/env python3
"""Event-study: информативность сигнала squeeze сверх дрейфа. Только чтение БД."""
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
H=c['begin'].dt.hour.to_numpy(); MI=c['begin'].dt.minute.to_numpy()
ADX=c['adx'].to_numpy(float)
HOR=[1,3,6,12,24]

def fwd(i,k):
    j=idx.get(BEG[i]+pd.Timedelta(minutes=5*(k-1)))
    return None if j is None else C[j]-O[i]

base={}
for k in HOR:
    per={}
    for i in range(len(BEG)-1):
        v=fwd(i,k)
        if v is not None: per.setdefault(MON[i],[]).append(v)
    base[k]={m:float(np.mean(v)) for m,v in per.items()}

rows=[]
for r in s.itertuples(index=False):
    T=r.bar_ts
    if not (r.first_seen.date().isoformat()==PATCH or r.first_seen<=T): continue
    i=idx.get(T)
    if i is None or i<15: continue
    sgn=1.0 if r.direction=='LONG' else -1.0
    rec={'month':str(MON[i]),'inwin':bool((10<=H[i]<19) and (H[i]*60+MI[i]<1135)),'adx':ADX[i-1]}
    for k in HOR:
        v=fwd(i,k); b=base[k].get(MON[i])
        rec[f'raw{k}']=None if v is None else sgn*v
        rec[f'ex{k}']=None if (v is None or b is None) else sgn*(v-b)
    rows.append(rec)

d=pd.DataFrame(rows)
def rep(sub,k,label):
    x=pd.to_numeric(sub[f'ex{k}'],errors='coerce').dropna().to_numpy()
    raw=pd.to_numeric(sub[f'raw{k}'],errors='coerce').dropna().to_numpy()
    if len(x)<3:
        print(f"  {label:<22} {k*5:>4}мин n={len(x):>3}  мало данных"); return
    m=x.mean(); sd=x.std(ddof=1); t=m/(sd/sqrt(len(x))) if sd>0 else float('nan')
    star=" <-- значимо" if abs(t)>2 else ""
    print(f"  {label:<22} {k*5:>4}мин n={len(x):>3} raw={raw.mean():+7.1f} excess={m:+7.1f} t={t:+5.2f}{star}")

print(f"Сигналов после фильтра доступности: {len(d)}")
print("\n=== ВСЕ СИГНАЛЫ (excess = сверх дрейфа месяца) ===")
for k in HOR: rep(d,k,"все сигналы")
print("\n=== ТОЛЬКО В ОКНЕ БОТА 10:00-18:50 ===")
for k in HOR: rep(d[d['inwin']],k,"окно бота")
print("\n=== ПО МЕСЯЦАМ, горизонт 30 мин ===")
for m in sorted(d['month'].unique()): rep(d[d['month']==m],6,m)
print("\n=== ADX-ФИЛЬТР на уровне сигнала ===")
for k in (6,12):
    rep(d[d['adx']>=20],k,f"ADX>=20")
    rep(d[d['adx']<20],k,f"ADX<20")
print("\n  |t|>2 -> сигнал информативен; |t|<2 -> не отличим от дрейфа месяца.")
