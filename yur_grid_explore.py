#!/usr/bin/env python3
"""Разведка: YUR_SHORT_BUILD / BUY_ABSORPTION x LONG/SHORT x лаги x горизонты. Только чтение."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
from statistics import NormalDist

DB='/home/kalian/moexbot/futoi.db'; SYM='SiZ6'
conn=sqlite3.connect(DB)
c=pd.read_sql_query("SELECT begin,open,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
s=pd.read_sql_query("SELECT bar_ts,signal_type FROM yur_limit_absorption WHERE symbol=? AND status='production' ORDER BY bar_ts",conn,params=(SYM,),parse_dates=['bar_ts'])
conn.close()

BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=c['open'].to_numpy(float); C=c['close'].to_numpy(float)
MON=[t.to_period('M') for t in BEG]
HOR=[3,6,12,24,48]; LAGS=[1,2,3]; COST=19.0
TYPES=['YUR_SHORT_BUILD','YUR_LIMIT_BUY_ABSORPTION']
NTESTS=len(TYPES)*2*len(LAGS)*len(HOR)
BONF=NormalDist().inv_cdf(1-0.05/(2*NTESTS))
SPLIT=pd.Timestamp('2026-11-01')

base={}
for k in HOR:
    per={}
    for i in range(len(BEG)-1):
        j=idx.get(BEG[i]+pd.Timedelta(minutes=5*(k-1)))
        if j is not None: per.setdefault(MON[i],[]).append(C[j]-O[i])
    base[k]={m:float(np.mean(v)) for m,v in per.items()}

def series(sig,sgn,lag,k):
    out=[]
    for r in sig.itertuples(index=False):
        i=idx.get(r.bar_ts)
        if i is None: continue
        e=i+lag
        if e>=len(BEG): continue
        j=idx.get(BEG[e]+pd.Timedelta(minutes=5*(k-1)))
        b=base[k].get(MON[e])
        if j is None or b is None: continue
        out.append((BEG[e], sgn*((C[j]-O[e])-b)))
    return pd.DataFrame(out,columns=['t','ex'])

def tday(d):
    if len(d)<5: return float('nan'),0,float('nan')
    g=d.groupby(d['t'].dt.date)['ex'].mean().to_numpy()
    if len(g)<3 or g.std(ddof=1)==0: return float('nan'),len(g),g.mean()
    return g.mean()/(g.std(ddof=1)/sqrt(len(g))), len(g), g.mean()

rows=[]
for tp in TYPES:
    sig=s[s['signal_type']==tp]
    for sgn,dname in ((1.0,'LONG'),(-1.0,'SHORT')):
        for lag in LAGS:
            for k in HOR:
                d=series(sig,sgn,lag,k)
                if len(d)<5: continue
                m=d['ex'].mean(); tn=m/(d['ex'].std(ddof=1)/sqrt(len(d)))
                td,nd,_=tday(d)
                a=d[d['t']<SPLIT]; b=d[d['t']>=SPLIT]
                _,_,ma=tday(a); _,_,mb=tday(b)
                ok = (not np.isnan(ma)) and (not np.isnan(mb)) and ma>0 and mb>0
                rows.append(dict(tp='SB' if tp=='YUR_SHORT_BUILD' else 'BA',dir=dname,
                    lag=lag*5,hor=k*5,n=len(d),nd=nd,ex=m,net=m-COST,tn=tn,td=td,
                    oct=ma,nov=mb,cons=ok))

r=pd.DataFrame(rows)
r['pass']=(r['td'].abs()>BONF) & r['cons']
r=r.sort_values('td',ascending=False)
print(f"Тестов: {NTESTS} | порог Бонферрони |t_day| > {BONF:.2f} | ожидается ложных при alpha=0.05: {NTESTS*0.05:.1f}")
print(f"Свечей: {len(BEG)} | сигналов: {len(s)} | сплит половин: {SPLIT.date()}")
print()
print(f"{'тип':<3} {'напр':<6} {'лаг':>4} {'гор':>5} {'n':>4} {'дн':>4} {'excess':>8} {'net':>8} {'t_nv':>6} {'t_day':>6} {'окт':>7} {'ноя':>7} {'согл':>5} {'ПРОШЛО':>7}")
print("-"*104)
for _,x in r.iterrows():
    print(f"{x['tp']:<3} {x['dir']:<6} {x['lag']:>4} {x['hor']:>5} {x['n']:>4} {x['nd']:>4} {x['ex']:>+8.1f} {x['net']:>+8.1f} {x['tn']:>+6.2f} {x['td']:>+6.2f} {x['oct']:>+7.1f} {x['nov']:>+7.1f} {('да' if x['cons'] else 'нет'):>5} {('***' if x['pass'] else ''):>7}")
print("-"*104)
cand=r[r['pass']]
print(f"\nКАНДИДАТОВ (порог + согласованность половин): {len(cand)}")
if len(cand):
    print(cand[['tp','dir','lag','hor','n','net','td','oct','nov']].to_string(index=False))
    print("\nЭто ГИПОТЕЗЫ. Подтверждение: причинный пересчёт + SiU6 + форвард.")
else:
    print("Ни одна ячейка не прошла порог и согласованность одновременно.")
print("\nSB=YUR_SHORT_BUILD, BA=YUR_LIMIT_BUY_ABSORPTION. net = excess - 19 пт издержек.")
