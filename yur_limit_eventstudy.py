#!/usr/bin/env python3
"""Event-study YUR_SHORT_BUILD (primary) и BUY_ABSORPTION (secondary). Только чтение."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
from scipy import stats

DB='/home/kalian/moexbot/futoi.db'; SYM='SiZ6'
conn=sqlite3.connect(DB)
c=pd.read_sql_query("SELECT begin,open,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
s=pd.read_sql_query("SELECT bar_ts,signal_type FROM yur_limit_absorption WHERE symbol=? AND status='production' ORDER BY bar_ts",conn,params=(SYM,),parse_dates=['bar_ts'])
conn.close()

BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=c['open'].to_numpy(float); C=c['close'].to_numpy(float)
MON=[t.to_period('M') for t in BEG]
HOR=[3,6,12,24]; COST=19.0
BONF=float(stats.norm.ppf(1-0.05/(2*8)))

base={}
for k in HOR:
    per={}
    for i in range(len(BEG)-1):
        j=idx.get(BEG[i]+pd.Timedelta(minutes=5*(k-1)))
        if j is not None: per.setdefault(MON[i],[]).append(C[j]-O[i])
    base[k]={m:float(np.mean(v)) for m,v in per.items()}

def build(sig_type, sgn, lag):
    rows=[]
    sub=s[s['signal_type']==sig_type]
    for r in sub.itertuples(index=False):
        i=idx.get(r.bar_ts)
        if i is None: continue
        e=i+lag
        if e>=len(BEG): continue
        rec={'day':BEG[e].date(),'month':str(MON[e])}
        for k in HOR:
            j=idx.get(BEG[e]+pd.Timedelta(minutes=5*(k-1)))
            b=base[k].get(MON[e])
            if j is None or b is None:
                rec[f'ex{k}']=None; continue
            rec[f'ex{k}']=sgn*((C[j]-O[e])-b)
        rows.append(rec)
    return pd.DataFrame(rows)

def report(d,k,label):
    x=pd.to_numeric(d[f'ex{k}'],errors='coerce')
    ok=x.notna()
    v=x[ok].to_numpy(); days=d.loc[ok,'day']
    if len(v)<5:
        print(f"  {label:<26} {k*5:>4}мин n={len(v):>3} мало"); return
    m=v.mean(); t_naive=m/(v.std(ddof=1)/sqrt(len(v)))
    g=pd.Series(v).groupby(days.values).mean().to_numpy()
    md=g.mean(); t_day=md/(g.std(ddof=1)/sqrt(len(g))) if len(g)>2 and g.std(ddof=1)>0 else float('nan')
    star=" *** ПРОШЛО" if abs(t_day)>BONF else ""
    print(f"  {label:<26} {k*5:>4}мин n={len(v):>3} дн={len(g):>3} excess={m:+7.1f} net={m-COST:+7.1f} t_naive={t_naive:+5.2f} t_day={t_day:+5.2f}{star}")

print(f"Порог Бонферрони (8 первичных тестов): |t_day| > {BONF:.2f}")
print(f"Свечей: {len(BEG)}, сигналов: {len(s)}")
for lag in (1,2):
    print(f"\n{'='*80}")
    print(f"PRIMARY: YUR_SHORT_BUILD -> SHORT, вход через {lag*5} мин после bar_ts")
    print('='*80)
    d=build('YUR_SHORT_BUILD',-1.0,lag)
    for k in HOR: report(d,k,"SHORT_BUILD")
    print("  --- по месяцам, 60 мин ---")
    for m in sorted(d['month'].unique()): report(d[d['month']==m],12,m)
for lag in (1,2):
    print(f"\n{'-'*80}")
    print(f"SECONDARY (exploratory): BUY_ABSORPTION -> LONG, вход через {lag*5} мин")
    print('-'*80)
    d=build('YUR_LIMIT_BUY_ABSORPTION',1.0,lag)
    for k in HOR: report(d,k,"BUY_ABSORPTION")
print("\n  net = excess - 19 пт (комиссия 15 + слип 4). Решает t_day, не t_naive.")
