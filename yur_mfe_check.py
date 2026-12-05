#!/usr/bin/env python3
"""MFE/MAE после YUR-сигналов vs базлайн + матожидание тейк/стоп. Только чтение."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
from statistics import NormalDist

DB='/home/kalian/moexbot/futoi.db'; SYM='SiZ6'; COST=19.0
conn=sqlite3.connect(DB)
c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
s=pd.read_sql_query("SELECT bar_ts,signal_type FROM yur_limit_absorption WHERE symbol=? AND status='production' ORDER BY bar_ts",conn,params=(SYM,),parse_dates=['bar_ts'])
conn.close()
BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=c['open'].to_numpy(float); H=c['high'].to_numpy(float)
L=c['low'].to_numpy(float); C=c['close'].to_numpy(float)
MON=np.array([str(t.to_period('M')) for t in BEG])
HORS=[12,24,48]; LAG=1
PAIRS=[(50,50),(50,100),(50,150),(100,100),(30,60)]
NTESTS=2*len(HORS)*len(PAIRS); BONF=NormalDist().inv_cdf(1-0.05/(2*NTESTS))

def mfe_mae(e,k,sgn):
    hi=H[e:e+k].max(); lo=L[e:e+k].min(); p=O[e]
    if sgn>0: return hi-p, p-lo
    return p-lo, hi-p

def path_pnl(e,k,sgn,take,stop):
    p=O[e]
    for i in range(e,min(e+k,len(BEG))):
        adv = (p-L[i]) if sgn>0 else (H[i]-p)
        fav = (H[i]-p) if sgn>0 else (p-L[i])
        if adv>=stop: return -stop          # консервативно: стоп первым
        if fav>=take: return take
    return sgn*(C[min(e+k,len(BEG))-1]-p)

print(f"Порог Бонферрони ({NTESTS} тестов): |t_day| > {BONF:.2f}\n")
for tp,sgn,name in [('YUR_SHORT_BUILD',-1.0,'SB->SHORT'),('YUR_LIMIT_BUY_ABSORPTION',1.0,'BA->LONG')]:
    sig=s[s['signal_type']==tp]
    ent=[idx[r.bar_ts]+LAG for r in sig.itertuples(index=False) if r.bar_ts in idx and idx[r.bar_ts]+LAG<len(BEG)]
    print("="*88); print(f"{name}   сигналов с входом: {len(ent)}"); print("="*88)
    for k in HORS:
        ok=[e for e in ent if e+k<=len(BEG)]
        if len(ok)<5: continue
        f=np.array([mfe_mae(e,k,sgn) for e in ok]); mfe,mae=f[:,0],f[:,1]
        allidx=[i for i in range(len(BEG)-k) if MON[i]==MON[ok[len(ok)//2]]]
        bf=np.array([mfe_mae(i,k,sgn)[0] for i in allidx])
        raw=np.array([sgn*(C[e+k-1]-O[e]) for e in ok])
        print(f"\n--- горизонт {k*5} мин (n={len(ok)}) ---")
        print(f"  MFE: медиана={np.median(mfe):.0f}  среднее={mfe.mean():.0f}  доля>=50: {(mfe>=50).mean()*100:.0f}%  доля>=100: {(mfe>=100).mean()*100:.0f}%")
        print(f"  БАЗЛАЙН (все бары месяца, n={len(bf)}): медиана={np.median(bf):.0f}  доля>=50: {(bf>=50).mean()*100:.0f}%  доля>=100: {(bf>=100).mean()*100:.0f}%")
        print(f"  MAE: медиана={np.median(mae):.0f}  среднее={mae.mean():.0f}")
        print(f"  RAW к концу горизонта: среднее={raw.mean():+.1f} пт (без вычета дрейфа)")
        print(f"  {'тейк/стоп':<12} {'PnL/сделку':>11} {'net':>8} {'win%':>6} {'t_day':>7}")
        for take,stop in PAIRS:
            v=np.array([path_pnl(e,k,sgn,take,stop) for e in ok])
            days=np.array([BEG[e].date() for e in ok])
            g=pd.Series(v).groupby(days).mean().to_numpy()
            t=g.mean()/(g.std(ddof=1)/sqrt(len(g))) if len(g)>2 and g.std(ddof=1)>0 else float('nan')
            star=" ***" if abs(t)>BONF and v.mean()-COST>0 else ""
            print(f"  {str(take)+'/'+str(stop):<12} {v.mean():>+11.1f} {v.mean()-COST:>+8.1f} {(v>0).mean()*100:>5.0f}% {t:>+7.2f}{star}")
print("\nMFE = макс. ход в нашу сторону, MAE = против. Базлайн = случайный вход в том же месяце.")
print("Консервативно: если тейк и стоп задеты в одном баре — считаем стоп.")
