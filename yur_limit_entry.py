#!/usr/bin/env python3
"""Лимитный вход ПРОТИВ сигнала на D пунктов, затем тейк/стоп. Сравнение с базлайном."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
from statistics import NormalDist
DB='/home/kalian/moexbot/futoi.db'; SYM='SiZ6'; COST=19.0
conn=sqlite3.connect(DB)
c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
s=pd.read_sql_query("SELECT bar_ts,signal_type FROM yur_limit_absorption WHERE symbol=? AND status='production'",conn,params=(SYM,),parse_dates=['bar_ts'])
conn.close()
BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=c['open'].to_numpy(float); H=c['high'].to_numpy(float)
L=c['low'].to_numpy(float); C=c['close'].to_numpy(float)
MON=np.array([str(t.to_period('M')) for t in BEG])
LAG=1; WAIT=24; HOLD=24
DISTS=[30,50,80,100]; PAIRS=[(50,100),(100,100)]
NT=len(DISTS)*len(PAIRS)*2; BONF=NormalDist().inv_cdf(1-0.05/(2*NT))

def sim(e,sgn,D,take,stop):
    """Возвращает (filled, pnl). Лимит на D против сигнала, ждём WAIT баров, держим HOLD."""
    if e+WAIT+HOLD>=len(BEG): return None
    p0=O[e]; lvl=p0+sgn*(-D)   # SHORT: выше p0; LONG: ниже p0
    f=None
    for i in range(e,e+WAIT):
        if (sgn<0 and H[i]>=lvl) or (sgn>0 and L[i]<=lvl): f=i; break
    if f is None: return (False,0.0)
    E=lvl
    for i in range(f+1,min(f+1+HOLD,len(BEG))):
        adv=(E-L[i]) if sgn>0 else (H[i]-E)
        fav=(H[i]-E) if sgn>0 else (E-L[i])
        if adv>=stop: return (True,-float(stop))
        if fav>=take: return (True,float(take))
    j=min(f+HOLD,len(BEG)-1)
    return (True, sgn*(C[j]-E))

print(f"Тестов {NT}, порог |t_day|>{BONF:.2f}. Ожидание лимита {WAIT*5}мин, удержание {HOLD*5}мин.")
for tp,sgn,name in [('YUR_SHORT_BUILD',-1.0,'SB->SHORT'),('YUR_LIMIT_BUY_ABSORPTION',1.0,'BA->LONG')]:
    sig=s[s['signal_type']==tp]
    ent=[idx[r.bar_ts]+LAG for r in sig.itertuples(index=False) if r.bar_ts in idx]
    mon=MON[ent[len(ent)//2]]
    base=[i for i in range(0,len(BEG)-WAIT-HOLD,3) if MON[i]==mon]
    print("\n"+"="*94); print(f"{name}  сигналов={len(ent)}  базлайн={len(base)} баров месяца {mon}"); print("="*94)
    print(f"{'D':>4} {'тейк/стоп':>10} {'fill%':>6} {'PnL/fill':>9} {'net/fill':>9} {'net/сигнал':>11} {'t_day':>7} {'базлайн net/fill':>17}")
    for D in DISTS:
        for take,stop in PAIRS:
            res=[sim(e,sgn,D,take,stop) for e in ent]; res=[r for r in res if r is not None]
            if len(res)<10: continue
            fill=np.array([r[0] for r in res]); pnl=np.array([r[1] for r in res])
            fr=fill.mean(); pf=pnl[fill].mean() if fill.sum()>0 else 0.0
            ps=pnl.mean()
            days=np.array([BEG[e].date() for e in ent[:len(res)]])
            g=pd.Series(pnl).groupby(days).mean().to_numpy()
            t=g.mean()/(g.std(ddof=1)/sqrt(len(g))) if len(g)>2 and g.std(ddof=1)>0 else float('nan')
            bres=[sim(i,sgn,D,take,stop) for i in base]; bres=[r for r in bres if r is not None]
            bf=np.array([r[0] for r in bres]); bp=np.array([r[1] for r in bres])
            bpf=bp[bf].mean() if bf.sum()>0 else 0.0
            star=" ***" if abs(t)>BONF and ps-COST>0 else ""
            print(f"{D:>4} {str(take)+'/'+str(stop):>10} {fr*100:>5.0f}% {pf:>+9.1f} {pf-COST:>+9.1f} {ps-COST:>+11.1f} {t:>+7.2f} {bpf-COST:>+17.1f}{star}")
print("\nnet/fill = на исполненную сделку. net/сигнал = на сигнал (неисполненные = 0).")
print("Ключ: net/fill сигнала должен быть ЗАМЕТНО выше базлайна, иначе это просто mean-reversion.")
