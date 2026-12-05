#!/usr/bin/env python3
"""Сигнал = волатильность или направление? Базлайн MAE + дневная агрегация. Только чтение."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
DB='/home/kalian/moexbot/futoi.db'; SYM='SiZ6'
conn=sqlite3.connect(DB)
c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
s=pd.read_sql_query("SELECT bar_ts,signal_type FROM yur_limit_absorption WHERE symbol=? AND status='production'",conn,params=(SYM,),parse_dates=['bar_ts'])
conn.close()
BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=c['open'].to_numpy(float); H=c['high'].to_numpy(float); L=c['low'].to_numpy(float)
MON=np.array([str(t.to_period('M')) for t in BEG]); LAG=1

def mm(e,k,sgn):
    hi=H[e:e+k].max(); lo=L[e:e+k].min(); p=O[e]
    return (hi-p,p-lo) if sgn>0 else (p-lo,hi-p)

for tp,sgn,name in [('YUR_SHORT_BUILD',-1.0,'SB->SHORT'),('YUR_LIMIT_BUY_ABSORPTION',1.0,'BA->LONG')]:
    sig=s[s['signal_type']==tp]
    ent=[idx[r.bar_ts]+LAG for r in sig.itertuples(index=False) if r.bar_ts in idx]
    print("="*76); print(name); print("="*76)
    for k in (12,24,48):
        ok=[e for e in ent if e+k<=len(BEG)]
        if len(ok)<5: continue
        mon=MON[ok[len(ok)//2]]
        base=[i for i in range(len(BEG)-k) if MON[i]==mon]
        f=np.array([mm(e,k,sgn) for e in ok]); b=np.array([mm(i,k,sgn) for i in base])
        print(f"\n--- {k*5} мин, месяц {mon} | сигналов {len(ok)}, базлайн {len(base)} ---")
        print(f"  MFE  сигнал медиана={np.median(f[:,0]):6.0f}  базлайн={np.median(b[:,0]):6.0f}  отношение={np.median(f[:,0])/np.median(b[:,0]):.2f}")
        print(f"  MAE  сигнал медиана={np.median(f[:,1]):6.0f}  базлайн={np.median(b[:,1]):6.0f}  отношение={np.median(f[:,1])/np.median(b[:,1]):.2f}")
        print(f"  диапазон (MFE+MAE): сигнал={np.median(f.sum(axis=1)):6.0f}  базлайн={np.median(b.sum(axis=1)):6.0f}  отношение={np.median(f.sum(axis=1))/np.median(b.sum(axis=1)):.2f}")
        # дневная агрегация превышения доли MFE>=50
        sd=pd.DataFrame({'d':[BEG[e].date() for e in ok],'v':(f[:,0]>=50).astype(float)})
        bd=pd.DataFrame({'d':[BEG[i].date() for i in base],'v':(b[:,0]>=50).astype(float)})
        a=sd.groupby('d')['v'].mean(); bb=bd.groupby('d')['v'].mean()
        j=pd.concat([a.rename('sig'),bb.rename('base')],axis=1).dropna()
        dif=(j['sig']-j['base']).to_numpy()
        t=dif.mean()/(dif.std(ddof=1)/sqrt(len(dif))) if len(dif)>2 else float('nan')
        print(f"  доля MFE>=50: сигнал={(f[:,0]>=50).mean()*100:.0f}%  базлайн={(b[:,0]>=50).mean()*100:.0f}%  разница по дням t={t:+.2f} (дней {len(dif)})")
print("\nЕсли MFE и MAE растут ОДИНАКОВО -> сигнал про волатильность, не про направление.")
print("Если MFE растёт, а MAE нет -> направленное преимущество.")
