#!/usr/bin/env python3
"""Анализ путей: кривая выхода по барам, модальный бар максимума, порядок MFE/MAE."""
import numpy as np, pandas as pd, sqlite3
from math import sqrt
from statistics import NormalDist

p=pd.read_csv('/home/kalian/moexbot/yur_paths.csv',parse_dates=['bar_ts','entry_time','bar_time'])
conn=sqlite3.connect('/home/kalian/moexbot/futoi.db')
c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol='SiZ6' AND period='5min' ORDER BY begin",conn,parse_dates=['begin'])
conn.close()
O=c['open'].to_numpy(float);H=c['high'].to_numpy(float);L=c['low'].to_numpy(float);C=c['close'].to_numpy(float)
BEG=c['begin'].tolist(); NT=48; BONF=NormalDist().inv_cdf(1-0.05/(2*NT))
print(f"Порог Бонферрони ({NT} тестов): |t_day|>{BONF:.2f}\n")

def view(df,sgn):
    d=df.copy()
    if sgn<0:
        d['fav'],d['adv']=df['adv'].values,df['fav'].values
        d['close_pnl']=-df['close_pnl'].values
    return d

for sig,sgn,name in [('YUR_SHORT_BUILD',-1,'SB->SHORT'),('YUR_LIMIT_BUY_ABSORPTION',1,'BA->LONG'),('YUR_LIMIT_BUY_ABSORPTION',-1,'BA->SHORT')]:
    d=view(p[p['signal']==sig],sgn)
    g=d.groupby('bar_ts')
    ids=list(g.groups.keys())
    print("="*78); print(f"{name}   сделок: {len(ids)}"); print("="*78)
    # 1. порядок касания 50
    fav_first=adv_first=neither=0
    for _,grp in g:
        grp=grp.sort_values('offset')
        f=grp.index[grp['fav']>=50]; a=grp.index[grp['adv']>=50]
        fo=grp.loc[f[0],'offset'] if len(f) else 999
        ao=grp.loc[a[0],'offset'] if len(a) else 999
        if fo==999 and ao==999: neither+=1
        elif fo<=ao: fav_first+=1
        else: adv_first+=1
    n=len(ids)
    print(f"  КТО ПЕРВЫМ даёт 50 пт: в нашу {fav_first/n*100:.0f}%  против {adv_first/n*100:.0f}%  ни один {neither/n*100:.0f}%")
    # 2. модальный бар максимума
    best=g.apply(lambda x: x.loc[x['close_pnl'].idxmax(),'offset'])
    print(f"  Бар максимума close_pnl: медиана={best.median():.0f}  мода={best.mode().iloc[0]:.0f}  разброс IQR=[{best.quantile(.25):.0f};{best.quantile(.75):.0f}]")
    # 3. кривая выхода по барам + базлайн
    print(f"  {'бар':>4} {'мин':>5} {'сигнал net':>11} {'базлайн net':>12} {'t_day':>7}")
    base_idx=list(range(0,len(BEG)-NT,10))
    for k in [1,2,3,4,6,9,12,18,24,36,47]:
        sub=d[d['offset']==k]
        v=sub['close_pnl'].to_numpy(); days=sub['entry_time'].dt.date.to_numpy()
        if len(v)<5: continue
        gd=pd.Series(v).groupby(days).mean().to_numpy()
        t=gd.mean()/(gd.std(ddof=1)/sqrt(len(gd))) if len(gd)>2 and gd.std(ddof=1)>0 else float('nan')
        bs=[]
        for i in base_idx:
            j=i+k
            if j<len(BEG): bs.append(sgn*(C[j]-O[i]))
        bn=np.mean(bs)-19.0 if bs else float('nan')
        star=" ***" if abs(t)>BONF and v.mean()-19>0 else ""
        print(f"  {k:>4} {(k+1)*5:>5} {v.mean()-19:>+11.1f} {bn:>+12.1f} {t:>+7.2f}{star}")
print("\n'КТО ПЕРВЫМ' объясняет, почему стоп срабатывает раньше тейка.")
print("Кривая выхода: если ни один бар не даёт net>0 при |t|>порога — устойчивой точки выхода нет.")
