#!/usr/bin/env python3
"""Гипотеза накопления: плотность сигналов и объём набранных позиций -> ход цены. Только чтение."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
from statistics import NormalDist

DB='/home/kalian/moexbot/futoi.db'; SYM='SiZ6'; COST=19.0
LAG=2; WIN=30
conn=sqlite3.connect(DB)
c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
s=pd.read_sql_query("SELECT bar_ts,signal_type,delta_pos_long,delta_pos_short_raw,delta_total_oi,volume FROM yur_limit_absorption WHERE symbol=? AND status='production' ORDER BY bar_ts",conn,params=(SYM,),parse_dates=['bar_ts'])
conn.close()
BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=c['open'].to_numpy(float);H=c['high'].to_numpy(float);L=c['low'].to_numpy(float);C=c['close'].to_numpy(float)
MON=np.array([str(t.to_period('M')) for t in BEG]); N=len(BEG)
HOR=[12,24]
NT=2*2*3*2; BONF=NormalDist().inv_cdf(1-0.05/(2*NT))
TYPES=['YUR_SHORT_BUILD','YUR_LIMIT_BUY_ABSORPTION']

# причинные агрегаты: только сигналы с bar_ts в [T-WIN, T]
agg={}
for tp in TYPES:
    sub=s[s['signal_type']==tp].sort_values('bar_ts')
    ts=sub['bar_ts'].to_numpy()
    dl=sub['delta_pos_long'].to_numpy(float); ds=sub['delta_pos_short_raw'].to_numpy(float)
    doi=sub['delta_total_oi'].to_numpy(float)
    for j,t in enumerate(sub['bar_ts']):
        lo=sub['bar_ts'].searchsorted(t-pd.Timedelta(minutes=WIN), side='left')
        agg[(tp,t)]=dict(cnt=j-lo+1, cum_long=dl[lo:j+1].sum(),
                         cum_short=ds[lo:j+1].sum(), cum_oi=doi[lo:j+1].sum())

def path(e,k,sgn):
    if e+k>=N: return None
    hi=H[e:e+k].max(); lo=L[e:e+k].min(); p=O[e]
    mfe,mae=(hi-p,p-lo) if sgn>0 else (p-lo,hi-p)
    return mfe,mae,sgn*(C[e+k-1]-p)

def tday(v,days):
    if len(v)<5: return float('nan')
    g=pd.Series(v).groupby(days).mean().to_numpy()
    if len(g)<3 or g.std(ddof=1)==0: return float('nan')
    return g.mean()/(g.std(ddof=1)/sqrt(len(g)))

print(f"Лаг входа {LAG*5} мин, окно накопления {WIN} мин назад (причинно).")
print(f"Первичных тестов {NT}, порог |t_day|>{BONF:.2f}. Издержки {COST} пт.\n")

for tp in TYPES:
    sub=s[s['signal_type']==tp]
    recs=[]
    for r in sub.itertuples(index=False):
        i=idx.get(r.bar_ts)
        if i is None: continue
        e=i+LAG
        if e+max(HOR)>=N: continue
        a=agg[(tp,r.bar_ts)]
        rec=dict(e=e,day=BEG[e].date(),mon=MON[e],**a)
        for sgn in (1.0,-1.0):
            for k in HOR:
                pp=path(e,k,sgn)
                if pp is None: continue
                rec[f'mfe_{int(sgn)}_{k}']=pp[0]; rec[f'mae_{int(sgn)}_{k}']=pp[1]; rec[f'pnl_{int(sgn)}_{k}']=pp[2]
        recs.append(rec)
    d=pd.DataFrame(recs)
    if d.empty: continue
    d['bucket']=pd.cut(d['cnt'],[0,1,2,999],labels=['1','2','3+'])
    base=[i for i in range(0,N-max(HOR),10) if MON[i]==d['mon'].iloc[len(d)//2]]
    print("="*100); print(f"{tp}   сигналов: {len(d)}"); print("="*100)
    for sgn,dn in ((-1.0,'SHORT'),(1.0,'LONG')):
        si=str(int(sgn))
        print(f"\n  --- направление {dn} ---")
        print(f"  {'бакет':<7}{'n':>5}{'MFE_med':>9}{'MAE_med':>9}{'MFE/MAE':>9}{'net60':>8}{'t60':>7}{'net120':>9}{'t120':>7}")
        for b in ['1','2','3+']:
            g=d[d['bucket']==b]
            if len(g)<5: print(f"  {b:<7}{len(g):>5}  мало"); continue
            mf=g[f'mfe_{si}_12'].median(); ma=g[f'mae_{si}_12'].median()
            v60=g[f'pnl_{si}_12'].to_numpy(); v120=g[f'pnl_{si}_24'].to_numpy()
            t60=tday(v60,g['day'].to_numpy()); t120=tday(v120,g['day'].to_numpy())
            s60=" *" if abs(t60)>BONF and v60.mean()-COST>0 else ""
            s120=" *" if abs(t120)>BONF and v120.mean()-COST>0 else ""
            print(f"  {b:<7}{len(g):>5}{mf:>9.0f}{ma:>9.0f}{mf/ma if ma else 0:>9.2f}{v60.mean()-COST:>+8.1f}{t60:>+7.2f}{s60}{v120.mean()-COST:>+9.1f}{t120:>+7.2f}{s120}")
        bm=np.array([path(i,12,sgn) for i in base if path(i,12,sgn) is not None])
        if len(bm): print(f"  {'базлайн':<7}{len(bm):>5}{np.median(bm[:,0]):>9.0f}{np.median(bm[:,1]):>9.0f}{np.median(bm[:,0])/np.median(bm[:,1]):>9.2f}{bm[:,2].mean()-COST:>+8.1f}")
    # вторичный блок: терцили накопленных контрактов
    key='cum_short' if tp=='YUR_SHORT_BUILD' else 'cum_long'
    d['mag']=d[key].abs()
    try:
        d['terc']=pd.qcut(d['mag'],3,labels=['слабое','среднее','сильное'],duplicates='drop')
        print(f"\n  --- ВТОРИЧНО: терцили |накопленных контрактов| ({key}) ---")
        for b in d['terc'].cat.categories:
            g=d[d['terc']==b]
            if len(g)<5: continue
            for sgn,dn in ((-1.0,'SHORT'),(1.0,'LONG')):
                si=str(int(sgn)); v=g[f'pnl_{si}_12'].to_numpy()
                mf=g[f'mfe_{si}_12'].median(); ma=g[f'mae_{si}_12'].median()
                print(f"    {str(b):<9}{dn:<6} n={len(g):>3} медиана|cum|={g['mag'].median():>8.0f} MFE/MAE={mf/ma if ma else 0:>5.2f} net60={v.mean()-COST:>+7.1f} t={tday(v,g['day'].to_numpy()):>+5.2f}")
    except Exception as ex:
        print("  терцили не построены:",ex)
print("\nКлюч: растёт ли MFE/MAE с плотностью/объёмом? Если да — есть смысл оптимизировать выход на плотном подмножестве.")
