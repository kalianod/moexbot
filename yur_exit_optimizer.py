#!/usr/bin/env python3
"""Bar-by-bar оптимизатор выходов. Train/test split. Только чтение БД + 1 CSV."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
from statistics import NormalDist

DB='/home/kalian/moexbot/futoi.db'; SYM='SiZ6'; COST=19.0
LAG=1; MAXHOLD=48; WAIT=24; TRAIN_END=pd.Timestamp('2026-11-01')
conn=sqlite3.connect(DB)
c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
s=pd.read_sql_query("SELECT bar_ts,signal_type FROM yur_limit_absorption WHERE symbol=? AND status='production' ORDER BY bar_ts",conn,params=(SYM,),parse_dates=['bar_ts'])
conn.close()
BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=c['open'].to_numpy(float); H=c['high'].to_numpy(float)
L=c['low'].to_numpy(float); C=c['close'].to_numpy(float)
N=len(BEG)

CONFIGS=[('T30/S60',30,60,None),('T50/S50',50,50,None),('T50/S100',50,100,None),
         ('T80/S80',80,80,None),('T100/S100',100,100,None),('T100/S200',100,200,None),
         ('TR50/S100',None,100,(50,False)),('TR80/S150',None,150,(80,True))]
ENTRIES=[('mkt',0),('lim50',50),('lim80',80)]
TYPES=['YUR_SHORT_BUILD','YUR_LIMIT_BUY_ABSORPTION']
DIRS=[(1.0,'LONG'),(-1.0,'SHORT')]
NT=len(TYPES)*len(DIRS)*len(ENTRIES)*len(CONFIGS)
BONF=NormalDist().inv_cdf(1-0.05/(2*NT))

def sim(e,sgn,D,take,stop,tr):
    if e>=N: return None
    p0=O[e]
    if D==0:
        E=p0; start=e
    else:
        lvl=p0-sgn*D; f=None
        for i in range(e,min(e+WAIT,N)):
            adv=(p0-L[i]) if sgn>0 else (H[i]-p0)
            if adv>=D: f=i; break
        if f is None: return (False,0.0,0)
        E=lvl; start=f+1
    if start>=N: return (D==0,0.0,0)
    peak=E; mfe=0.0
    for i in range(start,min(start+MAXHOLD,N)):
        adv=(E-L[i]) if sgn>0 else (H[i]-E)
        fav=(H[i]-E) if sgn>0 else (E-L[i])
        if adv>=stop: return (True,-float(stop),i-start+1)
        if tr is None:
            if fav>=take: return (True,float(take),i-start+1)
        else:
            dist,gate=tr
            peak=max(peak,H[i]) if sgn>0 else min(peak,L[i])
            run=(peak-E) if sgn>0 else (E-peak)
            if run>=dist or not gate:
                tsl=peak-dist if sgn>0 else peak+dist
                hit=(L[i]<=tsl) if sgn>0 else (H[i]>=tsl)
                if hit and run>0: return (True,sgn*(tsl-E),i-start+1)
        mfe=max(mfe,fav)
    j=min(start+MAXHOLD,N)-1
    return (True,sgn*(C[j]-E),min(MAXHOLD,N-start))

def tday(v,days):
    if len(v)<5: return float('nan')
    g=pd.Series(v).groupby(days).mean().to_numpy()
    if len(g)<3 or g.std(ddof=1)==0: return float('nan')
    return g.mean()/(g.std(ddof=1)/sqrt(len(g)))

base=[i for i in range(0,N-MAXHOLD-WAIT,10)]
rows=[]
for tp in TYPES:
    sig=s[s['signal_type']==tp]
    ent=[(idx[r.bar_ts]+LAG) for r in sig.itertuples(index=False) if r.bar_ts in idx]
    ent=[e for e in ent if e<N]
    for sgn,dn in DIRS:
        for en,D in ENTRIES:
            for cn,take,stop,tr in CONFIGS:
                res=[sim(e,sgn,D,take,stop,tr) for e in ent]
                keep=[(e,r) for e,r in zip(ent,res) if r is not None]
                if len(keep)<10: continue
                ee=np.array([k[0] for k in keep]); pv=np.array([k[1][1] for k in keep])
                dts=np.array([BEG[e].date() for e in ee])
                tr_m=dts<TRAIN_END.date(); te_m=~tr_m
                if tr_m.sum()<5 or te_m.sum()<5: continue
                ntr=pv[tr_m].mean()-COST; nte=pv[te_m].mean()-COST
                ttr=tday(pv[tr_m],dts[tr_m]); tte=tday(pv[te_m],dts[te_m])
                bres=[sim(i,sgn,D,take,stop,tr) for i in base]
                bp=np.array([r[1] for r in bres if r is not None])
                bn=bp.mean()-COST if len(bp) else float('nan')
                rows.append(dict(tp='SB' if tp=='YUR_SHORT_BUILD' else 'BA',dir=dn,
                    entry=en,exit=cn,n=len(pv),ntr=int(tr_m.sum()),nte=int(te_m.sum()),
                    train=ntr,test=nte,ttr=ttr,tte=tte,base=bn))

r=pd.DataFrame(rows)
r['cand']=(r['test']>0)&(r['train']>0)&(r['tte'].abs()>BONF)
r=r.sort_values('train',ascending=False)
print(f"Конфигураций: {len(r)} из {NT} | порог Бонферрони |t_day|>{BONF:.2f} | издержки {COST} пт")
print(f"TRAIN до {TRAIN_END.date()}, TEST после. MAXHOLD={MAXHOLD*5}мин, ожидание лимита={WAIT*5}мин\n")
print("=== ТОП-20 ПО TRAIN (оптимум ищем здесь) ===")
print(f"{'тип':<3}{'напр':<6}{'вход':<7}{'выход':<11}{'n':>4}{'ntr':>5}{'nte':>5}{'TRAIN':>8}{'TEST':>8}{'t_tr':>7}{'t_te':>7}{'базлайн':>9}")
for _,x in r.head(20).iterrows():
    print(f"{x['tp']:<3}{x['dir']:<6}{x['entry']:<7}{x['exit']:<11}{x['n']:>4}{x['ntr']:>5}{x['nte']:>5}{x['train']:>+8.1f}{x['test']:>+8.1f}{x['ttr']:>+7.2f}{x['tte']:>+7.2f}{x['base']:>+9.1f}")
print("\n=== КАНДИДАТЫ (train>0 И test>0 И |t_te|>порог) ===")
cd=r[r['cand']]
if len(cd):
    print(cd[['tp','dir','entry','exit','n','train','test','ttr','tte','base']].to_string(index=False))
else:
    print("НЕТ. Оптимум train не подтверждается на test.")
print(f"\nДеградация train->test у топ-10: {(r.head(10)['test']-r.head(10)['train']).mean():+.1f} пт в среднем")

# --- полный путь каждой сделки для ручного разбора ---
paths=[]
for tp,sgn in [('YUR_SHORT_BUILD',-1.0),('YUR_LIMIT_BUY_ABSORPTION',1.0)]:
    for rr in s[s['signal_type']==tp].itertuples(index=False):
        i0=idx.get(rr.bar_ts)
        if i0 is None: continue
        e=i0+LAG
        if e+MAXHOLD>=N: continue
        E=O[e]; mfe=0.0; mae=0.0
        for k in range(MAXHOLD):
            i=e+k
            fav=(H[i]-E) if sgn>0 else (E-L[i])
            adv=(E-L[i]) if sgn>0 else (H[i]-E)
            mfe=max(mfe,fav); mae=max(mae,adv)
            paths.append(dict(signal=tp,bar_ts=rr.bar_ts,dir='LONG' if sgn>0 else 'SHORT',
                entry_time=BEG[e],entry=E,offset=k,bar_time=BEG[i],
                high=H[i],low=L[i],close=C[i],fav=fav,adv=adv,mfe=mfe,mae=mae,
                close_pnl=sgn*(C[i]-E)))
pd.DataFrame(paths).to_csv('/home/kalian/moexbot/yur_paths.csv',index=False)
print(f"\nПуть каждой сделки: yur_paths.csv ({len(paths)} строк)")
print("Колонки: offset=номер бара от входа, fav/adv=ход в нашу/против, mfe/mae=накопленный максимум, close_pnl=PnL если выйти на этом баре.")
