#!/usr/bin/env python3
"""Кросс-секционная проверка ОДНОЙ пре-registered гипотезы на CRZ6. Только чтение."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
from statistics import NormalDist

DB='/home/kalian/moexbot/futoi.db'; LAG=2; HOLD=12; WIN=30
BONF=NormalDist().inv_cdf(1-0.05/(2*2))
conn=sqlite3.connect(DB)
sig_all=pd.read_sql_query("SELECT symbol,bar_ts FROM yur_limit_absorption WHERE signal_type='YUR_LIMIT_BUY_ABSORPTION' AND status='production' ORDER BY symbol,bar_ts",conn,parse_dates=['bar_ts'])
print(f"Пре-registered: BA cnt>=2 -> SHORT, вход +{LAG*5}мин, выход через {HOLD*5}мин.")
print(f"Тестов 2 (плотные + контроль одиночные), порог |t_day| > {BONF:.2f}\n")

def tday(v,days):
    if len(v)<5: return float('nan'),0
    g=pd.Series(v).groupby(days).mean().to_numpy()
    if len(g)<3 or g.std(ddof=1)==0: return float('nan'),len(g)
    return g.mean()/(g.std(ddof=1)/sqrt(len(g))), len(g)

for SYM in ['CRZ6','SiZ6']:
    c=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(SYM,),parse_dates=['begin'])
    if c.empty: print(f"{SYM}: свечей нет"); continue
    BEG=c['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
    O=c['open'].to_numpy(float);H=c['high'].to_numpy(float);L=c['low'].to_numpy(float);C=c['close'].to_numpy(float)
    MON=np.array([str(t.to_period('M')) for t in BEG]); N=len(BEG)
    sub=sig_all[sig_all['symbol']==SYM].sort_values('bar_ts').reset_index(drop=True)
    bts=sub['bar_ts']
    recs=[]
    for j,t in enumerate(bts):
        lo=bts.searchsorted(t-pd.Timedelta(minutes=WIN),side='left')
        cnt=j-lo+1
        i=idx.get(t)
        if i is None: continue
        e=i+LAG
        if e+HOLD>=N: continue
        p=O[e]; hi=H[e:e+HOLD].max(); lo_=L[e:e+HOLD].min()
        recs.append(dict(cnt=cnt,dense=cnt>=2,day=BEG[e].date(),mon=MON[e],
                         gross=-(C[e+HOLD-1]-p), mfe=p-lo_, mae=hi-p))
    d=pd.DataFrame(recs)
    if d.empty: print(f"{SYM}: нет наблюдений"); continue
    print("="*84)
    print(f"{SYM}   свечей {N}, BA-сигналов с входом {len(d)}   цена {C.min():.4f}..{C.max():.4f}, медианный диапазон бара {np.median(H-L):.4f}")
    print("="*84)
    mon_mode=d['mon'].mode().iloc[0]
    base=[i for i in range(0,N-HOLD,10) if MON[i]==mon_mode]
    bg=np.array([-(C[i+HOLD-1]-O[i]) for i in base])
    bmfe=np.array([O[i]-L[i:i+HOLD].min() for i in base]); bmae=np.array([H[i:i+HOLD].max()-O[i] for i in base])
    print(f"  БАЗЛАЙН ({mon_mode}, n={len(bg)}): gross={bg.mean():+.2f}  MFE_med={np.median(bmfe):.2f} MAE_med={np.median(bmae):.2f} MFE/MAE={np.median(bmfe)/np.median(bmae):.2f}")
    print(f"  {'подмножество':<22}{'n':>5}{'дней':>6}{'gross':>9}{'vs базлайн':>12}{'MFE/MAE':>9}{'t_day':>8}")
    for lbl,mask in [('ПЛОТНЫЕ cnt>=2',d['dense']),('контроль cnt==1',~d['dense'])]:
        g=d[mask]
        if len(g)<5: print(f"  {lbl:<22}{len(g):>5}  мало"); continue
        v=g['gross'].to_numpy(); t,nd=tday(v,g['day'].to_numpy())
        r=g['mfe'].median()/g['mae'].median() if g['mae'].median()>0 else float('nan')
        star=" *** ПРОШЛО" if abs(t)>BONF and v.mean()>bg.mean() else ""
        print(f"  {lbl:<22}{len(g):>5}{nd:>6}{v.mean():>+9.2f}{v.mean()-bg.mean():>+12.2f}{r:>9.2f}{t:>+8.2f}{star}")
    print("  --- согласованность половин (плотные) ---")
    for lbl,mask in [('октябрь',d['dense']&(d['mon']=='2026-10')),('ноябрь',d['dense']&(d['mon']=='2026-11'))]:
        g=d[mask]
        if len(g)<5: print(f"    {lbl:<10}{len(g):>4}  мало"); continue
        v=g['gross'].to_numpy(); t,nd=tday(v,g['day'].to_numpy())
        print(f"    {lbl:<10}n={len(g):>4} дней={nd:>3} gross={v.mean():>+8.2f} t={t:>+6.2f}")
    print(f"  Порог безубытка = gross плотных. Сравните с фактической комиссией CRZ6 в пунктах.\n")
conn.close()
print("SiZ6 приведён СПРАВОЧНО (выборка обнаружения). Подтверждением считается только CRZ6.")
