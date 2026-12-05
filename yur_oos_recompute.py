#!/usr/bin/env python3
"""Причинный пересчёт BUY_ABSORPTION из сырых данных. Валидация на SiZ6, затем OOS на SiU6."""
import sqlite3, numpy as np, pandas as pd
from math import sqrt
from statistics import NormalDist

DB='/home/kalian/moexbot/futoi.db'; LAG=2; HOLD=12; WIN=30; COST=6.0
BONF=NormalDist().inv_cdf(1-0.05/(2*2))
conn=sqlite3.connect(DB)

def _mkdt(df):
    d=df['tradedate'].astype(str).str.strip()
    t=df['tradetime'].astype(str).str.strip().str.split('.').str[0]
    return pd.to_datetime(d+' '+t, format='%Y-%m-%d %H:%M:%S', errors='coerce')

def recompute(sym):
    fut=pd.read_sql_query("SELECT tradedate,tradetime,pos_long,pos_short FROM futoi_data WHERE symbol=? AND clgroup='YUR' ORDER BY tradedate,tradetime",conn,params=(sym,))
    ts=pd.read_sql_query("SELECT tradedate,tradetime,vol,vol_b,vol_s FROM tradestats_data WHERE symbol=? ORDER BY tradedate,tradetime",conn,params=(sym,))
    cnd=pd.read_sql_query("SELECT begin,open,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",conn,params=(sym,),parse_dates=['begin'])
    if fut.empty or ts.empty or cnd.empty: return None,None
    fut['dt']=_mkdt(fut)
    fut=fut.dropna(subset=['dt'])
    ts['dt']=_mkdt(ts)
    ts=ts.dropna(subset=['dt'])
    cnd['dt']=cnd['begin']
    fut=fut.drop_duplicates('dt',keep='last').sort_values('dt')
    ts=ts.drop_duplicates('dt',keep='last').sort_values('dt')
    ts['delta']=ts['vol_b']-ts['vol_s']
    fut['delta_pos_long']=fut.groupby('tradedate')['pos_long'].diff()
    m=fut.merge(ts[['dt','vol','delta']],on='dt',how='inner').merge(cnd[['dt','close']],on='dt',how='left')
    m=m.sort_values('dt').reset_index(drop=True)
    m['prev_close']=m.groupby(m['dt'].dt.date)['close'].shift(1)
    m['price_change']=m['close']-m['prev_close']
    m['delta_share_pct']=m['delta'].abs()/m['vol'].replace(0,np.nan)*100
    buy=m[(m['delta']<0)&(m['delta_pos_long']>0)&(m['price_change']>0)&(m['vol']>=8000)&(m['delta_share_pct']>=20.0)].copy()
    return buy, cnd

def tday(v,days):
    if len(v)<5: return float('nan'),0
    g=pd.Series(v).groupby(days).mean().to_numpy()
    if len(g)<3 or g.std(ddof=1)==0: return float('nan'),len(g)
    return g.mean()/(g.std(ddof=1)/sqrt(len(g))),len(g)

print("=== БЛОК 1: ВАЛИДАЦИЯ ПЕРЕСЧЁТА на SiZ6 (ожидаем ~112 BA за 15.10-27.11) ===")
bZ,cZ=recompute('SiZ6')
prod=pd.read_sql_query("SELECT bar_ts FROM yur_limit_absorption WHERE symbol='SiZ6' AND signal_type='YUR_LIMIT_BUY_ABSORPTION' AND status='production'",conn,parse_dates=['bar_ts'])
if bZ is None: print("🛑 нет данных SiZ6"); raise SystemExit(1)
rz=set(bZ['dt']); rp=set(prod['bar_ts'])
print(f"  пересчитано всего: {len(rz)}   в продакшн-таблице: {len(rp)}")
print(f"  пересечение: {len(rz&rp)}   только в пересчёте: {len(rz-rp)}   только в продакшне: {len(rp-rz)}")
match=len(rz&rp)/max(len(rp),1)*100
print(f"  покрытие продакшна: {match:.1f}%")
    _ex=sorted(rz-rp)
    if _ex: print(f"  ДИАПАЗОН только-в-пересчёте: {_ex[0]} .. {_ex[-1]}  (n={len(_ex)})")
if match<80:
    print("🛑 Пересчёт НЕ воспроизводит продакшн (<80%). OOS не считаем — сначала разобраться.")
    print("  примеры только в продакшне:", sorted(rp-rz)[:5])
    print("  примеры только в пересчёте:", sorted(rz-rp)[:5])
    raise SystemExit(1)
print("  ✅ пересчёт признан достаточно точным\n")

print("=== БЛОК 2: OUT-OF-SAMPLE на SiU6 (06.07-14.09, вне выборки обнаружения) ===")
bU,cU=recompute('SiU6')
if bU is None or bU.empty: print("🛑 нет данных SiU6"); raise SystemExit(1)
BEG=cU['begin'].tolist(); idx={t:i for i,t in enumerate(BEG)}
O=cU['open'].to_numpy(float);H=cU['high'].to_numpy(float);L=cU['low'].to_numpy(float);C=cU['close'].to_numpy(float)
MON=np.array([str(t.to_period('M')) for t in BEG]); N=len(BEG)
bts=bU['dt'].reset_index(drop=True)
rr=[]
for j,t in enumerate(bts):
    lo=bts.searchsorted(t-pd.Timedelta(minutes=WIN),side='left'); cnt=j-lo+1
    i=idx.get(t)
    if i is None: continue
    e=i+LAG
    if e+HOLD>=N: continue
    p=O[e]
    rr.append(dict(cnt=cnt,dense=cnt>=2,day=BEG[e].date(),mon=MON[e],
                   gross=-(C[e+HOLD-1]-p),mfe=p-L[e:e+HOLD].min(),mae=H[e:e+HOLD].max()-p))
d=pd.DataFrame(rr)
print(f"  пересчитано BA: {len(bU)}   с достижимым входом: {len(d)}   плотных: {int(d['dense'].sum())}")
if len(d)<10: print("🛑 слишком мало наблюдений"); raise SystemExit(0)
mm=d['mon'].mode().iloc[0]
base=[i for i in range(0,N-HOLD,10) if MON[i]==mm]
bg=np.array([-(C[i+HOLD-1]-O[i]) for i in base])
print(f"  БАЗЛАЙН ({mm}, n={len(bg)}): gross={bg.mean():+.2f} пт")
print(f"  {'подмножество':<20}{'n':>5}{'дней':>6}{'gross':>9}{'net@6':>9}{'vs base':>9}{'MFE/MAE':>9}{'t_day':>8}")
for lbl,mask in [('ПЛОТНЫЕ cnt>=2',d['dense']),('контроль cnt==1',~d['dense'])]:
    g=d[mask]
    if len(g)<5: print(f"  {lbl:<20}{len(g):>5}  мало"); continue
    v=g['gross'].to_numpy(); t,nd=tday(v,g['day'].to_numpy())
    r=g['mfe'].median()/g['mae'].median() if g['mae'].median()>0 else float('nan')
    star=" *** ПРОШЛО" if abs(t)>BONF and v.mean()-COST>0 and v.mean()>bg.mean() else ""
    print(f"  {lbl:<20}{len(g):>5}{nd:>6}{v.mean():>+9.2f}{v.mean()-COST:>+9.2f}{v.mean()-bg.mean():>+9.2f}{r:>9.2f}{t:>+8.2f}{star}")
print("  --- по месяцам (плотные) ---")
for m in sorted(d['mon'].unique()):
    g=d[d['dense']&(d['mon']==m)]
    if len(g)<5: print(f"    {m}  n={len(g)}  мало"); continue
    v=g['gross'].to_numpy(); t,nd=tday(v,g['day'].to_numpy())
    print(f"    {m}  n={len(g):>4} дней={nd:>3} gross={v.mean():>+8.2f} net={v.mean()-COST:>+8.2f} t={t:>+6.2f}")
print(f"\n  Порог |t_day|>{BONF:.2f}. Издержки {COST} пт (комиссия 2 + слип 4).")
conn.close()
print("  Подтверждение = плотные: net>0, |t|>порог, лучше контроля, знак стабилен по месяцам.")
