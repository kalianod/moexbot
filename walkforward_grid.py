#!/usr/bin/env python3
"""Walk-forward + сетка ATR_MULT x ADX. Только чтение БД. Ботов не трогает."""
import io, contextlib
import numpy as np
import pandas as pd

BASE = '/home/kalian/moexbot/backtest_final_honest.py'

# --- загружаем ТОЛЬКО определения из валидированного скрипта (без его прогонов) ---
src = open(BASE, encoding='utf-8').read()
marker = 'print("Загрузка данных...")'
ns = {}
code = src[:src.index(marker)] if marker in src else src
exec(compile(code, BASE, 'exec'), ns)
load_data = ns['load_data']; compute_indicators = ns['compute_indicators']
slow_run = ns['run_backtest']

def fast_run(candles, signals, atr_mult, adx_thr, use_atr=True, use_adx=True):
    ts = candles['begin'].tolist(); n = len(ts)
    o = candles['open'].to_numpy(float); h = candles['high'].to_numpy(float)
    l = candles['low'].to_numpy(float);  c = candles['close'].to_numpy(float)
    atr = candles['atr'].to_numpy(float); adx = candles['adx'].to_numpy(float)
    hour = np.array([t.hour for t in ts]); minute = np.array([t.minute for t in ts])
    bmin = hour*60+minute; day = np.array([t.date() for t in ts])
    epoch = np.array([int(t.value)//10**9 for t in ts])
    prev_ts = [t - pd.Timedelta(minutes=5) for t in ts]
    sig = {}
    for r in signals.itertuples(index=False):
        sig.setdefault(r.bar_ts, (r.direction, r.first_seen))
    END=19; START=10; EOD=(END-1)*60+55; SLIP=2.0; COMM=15.0
    MDL=2; MDR=1000.0; MEH=2; PATCH='2026-11-17'
    trades=[]; pos=None; cur=None; dl=0; dlr=0.0; stop=False; hist=[]
    for i in range(15, n):
        if cur != day[i]:
            cur=day[i]; dl=0; dlr=0.0; stop=False; hist=[]
        if pos is not None:
            ex=None; rsn=None; lng = pos['dir']=='LONG'
            if stop or (hour[i]>=END-1 and minute[i]>=55):
                ex = c[i] - (SLIP if lng else -SLIP); rsn = 'DAILY_STOP' if stop else 'EOD'
            elif lng and l[i] <= pos['sl']:
                ex = pos['sl']-SLIP; rsn='SL'
            elif (not lng) and h[i] >= pos['sl']:
                ex = pos['sl']+SLIP; rsn='SL'
            else:
                if lng:
                    ns_ = h[i]-pos['trail']
                    if ns_ > pos['entry']: pos['sl']=max(pos['sl'],ns_)
                else:
                    ns_ = l[i]+pos['trail']
                    if ns_ < pos['entry']: pos['sl']=min(pos['sl'],ns_)
            if ex is not None:
                pnl = ((ex-pos['entry'])-COMM) if lng else ((pos['entry']-ex)-COMM)
                trades.append({'time':ts[i],'pnl':pnl,'reason':rsn})
                if pnl<0:
                    dl+=1; dlr+=pnl
                    if dl>=MDL or dlr<=-MDR: stop=True
                pos=None
        if stop or pos is not None: continue
        if not (START <= hour[i] < END): continue
        if bmin[i] >= EOD: continue
        hist=[t for t in hist if epoch[i]-t <= 3600]
        if len(hist) >= MEH: continue
        s = sig.get(prev_ts[i])
        if s is None: continue
        d, fs = s
        if not (fs.date().isoformat()==PATCH or fs <= ts[i]): continue
        if use_adx and adx[i-1] < adx_thr: continue
        if use_atr: sd = atr[i-1]*atr_mult; td = sd
        else: sd, td = 100.0, 150.0
        e = o[i] + (SLIP if d=='LONG' else -SLIP)
        pos = {'dir':d,'entry':e,'sl': e-(sd if d=='LONG' else -sd),'trail':td}
        hist.append(epoch[i])
    return pd.DataFrame(trades)

def met(df):
    if df is None or len(df)==0: return dict(n=0,pnl=0.0,pf=float('nan'),avg=float('nan'),dd=0.0)
    p = df['pnl'].to_numpy(); gw=p[p>0].sum(); gl=abs(p[p<0].sum())
    eq=np.cumsum(p); dd=(np.maximum.accumulate(eq)-eq).max()
    return dict(n=len(p), pnl=p.sum(), pf=(gw/gl if gl>0 else float('inf')), avg=p.mean(), dd=dd)

print("Загрузка данных...")
candles, signals = load_data(); candles = compute_indicators(candles)
print(f"Свечей: {len(candles)}, сигналов: {len(signals)}")
print(f"Диапазон: {candles['begin'].min()} .. {candles['begin'].max()}\n")

# === 1. ПРОВЕРКА ЭКВИВАЛЕНТНОСТИ ===
print("=== ПРОВЕРКА ДВИЖКА (базовая клетка 5.0 / 20) ===")
ref = pd.DataFrame(slow_run(candles, signals, use_atr=True, use_adx=True))
fast = fast_run(candles, signals, 5.0, 20.0)
a, b = met(ref), met(fast)
print(f"  валидированный: n={a['n']} PnL={a['pnl']:+.2f}")
print(f"  быстрый:        n={b['n']} PnL={b['pnl']:+.2f}")
if a['n']!=b['n'] or abs(a['pnl']-b['pnl'])>0.01:
    print("\n🛑 ДВИЖКИ НЕ ЭКВИВАЛЕНТНЫ. Сетка НЕ считается — сначала разобраться.")
    raise SystemExit(1)
print("  ✅ эквивалентность подтверждена\n")

TRAIN_END = pd.Timestamp('2026-11-01')
MULTS=[3.0,4.0,5.0,6.0]; ADXS=[15.0,20.0,25.0,30.0]
rows=[]
for m in MULTS:
    for a_ in ADXS:
        df = fast_run(candles, signals, m, a_)
        full=met(df)
        tr = df[df['time']<TRAIN_END] if len(df) else df
        te = df[df['time']>=TRAIN_END] if len(df) else df
        mtr, mte = met(tr), met(te)
        mon={}
        for k,label in [(9,'Sep'),(10,'Oct'),(11,'Nov')]:
            part = df[df['time'].dt.month==k] if len(df) else df
            mon[label]=met(part)
        rows.append(dict(m=m,a=a_,full=full,tr=mtr,te=mte,mon=mon))

print("=== СЕТКА: полный период ===")
print(f"{'ATR':>4} {'ADX':>4} | {'n':>4} {'PnL':>9} {'PF':>5} {'avg/сд':>8} {'MaxDD':>8}")
print("-"*56)
for r in rows:
    f=r['full']
    print(f"{r['m']:>4.1f} {r['a']:>4.0f} | {f['n']:>4} {f['pnl']:>+9.1f} {f['pf']:>5.2f} {f['avg']:>+8.1f} {f['dd']:>8.1f}")

print("\n=== WALK-FORWARD: train сен–окт -> test ноябрь ===")
print(f"{'ATR':>4} {'ADX':>4} | {'train n':>8} {'avg':>8} | {'test n':>7} {'avg':>8} | робаст")
print("-"*66)
robust=[]
for r in rows:
    tr,te=r['tr'],r['te']
    ok = (tr['n']>0 and te['n']>0 and tr['avg']>0 and te['avg']>0)
    if ok: robust.append((r['m'],r['a']))
    flag = "ДА" if ok else "нет"
    if te['n']<5: flag += " (мало сделок)"
    print(f"{r['m']:>4.1f} {r['a']:>4.0f} | {tr['n']:>8} {tr['avg']:>+8.1f} | {te['n']:>7} {te['avg']:>+8.1f} | {flag}")

print("\n=== ПОМЕСЯЧНО: средний PnL на сделку ===")
print(f"{'ATR':>4} {'ADX':>4} | {'Sep':>9} {'Oct':>9} {'Nov':>9}")
print("-"*42)
for r in rows:
    mo=r['mon']
    def f(x): return f"{x['avg']:+.1f}" if x['n']>0 else "   -"
    print(f"{r['m']:>4.1f} {r['a']:>4.0f} | {f(mo['Sep']):>9} {f(mo['Oct']):>9} {f(mo['Nov']):>9}")

print("\n=== РЕФЕРЕНС: FIXED ===")
for ua,lbl in [(False,'FIXED без ADX'),(True,'FIXED + ADX>20')]:
    d=fast_run(candles,signals,5.0,20.0,use_atr=False,use_adx=ua); mm=met(d)
    print(f"  {lbl:<18} n={mm['n']:>4} PnL={mm['pnl']:+9.1f} PF={mm['pf']:.2f} avg={mm['avg']:+.1f}")

print("\n=== ИТОГ РОБАСТНОСТИ ===")
print(f"  клеток прибыльно в ОБОИХ периодах: {len(robust)} / {len(rows)}")
print(f"  список: {robust if robust else 'пусто'}")
base_ok = (5.0,20.0) in robust
print("  базовая клетка (5.0/20) робастна:", "ДА" if base_ok else "НЕТ")
best = max(rows, key=lambda r: (r['te']['avg'] if r['te']['n']>0 else -1e9))
print(f"  лучшая по test-ноябрю: ATR={best['m']} ADX={best['a']:.0f} avg={best['te']['avg']:+.1f} (n={best['te']['n']})")
neigh=[]
for r in rows:
    if abs(r['m']-best['m'])<=1 and abs(r['a']-best['a'])<=5 and (r['m'],r['a'])!=(best['m'],best['a']):
        neigh.append(r['te']['avg'] if r['te']['n']>0 else float('nan'))
print(f"  соседи лучшей клетки (test avg): {[round(x,1) for x in neigh]}")
print("\n  Как читать: эдж есть, если робастных клеток МНОГО и они СОСЕДНИЕ (плато).")
print("  Если робастна 1-2 изолированные клетки — это подгонка, а не эдж.")
