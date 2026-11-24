#!/usr/bin/env python3
"""Точная значимость по клеткам + концентрация прибыли. Только чтение."""
import numpy as np, pandas as pd
from math import sqrt

P='/home/kalian/moexbot/walkforward_grid.py'
src=open(P,encoding='utf-8').read()
m='print("Загрузка данных...")'
G={}
_ls = src.split('\n')
_cut = [i for i, l in enumerate(_ls) if l.startswith('print("Загрузка данных...")')]
assert len(_cut) == 1, f"маркер найден {len(_cut)} раз"
exec(compile('\n'.join(_ls[:_cut[0]]), P, 'exec'), G)
c,s=G['load_data'](); c=G['compute_indicators'](c); fast=G['fast_run']

def st(x):
    x=np.asarray(x,float)
    if len(x)<2: return (len(x),float('nan'),float('nan'),float('nan'))
    mu=x.mean(); sd=x.std(ddof=1); se=sd/sqrt(len(x))
    return (len(x),mu,sd,mu/se if se>0 else float('nan'))

print("=== НОЯБРЬ: точная значимость по клеткам ===")
print(f"{'ATR':>4} {'ADX':>4} | {'n':>3} {'mean':>8} {'std':>7} {'t':>6} | значимо?")
print("-"*58)
for mm in (3.0,4.0,5.0,6.0):
    for aa in (15.0,20.0,25.0,30.0):
        d=fast(c,s,mm,aa)
        nov=d[d['time']>=pd.Timestamp('2026-11-01')] if len(d) else d
        n,mu,sd,t=st(nov['pnl'])
        sig = "ДА" if (n>=2 and abs(t)>2) else "нет"
        print(f"{mm:>4.1f} {aa:>4.0f} | {n:>3} {mu:>+8.1f} {sd:>7.1f} {t:>+6.2f} | {sig}")

print("\n=== ВКЛАД СЕНТЯБРЯ и КОНЦЕНТРАЦИЯ (полный период) ===")
print(f"{'ATR':>4} {'ADX':>4} | {'PnL всего':>10} {'PnL сен':>9} {'доля сен':>9} | {'топ-3 / валов.приб':>18}")
print("-"*70)
for mm in (3.0,4.0,5.0,6.0):
    for aa in (15.0,20.0,25.0,30.0):
        d=fast(c,s,mm,aa)
        if not len(d): continue
        tot=d['pnl'].sum()
        sep=d[d['time']<pd.Timestamp('2026-10-01')]['pnl'].sum()
        gw=d.loc[d['pnl']>0,'pnl'].sum()
        top3=d['pnl'].nlargest(3).sum()
        print(f"{mm:>4.1f} {aa:>4.0f} | {tot:>+10.1f} {sep:>+9.1f} {sep/tot*100 if tot else 0:>8.0f}% | {top3/gw*100 if gw else 0:>17.0f}%")

print("\n=== БАЗА 5.0/20: сделки сентября поштучно ===")
d=fast(c,s,5.0,20.0)
print(d[d['time']<pd.Timestamp('2026-10-01')].to_string(index=False))
