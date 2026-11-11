#!/usr/bin/env python3
"""make_charts.py — консольные графики и статистика по результатам бэктеста.
Без matplotlib. Только ASCII."""
import csv
from pathlib import Path
from collections import defaultdict
import numpy as np

BASE = Path(__file__).resolve().parent
R = BASE / 'backtest_results'

def load_csv(name):
    p = R / name
    if not p.exists(): return []
    with open(p, 'r', encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))

def ascii_hist(values, labels, width=40, title=''):
    if not values: return
    print(f"\n=== {title} ===")
    mx = max(abs(float(v)) for v in values) or 1
    for lab, v in zip(labels, values):
        v = float(v)
        bar_len = int(abs(v) / mx * width)
        bar = ('#' if v >= 0 else '-') * bar_len
        print(f"{lab:<28} {v:>+8.2f}%  {bar}")

def main():
    summary = load_csv('summary_all.csv')
    if summary:
        tags = [r['tag'] for r in summary]
        rets = [float(r['total_ret_pct']) for r in summary]
        mdds = [float(r['mdd_pct']) for r in summary]
        ascii_hist(rets, tags, title='Итоговая доходность, % (8 прогонов)')
        print("\nMaxDD по прогонам:")
        for t, m in zip(tags, mdds):
            print(f"  {t:<28} {m:>6.2f}%")

    trades = load_csv('C1_A_level12_trades.csv')
    sells = [t for t in trades if t['action'] == 'SELL']
    pnls = []
    for t in sells:
        try: pnls.append(float(t['profit_pct']))
        except: pass
    if pnls:
        print(f"\nC1_A_level12: закрытых сделок {len(sells)}, "
              f"средняя {np.mean(pnls):+.2f}%, "
              f"медиана {np.median(pnls):+.2f}%, "
              f"win rate {sum(1 for x in pnls if x>0)/len(pnls)*100:.1f}%")

        sorted_by_pnl = sorted(zip(sells, pnls), key=lambda x: x[1])
        print("\nТОП-5 ХУДШИХ C1_A_level12:")
        for t, p in sorted_by_pnl[:5]:
            print(f"  {t['date']}  {t['symbol']:<6} {p:>+7.2f}%  ({t['reason']})")
        print("\nТОП-5 ЛУЧШИХ C1_A_level12:")
        for t, p in sorted_by_pnl[-5:][::-1]:
            print(f"  {t['date']}  {t['symbol']:<6} {p:>+7.2f}%  ({t['reason']})")

        buckets = [-100,-20,-10,-5,-2,0,2,5,10,20,100]
        hist = [0]*(len(buckets)-1)
        for p in pnls:
            for i in range(len(buckets)-1):
                if buckets[i] <= p < buckets[i+1]:
                    hist[i] += 1; break
        print("\nРаспределение PnL по сделкам (C1_A_level12):")
        mx = max(hist) or 1
        for i, h in enumerate(hist):
            bar = '#' * int(h / mx * 30)
            print(f"  [{buckets[i]:>+4}..{buckets[i+1]:>+4})  {h:>3}  {bar}")

    monthly = load_csv('C1_A_level12_monthly.csv')
    if monthly:
        print("\nПомесячно C1_A_level12 vs MCFTR:")
        print(f"  {'месяц':<9} {'стратегия':>10} {'MCFTR':>8} {'alpha':>8}")
        for m in monthly:
            bench = m.get('bench_ret_pct','') or 0
            alpha = m.get('alpha_pct','') or 0
            print(f"  {m['month']:<9} {float(m['ret_pct']):>+9.2f}% "
                  f"{float(bench):>+7.2f}% {float(alpha):>+7.2f}%")

    hedges = [t for t in trades if 'HEDGE' in t['action']]
    if hedges:
        print("\nХедж-сделки C1_A_level12:")
        for h in hedges:
            print(f"  {h['date']}  {h['action']:<12} {h['price']:>9}  {h.get('profit_pct','')}")

if __name__ == '__main__':
    main()
