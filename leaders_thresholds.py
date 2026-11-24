#!/usr/bin/env python3
"""leaders_thresholds.py — сетка порогов моментум для реплики слайда.
Перебирает min_momentum: 0%, 3%, 5%, 8%, 10%.
Выводит сводную таблицу: порог × прогон → ret%, mdd%, n_tickers_oct.
"""
import csv, json, math, time
from bisect import bisect_right
from datetime import date
from collections import defaultdict
import backtest_engine as E

def minus_months(d, m):
    y, mo = d.year, d.month - m
    while mo <= 0: mo += 12; y -= 1
    return date(y, mo, min(d.day, 28))

class Leaders:
    def __init__(self, loader, uni, min_momentum=0.0, carry=0.14):
        self.loader = loader
        self.h = {s: loader.history(s, 'A') for s in uni}
        self.h = {s: v for s, v in self.h.items() if v}
        self.slots = max(1, math.ceil(len(self.h)/3))
        self.min_momentum = min_momentum
        self.carry = carry
        self.cash = E.INITIAL_CAPITAL; self.pos = {}
        self.eq_curve = []; self.trades = []; self.holdings = []; self.inv = []

    def mom(self, s, sig):
        dates, o, hi, lo, c = self.h[s]
        m0 = date(sig.year, sig.month, 1)
        i1 = bisect_right(dates, m0.isoformat()) - 1
        i9 = bisect_right(dates, minus_months(m0, 8).isoformat()) - 1
        if i9 < 0 or i1 <= i9: return None
        return c[i1]/c[i9] - 1

    def signal(self, sig):
        sc = []
        for s in self.h:
            m = self.mom(s, sig)
            if m is not None and m > self.min_momentum:
                sc.append((m, s))
        sc.sort(reverse=True)
        return [s for _, s in sc[:self.slots]]

    def equity(self, d):
        eq = self.cash
        for s, q in self.pos.items():
            bar = self.loader.bar_on(s, d)
            if bar: eq += q*bar[3]
        return eq

    def run(self, cal, full_cal=None):
        months = defaultdict(list)
        for d in (full_cal or cal): months[d[:7]].append(d)
        mk = sorted(months)
        last_of = {m: months[m][-1] for m in mk}
        exec_map = {months[mk[i+1]][0]: last_of[mk[i]] for i in range(len(mk)-1)}
        w = 1.0/self.slots
        for d in cal:
            if d in exec_map:
                target = self.signal(date.fromisoformat(exec_map[d]))
                for s in list(self.pos):
                    if s not in target:
                        bar = self.loader.bar_on(s, d)
                        if bar:
                            self.cash += self.pos[s]*bar[0]*(1-E.TOTAL_COST)
                            self.trades.append((d,s,'SELL',bar[0],self.pos[s])); del self.pos[s]
                eq = self.equity(d)
                for s in target:
                    if s in self.pos: continue
                    bar = self.loader.bar_on(s, d)
                    if not bar: continue
                    px = bar[0]*(1+E.TOTAL_COST)
                    qty = int(eq*w/px)
                    if qty > 0 and qty*px <= self.cash:
                        self.cash -= qty*px; self.pos[s] = qty
                        self.trades.append((d,s,'BUY',bar[0],qty))
            self.cash *= (1+self.carry/252)
            eq = self.equity(d)
            self.eq_curve.append((d, eq))
            self.inv.append((eq-self.cash)/eq if eq > 0 else 0)
            if d in last_of.values(): self.holdings.append((d[:7], sorted(self.pos)))

def main():
    t0 = time.time()
    loader = E.DataLoader(E.DB_FILE)
    cfg = json.load(open(E.BASE_DIR/'sectors_config.json', encoding='utf-8'))
    ct = sorted({(s.get('Ticker') or '').upper()
                 for d in cfg.get('sectors', {}).values() for s in d.get('stocks', [])})
    ct = [t for t in ct if t in loader.data]
    cur = loader.conn.execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)")
    l12 = sorted(s for (s,) in cur.fetchall() if s in loader.data)
    full = loader.calendars['A']
    cal = [d for d in full if E.START_DATE <= date.fromisoformat(d) <= E.END_DATE]
    
    thresholds = [0.00, 0.03, 0.05, 0.08, 0.10]
    rows = []
    for thr in thresholds:
        for name, uni in [('config', ct), ('level12', l12)]:
            for carry in (0.14, 0.05):
                L = Leaders(loader, uni, min_momentum=thr, carry=carry)
                L.run(cal, full)
                vals = [v for _, v in L.eq_curve]
                peak = E.INITIAL_CAPITAL; mdd = 0.0
                for v in vals:
                    peak = max(peak, v); mdd = max(mdd, (peak-v)/peak*100)
                ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
                oct_h = dict(L.holdings).get('2026-10', [])
                tag = f'Leaders_{name}_c{int(carry*100)}_thr{int(thr*100)}'
                rows.append(dict(thr=thr, name=name, carry=carry, ret=ret, mdd=mdd,
                                  n_oct=len(oct_h), oct_tickers=';'.join(oct_h)))
                print(f"{tag}: ret={ret:+6.2f}% mdd={mdd:5.2f}% n_oct={len(oct_h):>2}")
    
    with open(E.OUT_DIR/'leaders_thresholds.csv','w',newline='',encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=['thr','name','carry','ret','mdd','n_oct','oct_tickers'])
        w.writeheader(); w.writerows(rows)
    print(f"\ndone {time.time()-t0:.1f}s")
    print(f"\n=== ЛУЧШИЕ ПОРОГИ ПО ОКТЯБРЮ ===")
    for thr in thresholds:
        for name in ['config','level12']:
            for carry in [0.14]:
                r = [x for x in rows if x['thr']==thr and x['name']==name and x['carry']==carry][0]
                slide_match = sum(1 for t in ['PIKK','FESH','TATNP','FLOT'] if t in r['oct_tickers'].split(';'))
                print(f"thr={int(thr*100)}% {name:8} n_oct={r['n_oct']:>2} slide_match={slide_match}/4 ret={r['ret']:+.2f}%")

if __name__ == '__main__':
    main()
