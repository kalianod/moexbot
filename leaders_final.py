#!/usr/bin/env python3
"""leaders_final.py — финальная проверка: исключение SFIN + slots=4.
Сравнивает: (1) текущее (thr=0%, slots=N/3), (2) без SFIN, (3) slots=4 (топ-4).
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
    def __init__(self, loader, uni, slots_override=None, exclude=None):
        self.loader = loader
        self.h = {s: loader.history(s, 'A') for s in uni}
        if exclude:
            self.h = {s: v for s, v in self.h.items() if s not in exclude}
        self.h = {s: v for s, v in self.h.items() if v}
        self.slots = slots_override if slots_override else max(1, math.ceil(len(self.h)/3))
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
            if m is not None and m > 0:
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
            self.cash *= (1+0.14/252)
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
    
    configs = [
        ('config_thr0', ct, None, None),
        ('config_noSFIN', ct, None, {'SFIN'}),
        ('config_slots4', ct, 4, None),
        ('config_noSFIN_slots4', ct, 4, {'SFIN'}),
        ('level12_thr0', l12, None, None),
        ('level12_noSFIN', l12, None, {'SFIN'}),
        ('level12_slots4', l12, 4, None),
        ('level12_noSFIN_slots4', l12, 4, {'SFIN'}),
    ]
    
    rows = []
    for name, uni, slots, exclude in configs:
        L = Leaders(loader, uni, slots_override=slots, exclude=exclude)
        L.run(cal, full)
        vals = [v for _, v in L.eq_curve]
        peak = E.INITIAL_CAPITAL; mdd = 0.0
        for v in vals:
            peak = max(peak, v); mdd = max(mdd, (peak-v)/peak*100)
        ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
        oct_h = dict(L.holdings).get('2026-10', [])
        slide_match = sum(1 for t in ['PIKK','FESH','TATNP','FLOT'] if t in oct_h)
        rows.append(dict(name=name, slots=L.slots, ret=ret, mdd=mdd, n_oct=len(oct_h),
                          slide_match=slide_match, oct_tickers=oct_h))
        print(f"{name:25} slots={L.slots:>3} ret={ret:+7.2f}% mdd={mdd:5.2f}% n_oct={len(oct_h):>2} slide_match={slide_match}/4")
        print(f"  ОКТ: {', '.join(oct_h) if oct_h else '—'}")
    
    with open(E.OUT_DIR/'leaders_final.csv','w',newline='',encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=['name','slots','ret','mdd','n_oct','slide_match','oct_tickers'])
        w.writeheader(); w.writerows(rows)
    print(f"\ndone {time.time()-t0:.1f}s")
    
    print(f"\n=== ИТОГОВАЯ ТАБЛИЦА ===")
    print(f"{'config':25} {'slots':>5} {'ret%':>8} {'mdd%':>6} {'n_oct':>5} {'match':>6}")
    for r in rows:
        print(f"{r['name']:25} {r['slots']:>5} {r['ret']:>+7.2f} {r['mdd']:>6.2f} {r['n_oct']:>5} {r['slide_match']}/4")

if __name__ == '__main__':
    main()
