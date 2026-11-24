#!/usr/bin/env python3
"""leaders_replica.py — реплика слайдовой стратегии «Только Лидеры» на 2026.
Сигнал раз в месяц (close последнего торгового дня): mom = close(t-1мес)/close(t-9мес)-1.
Топ-треть вселенной, только mom>0; пустые слоты -> carry на idle cash (прокси ОФЗ/АКММ).
Исполнение: open первого торгового дня следующего месяца. Без стопов.
Вселенные: config (sectors_config.json) и level12. Пишет только Leaders_* файлы.
"""
import csv, json, math, time
from bisect import bisect_right
from datetime import date
from collections import defaultdict
import backtest_engine as E

CARRY = 0.14

def minus_months(d, m):
    y, mo = d.year, d.month - m
    while mo <= 0: mo += 12; y -= 1
    return date(y, mo, min(d.day, 28))

class Leaders:
    def __init__(self, loader, uni):
        self.loader = loader
        self.h = {s: loader.history(s, 'A') for s in uni}
        self.h = {s: v for s, v in self.h.items() if v}
        self.slots = max(1, math.ceil(len(self.h)/3))
        self.cash = E.INITIAL_CAPITAL; self.pos = {}
        self.eq_curve = []; self.trades = []; self.holdings = []; self.inv = []

    def mom(self, s, sig):
        dates, o, hi, lo, c = self.h[s]
        m0 = date(sig.year, sig.month, 1)  # [FIX B] якоря = начала месяцев (день ребаланса)
        i1 = bisect_right(dates, m0.isoformat()) - 1
        i9 = bisect_right(dates, minus_months(m0,8).isoformat()) - 1
        if i9 < 0 or i1 <= i9: return None
        return c[i1]/c[i9] - 1

    def signal(self, sig):
        sc = []
        for s in self.h:
            m = self.mom(s, sig)
            if m is not None and m > 0: sc.append((m, s))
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
            self.cash *= (1+CARRY/252)
            eq = self.equity(d)
            self.eq_curve.append((d, eq))
            self.inv.append((eq-self.cash)/eq if eq > 0 else 0)
            if d in last_of.values(): self.holdings.append((d[:7], sorted(self.pos)))

def main():
    global CARRY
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
    for name, uni in (('config', ct), ('level12', l12)):
        for carry in (0.14, 0.05):
            CARRY = carry
            L = Leaders(loader, uni); L.run(cal, full)
            vals = [v for _, v in L.eq_curve]
            peak = E.INITIAL_CAPITAL; mdd = 0.0
            for v in vals:
                peak = max(peak, v); mdd = max(mdd, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            tag = f'Leaders_{name}_c{int(carry*100)}'
            print(f"\n{tag}: N={len(L.h)} slots={L.slots} ret={ret:+.2f}% mdd={mdd:.2f}% "
                  f"trades={len(L.trades)} avg_invested={sum(L.inv)/len(L.inv)*100:.0f}%")
            for m, hs in L.holdings:
                print(f"  {m} ({len(hs):>2}): {', '.join(hs) if hs else '—'}")
            oct_h = dict(L.holdings).get('2026-10', [])
            print(f"  ОКТ-2026 vs слайд (PIKK,FESH,TATNP,FLOT): {', '.join(oct_h) or '—'}")
            with open(E.OUT_DIR/f'{tag}_equity.csv','w',newline='',encoding='utf-8') as f:
                w=csv.writer(f); w.writerow(['date','equity']); w.writerows(L.eq_curve)
            with open(E.OUT_DIR/f'{tag}_holdings.csv','w',newline='',encoding='utf-8') as f:
                w=csv.writer(f); w.writerow(['month','n','tickers'])
                w.writerows([(m,len(h),';'.join(h)) for m,h in L.holdings])
            with open(E.OUT_DIR/f'{tag}_trades.csv','w',newline='',encoding='utf-8') as f:
                w=csv.writer(f); w.writerow(['date','symbol','action','price','qty']); w.writerows(L.trades)
    print(f"\ndone {time.time()-t0:.1f}s")

if __name__ == '__main__':
    main()
