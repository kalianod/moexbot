#!/usr/bin/env python3
"""analyze_slots4.py — детальный анализ level12_slots4 (+18.82% в 2026).
Смотрит: какие тикеры держались, их PnL по месяцам, концентрация.
"""
import csv, json, math
from bisect import bisect_right
from datetime import date
from collections import defaultdict
import backtest_engine as E

def minus_months(d, m):
    y, mo = d.year, d.month - m
    while mo <= 0: mo += 12; y -= 1
    return date(y, mo, min(d.day, 28))

class Leaders:
    def __init__(self, loader, uni, slots_override=None):
        self.loader = loader
        self.h = {s: loader.history(s, 'A') for s in uni}
        self.h = {s: v for s, v in self.h.items() if v}
        self.slots = slots_override if slots_override else max(1, math.ceil(len(self.h)/3))
        self.cash = E.INITIAL_CAPITAL; self.pos = {}
        self.eq_curve = []; self.trades = []; self.holdings = []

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
            if d in last_of.values(): self.holdings.append((d[:7], sorted(self.pos)))

def main():
    loader = E.DataLoader(E.DB_FILE)
    cur = loader.conn.execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)")
    l12 = sorted(s for (s,) in cur.fetchall() if s in loader.data)
    full = loader.calendars['A']
    cal = [d for d in full if E.START_DATE <= date.fromisoformat(d) <= E.END_DATE]
    
    L = Leaders(loader, l12, slots_override=4)
    L.run(cal, full)
    
    print("=== level12_slots4: детали ===")
    print(f"slots: {L.slots}")
    print(f"trades: {len(L.trades)}")
    print(f"equity: {L.eq_curve[-1][1]:,.0f}")
    
    # Тикеры по месяцам
    print("\n=== Тикеры по месяцам ===")
    for m, hs in L.holdings:
        print(f"{m} ({len(hs)}): {', '.join(hs)}")
    
    # PnL по тикерам
    by_ticker = defaultdict(lambda: {'buys': [], 'sells': [], 'days': []})
    for d, s, act, px, qty in L.trades:
        by_ticker[s][act.lower() + 's'].append((d, px, qty))
    
    print("\n=== PnL по тикерам (только закрытые) ===")
    pnl_by_ticker = []
    for s, data in by_ticker.items():
        if not data['sells']: continue
        total_pnl = 0
        for sell_d, sell_px, sell_qty in data['sells']:
            # найти ближайший buy
            for i, (buy_d, buy_px, buy_qty) in enumerate(data['buys']):
                if buy_d <= sell_d and buy_qty > 0:
                    matched = min(buy_qty, sell_qty)
                    pnl = (sell_px - buy_px) * matched * (1 - 2*E.TOTAL_COST)
                    total_pnl += pnl
                    data['buys'][i] = (buy_d, buy_px, buy_qty - matched)
                    break
        pnl_by_ticker.append((s, total_pnl))
    
    pnl_by_ticker.sort(key=lambda x: x[1], reverse=True)
    for s, pnl in pnl_by_ticker:
        print(f"{s:8} {pnl:>+10,.0f} руб")
    
    # Концентрация: топ-2 тикера по PnL
    if len(pnl_by_ticker) >= 2:
        top2 = pnl_by_ticker[:2]
        total = sum(p for _, p in pnl_by_ticker)
        conc = (top2[0][1] + top2[1][1]) / total * 100 if total > 0 else 0
        print(f"\nКонцентрация (топ-2 / всего): {conc:.1f}%")
        print(f"  {top2[0][0]}: {top2[0][1]:>+,.0f}")
        print(f"  {top2[1][0]}: {top2[1][1]:>+,.0f}")
        print(f"  всего: {total:>+,.0f}")

if __name__ == '__main__':
    main()
