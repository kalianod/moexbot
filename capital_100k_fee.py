#!/usr/bin/env python3
"""capital_100k_fee.py — 100 000 RUB с абонплатой 299 RUB/мес.
Схемы: base (1/30), A (10 секторов x 1), C (3 лучших сектора x 3 акции = 9 позиций).
Издержки 0.15%/сторону (включают ваш тариф 0.04% + проскальзывание) — не меняются.
Абонплата списывается с кэша в первый торговый день каждого месяца.
Карта hybrid. Ротация мягкая, bench6 на дату сигнала, carry.
"""
import json, sqlite3, time
from datetime import date
from collections import defaultdict
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor
from sectors_carry import CarryPortfolio

CAP = 100_000.0; FEE = 299.0

class FeePF(CarryPortfolio):
    def __init__(self, capital, rate):
        super().__init__(capital, rate)
        self.fee_total = 0.0; self.last_m = None; self.failed = 0
    def mark(self, dt, prices):
        m = dt[:7]
        if m != self.last_m:
            self.cash -= FEE; self.fee_total += FEE; self.last_m = m
        return super().mark(dt, prices)
    def buy(self, dt, sym, price, weight, total_eq, reason):
        n = len(self.trades)
        r = super().buy(dt, sym, price, weight, total_eq, reason)
        if len(self.trades) == n: self.failed += 1
        return r

class Variant(SectorsCarryFloor):
    def __init__(self, loader, mode, uni, smap, rate, kind):
        super().__init__(loader, mode, uni, smap, rate, 30)
        self.kind = kind
        self.pf = FeePF(CAP, rate)
        self.params['max_active'] = {'base': 30, 'A': 10, 'C': 9}[kind]

    def _do_rebalance(self, dt, snaps, bench6):
        by = defaultdict(list)
        for sym, s in snaps.items():
            if s['m12'] < self.params['min_12m_momentum']:
                self.reject_stats['mom12'] += 1; continue
            if s['sf'] <= s['ss']:
                self.reject_stats['trend'] += 1; continue
            if bench6 is not None and s['m6'] <= bench6:
                self.reject_stats['bench'] += 1; continue
            by[s['sector']].append(s)
        for k in by: by[k].sort(key=lambda x: x['comb'], reverse=True)
        if not by: return
        if self.kind == 'base':
            cand = []
            for sec, items in by.items():
                cand.extend(items[:self.top_n_by_sector.get(sec, 3)])
            cand.sort(key=lambda x: x['comb'], reverse=True)
            cand = cand[:30]; w = 1.0/30
        elif self.kind == 'A':
            cand = sorted((i[0] for i in by.values()), key=lambda x: x['comb'], reverse=True)[:10]
            w = 1.0/10
        else:
            ranked = sorted(by.items(), key=lambda kv: kv[1][0]['comb'], reverse=True)[:3]
            cand = []
            for sec, items in ranked: cand.extend(items[:3])
            cand.sort(key=lambda x: x['comb'], reverse=True); w = 1.0/9
        n_buy = sum(1 for p in self.pending if p[0]=='BUY')
        n_sell = sum(1 for p in self.pending if p[0]=='SELL')
        held = set(self.pf.positions); sell_set = {p[1] for p in self.pending if p[0]=='SELL'}
        for s in cand:
            sym = s['sym']
            if sym in held or sym in {p[1] for p in self.pending if p[0]=='BUY'}: continue
            if len(self.pf.positions) + n_buy - n_sell < self.params['max_active']:
                self.pending.append(('BUY', sym, w, 'rebalance_new')); n_buy += 1
            else:
                worst, ws = None, None
                for h in held:
                    if h in sell_set: continue
                    hs = snaps.get(h); sc = hs['comb'] if hs else -1e9
                    if ws is None or sc < ws: ws, worst = sc, h
                if worst is not None and s['comb'] > ws:
                    self.pending.append(('SELL', worst, None, 'rotation_replace'))
                    self.pending.append(('BUY', sym, w, 'rebalance_replace'))
                    n_sell += 1; n_buy += 1; sell_set.add(worst)

def main():
    t0 = time.time(); E.INITIAL_CAPITAL = CAP
    smap = json.load(open('/home/kalian/moexbot/sectors_config_hybrid.json', encoding='utf-8'))
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    windows = [('2022H2','2022-07-01','2022-12-31','futoi',2022),
               ('2023','2023-01-01','2023-12-31','futoi',2023),
               ('2024','2024-01-01','2024-12-31','futoi',2024),
               ('2025','2025-01-01','2025-12-31','futoi',2025),
               ('2026','2026-01-01','2026-11-05','bt',2026)]
    res = {k: [] for k in ('base','A','C')}; mdds = {k: [] for k in ('base','A','C')}
    print(f"{'окно':<8}{'схема':<6}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'плата RUB':>11}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for k in ('base','A','C'):
            pf, _ = Variant(loader, 'A', uni, smap, CARRY[y], k).run()
            vals = [v for _, v in pf.equity_curve]
            peak = CAP; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/CAP-1)*100
            res[k].append((label, ret)); mdds[k].append(m)
            print(f"{label:<8}{k:<6}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{pf.fee_total:>11,.0f}{ret-iR:>+9.2f}")
    print(f"\n{'схема':<6}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for k in res:
        p=1.0; q=1.0; neg=0
        for label, r in res[k]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        print(f"{k:<6}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[k]):>10.2f}{neg:>11}")
    print(f'абонплата за полный год = {FEE*12:,.0f} RUB = {FEE*12/CAP*100:.2f}% капитала'.replace(',', ' '))
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
