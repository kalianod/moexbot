#!/usr/bin/env python3
"""capital_100k.py — капитал 100 000 RUB: три схемы наполнения портфеля.
base : как сейчас — top_n=3 на сектор, max_active=30, вес 1/30 (3 333 RUB/бумага)
A    : 1 лучшая бумага из каждого сектора, до 10 секторов, вес 1/10 (10 000 RUB)
B    : 5 лучших секторов (по скору их лучшей бумаги) x 2 бумаги, вес 1/10
Ротация мягкая (FIX v3), bench6 на дату сигнала (FIX v4), carry. Карта hybrid.
Считаем неисполненные покупки (лот/кэш) — это и есть цена проблемы 100к.
"""
import json, sqlite3, time
from datetime import date
from collections import defaultdict
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor
from sectors_carry import CarryPortfolio

CAP = 100_000.0

class CountPF(CarryPortfolio):
    def __init__(self, capital, rate):
        super().__init__(capital, rate); self.failed = 0
    def buy(self, dt, sym, price, weight, total_eq, reason):
        n = len(self.trades)
        r = super().buy(dt, sym, price, weight, total_eq, reason)
        if len(self.trades) == n: self.failed += 1
        return r

class Variant(SectorsCarryFloor):
    def __init__(self, loader, mode, uni, smap, rate, kind):
        super().__init__(loader, mode, uni, smap, rate, 30)
        self.kind = kind
        self.pf = CountPF(CAP, rate)
        self.params['max_active'] = 30 if kind == 'base' else 10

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
        if self.kind == 'base':
            cand = []
            for sec, items in by.items():
                cand.extend(items[:self.top_n_by_sector.get(sec, 3)])
            cand.sort(key=lambda x: x['comb'], reverse=True)
            cand = cand[:30]; w = 1.0/30
        elif self.kind == 'A':
            cand = sorted((items[0] for items in by.values()),
                          key=lambda x: x['comb'], reverse=True)[:10]
            w = 1.0/10
        else:
            ranked = sorted(by.items(), key=lambda kv: kv[1][0]['comb'], reverse=True)[:5]
            cand = []
            for sec, items in ranked: cand.extend(items[:2])
            cand.sort(key=lambda x: x['comb'], reverse=True); w = 1.0/10
        if not cand: return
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
    res = {k: [] for k in ('base','A','B')}; mdds = {k: [] for k in ('base','A','B')}
    print(f"капитал {CAP:,.0f} RUB".replace(',', ' '))
    print(f"{'окно':<8}{'схема':<6}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'не исполн':>10}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for k in ('base','A','B'):
            pf, _ = Variant(loader, 'A', uni, smap, CARRY[y], k).run()
            vals = [v for _, v in pf.equity_curve]
            peak = CAP; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/CAP-1)*100
            res[k].append((label, ret)); mdds[k].append(m)
            print(f"{label:<8}{k:<6}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{pf.failed:>10}{ret-iR:>+9.2f}")
    print(f"\n{'схема':<6}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for k in res:
        p=1.0; q=1.0; neg=0
        for label, r in res[k]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        print(f"{k:<6}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[k]):>10.2f}{neg:>11}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
