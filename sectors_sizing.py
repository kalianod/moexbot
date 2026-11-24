#!/usr/bin/env python3
"""sectors_sizing.py — шаг 5: сайзинг Sectors.
Варианты: fixed=1/30 (текущий), full=1/N (полная инвестиция), floor=1/max(N,15).
Ротация мягкая (FIX v3), bench6 на дату сигнала (FIX v4) — не меняются.
Наследник BacktestSensors: движок backtest_engine.py НЕ изменяется.
Контроль: fixed должен повторить цифры после FIX v4. Бенчмарк = IMOEX2 (ценовой).
"""
import sqlite3, time
from datetime import date
from collections import defaultdict
import backtest_engine as E
from year_matrix import Loader, bench

BASE = {'2022H2': 0.72, '2023': 67.94, '2024': 0.82, '2025': 9.26, '2026': 0.84}

class SectorsSizing(E.BacktestSectors):
    def __init__(self, loader, mode, universe, sectors_map, wmode='fixed', wfloor=15):
        super().__init__(loader, mode, universe, sectors_map)
        self.wmode = wmode; self.wfloor = wfloor

    def _do_rebalance(self, dt, snaps, bench6):
        # отбор кандидатов — точно как в движке (FIX v3)
        by_sector = defaultdict(list)
        for sym, s in snaps.items():
            if s['m12'] < self.params['min_12m_momentum']:
                self.reject_stats['mom12'] += 1; continue
            if s['sf'] <= s['ss']:
                self.reject_stats['trend'] += 1; continue
            if bench6 is not None and s['m6'] <= bench6:
                self.reject_stats['bench'] += 1; continue
            by_sector[s['sector']].append(s)
        candidates = []
        for sector, items in by_sector.items():
            items.sort(key=lambda x: x['comb'], reverse=True)
            candidates.extend(items[:self.top_n_by_sector.get(sector, 3)])
        candidates.sort(key=lambda x: x['comb'], reverse=True)
        candidates = candidates[:self.params['max_active']]
        n_c = len(candidates)
        if n_c == 0: return
        # [STEP5] единственное отличие от движка — вес позиции
        if self.wmode == 'fixed':
            w = 1.0 / self.params['max_active']
        elif self.wmode == 'full':
            w = 1.0 / n_c
        else:
            w = 1.0 / max(n_c, self.wfloor)
        n_buy = sum(1 for p in self.pending if p[0] == 'BUY')
        n_sell = sum(1 for p in self.pending if p[0] == 'SELL')
        held = set(self.pf.positions.keys())
        sell_set = {p[1] for p in self.pending if p[0] == 'SELL'}
        for s in candidates:
            sym = s['sym']
            if sym in held or sym in {p[1] for p in self.pending if p[0] == 'BUY'}:
                continue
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
    t0 = time.time()
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    smap = E.load_sectors_map()
    windows = [('2022H2','2022-07-01','2022-12-31','futoi'),
               ('2023','2023-01-01','2023-12-31','futoi'),
               ('2024','2024-01-01','2024-12-31','futoi'),
               ('2025','2025-01-01','2025-12-31','futoi'),
               ('2026','2026-01-01','2026-11-05','bt')]
    acc = {m: [] for m in ('fixed','full','floor')}
    print(f"{'окно':<8}{'вар':<7}{'ret%':>9}{'MDD%':>8}{'сделок':>8}{'IMOEX2%':>9}{'альфа':>9}  контроль")
    for label, d0, d1, src in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for m in ('fixed','full','floor'):
            bt = SectorsSizing(loader, 'A', uni, smap, wmode=m)
            pf, _ = bt.run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; mdd = 0.0
            for v in vals:
                peak = max(peak, v); mdd = max(mdd, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            acc[m].append((label, ret))
            ctrl = ''
            if m == 'fixed':
                ctrl = 'OK' if abs(ret-BASE[label]) < 0.05 else f'MISMATCH exp {BASE[label]:+.2f}'
            print(f"{label:<8}{m:<7}{ret:>+9.2f}{mdd:>8.2f}{len(pf.trades):>8}"
                  f"{iR:>+9.2f}{ret-iR:>+9.2f}  {ctrl}")
    print("\n=== компаунд (перемножение годовых, допущение реинвестирования) ===")
    for m, rows in acc.items():
        p = 1.0; q = 1.0
        for label, r in rows:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
        print(f"{m:<7} итог {(p-1)*100:+7.1f}%   без 2023 {(q-1)*100:+7.1f}%")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
