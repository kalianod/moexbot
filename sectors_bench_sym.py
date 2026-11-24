#!/usr/bin/env python3
"""sectors_bench_sym.py — шаг 9: внутренний бенчмарк фильтра m6: MCFTR -> IMOEX2.
Изолированно: только символ индекса в _check_bench; смещение 179 и FIX v4 сохранены.
Сайзинг 1/30 + carry (лучшая проверенная конфигурация). Движок НЕ меняется.
База сравнения — floor=30+carry, дважды подтверждена контролем OK (шаги 7 и 8).
"""
import sqlite3, time
from datetime import date
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor

BASE     = {'2022H2': 5.69, '2023': 78.60, '2024': 12.47, '2025': 22.47, '2026': 9.35}
BASE_INV = {'2022H2': 5.7,  '2023': 64.3,  '2024': 31.9,  '2025': 37.4,  '2026': 33.1}
BASE_MDD = [0.30, 11.21, 7.39, 5.18, 2.67]

class SectorsBenchSym(SectorsCarryFloor):
    def __init__(self, loader, mode, universe, sectors_map, rate, sym='IMOEX2'):
        super().__init__(loader, mode, universe, sectors_map, rate, 30)
        self.bench_sym = sym
    def _check_bench(self, upto_date=None):
        # [STEP9] единственное отличие: символ индекса (ценовой вместо полной доходности)
        h = self.loader.history(self.bench_sym, mode=self.mode)
        if h is None: return None
        dates, o, hi, lo, c = h
        if upto_date is None:
            idx = len(c) - 1
        else:
            idx = None
            for i, d in enumerate(dates):
                if d > upto_date: break
                idx = i
            if idx is None: return None
        if idx < 179: return None
        return (c[idx]/c[idx-179] - 1)*100

def main():
    t0 = time.time()
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    smap = E.load_sectors_map()
    windows = [('2022H2','2022-07-01','2022-12-31','futoi',2022),
               ('2023','2023-01-01','2023-12-31','futoi',2023),
               ('2024','2024-01-01','2024-12-31','futoi',2024),
               ('2025','2025-01-01','2025-12-31','futoi',2025),
               ('2026','2026-01-01','2026-11-05','bt',2026)]
    rows = []; mdds = []
    print(f"{'окно':<8}{'MCFTR%':>9}{'IMOEX2%':>10}{'delta':>8}{'MDD%':>8}"
          f"{'inv%':>7}{'inv до':>8}{'сделок':>8}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        bt = SectorsBenchSym(loader, 'A', uni, smap, CARRY[y], 'IMOEX2')
        pf, rej = bt.run()
        vals = [v for _, v in pf.equity_curve]
        peak = E.INITIAL_CAPITAL; m = 0.0
        for v in vals:
            peak = max(peak, v); m = max(m, (peak-v)/peak*100)
        ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
        rows.append((label, ret)); mdds.append(m)
        print(f"{label:<8}{BASE[label]:>+9.2f}{ret:>+10.2f}{ret-BASE[label]:>+8.2f}{m:>8.2f}"
              f"{pf.avg_inv():>7.1f}{BASE_INV[label]:>8.1f}{len(pf.trades):>8}{ret-iR:>+9.2f}")
    p = 1.0; q = 1.0; neg = 0
    for label, r in rows:
        p *= (1+r/100)
        if label != '2023': q *= (1+r/100)
        if r < 0: neg += 1
    pb = 1.0; qb = 1.0
    for label, r in BASE.items():
        pb *= (1+r/100)
        if label != '2023': qb *= (1+r/100)
    print(f"\n{'вариант':<12}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    print(f"{'MCFTR (база)':<12}{(pb-1)*100:>+12.1f}{(qb-1)*100:>+11.1f}"
          f"{(qb**(1/3.35)-1)*100:>9.1f}{max(BASE_MDD):>10.2f}{0:>11}")
    print(f"{'IMOEX2':<12}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
          f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds):>10.2f}{neg:>11}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
