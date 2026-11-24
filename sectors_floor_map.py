#!/usr/bin/env python3
"""sectors_floor_map.py — шаг 7: карта чувствительности floor при carry.
floor 10/20/30 x 5 окон = 15 прогонов. floor=15 измерен в шаге 6, включён в сводку.
floor=30 эквивалентен прежнему fixed (1/30), т.к. N <= max_active=30.
Наследник SectorsSizing + CarryPortfolio. Движок backtest_engine.py НЕ меняется.
Цель — проверка плато устойчивости, а не поиск максимума.
"""
import sqlite3, time
from datetime import date
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_sizing import SectorsSizing
from sectors_carry import CarryPortfolio

REF15 = {'2022H2': 6.09, '2023': 75.81, '2024': 11.85, '2025': 21.26, '2026': 6.98}
REF15_MDD = [0.72, 13.80, 12.97, 10.66, 7.61]
FLOORS = (10, 20, 30)

class SectorsCarryFloor(SectorsSizing):
    def __init__(self, loader, mode, universe, sectors_map, rate, wfloor):
        super().__init__(loader, mode, universe, sectors_map, wmode='floor', wfloor=wfloor)
        self.pf = CarryPortfolio(E.INITIAL_CAPITAL, rate)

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
    res = {f: [] for f in FLOORS}; mdd = {f: [] for f in FLOORS}
    print(f"{'окно':<8}{'floor':>6}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for f in FLOORS:
            bt = SectorsCarryFloor(loader, 'A', uni, smap, CARRY[y], f)
            pf, _ = bt.run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            res[f].append((label, ret)); mdd[f].append(m)
            print(f"{label:<8}{f:>6}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{ret-iR:>+9.2f}")
    print(f"\n{'floor':>6}{'компаунд%':>12}{'без2023%':>11}{'%/год без2023':>15}"
          f"{'maxMDD%':>10}{'минус-лет':>11}")
    rows = [(15, [(k, v) for k, v in REF15.items()], REF15_MDD)] + \
           [(f, res[f], mdd[f]) for f in FLOORS]
    for f, rows_f, mdd_f in sorted(rows):
        p = 1.0; q = 1.0; neg = 0
        for label, r in rows_f:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        tag = ' (шаг 6)' if f == 15 else (' =fixed' if f == 30 else '')
        print(f"{f:>6}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>15.1f}{max(mdd_f):>10.2f}{neg:>11}{tag}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
