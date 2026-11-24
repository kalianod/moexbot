#!/usr/bin/env python3
"""sectors_fix_check.py — эффект FIX v4 (bench6 без look-ahead) на Sectors.
Только Sectors, 5 окон. C1/Leaders не трогаются.
Бенчмарк сравнения = IMOEX2 (ценовой, решение пользователя: без дивидендов).
Колонка 'до' — ранее измеренные значения из year_matrix (справочно).
"""
import sqlite3, time
from datetime import date
import backtest_engine as E
from year_matrix import Loader, bench

OLD = {'2022H2': 0.36, '2023': 63.05, '2024': 6.82, '2025': 5.21, '2026': 0.50}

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
    print(f"{'окно':<8}{'до %':>9}{'после %':>10}{'delta':>9}{'MDD %':>8}{'сделок':>8}{'IMOEX2 %':>10}{'альфа':>9}")
    for label, d0, d1, src in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        pf, _ = E.BacktestSectors(loader, 'A', uni, smap).run()
        vals = [v for _, v in pf.equity_curve]
        peak = E.INITIAL_CAPITAL; mdd = 0.0
        for v in vals:
            peak = max(peak, v); mdd = max(mdd, (peak-v)/peak*100)
        ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        alpha = ret - iR if iR is not None else float('nan')
        print(f"{label:<8}{OLD[label]:>+9.2f}{ret:>+10.2f}{ret-OLD[label]:>+9.2f}"
              f"{mdd:>8.2f}{len(pf.trades):>8}{iR:>+10.2f}{alpha:>+9.2f}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
