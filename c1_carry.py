#!/usr/bin/env python3
"""c1_carry.py — выравнивание учёта: C1 + carry на свободный кэш.
Наследник E.BacktestC1, портфель подменён на CarryPortfolio (тот же, что у Sectors).
Ставки по годам те же: 10/10/16/18/14%. Движок НЕ меняется.
Контроль rate=0 обязан повторить C1 без carry. Бенчмарк = IMOEX2 (ценовой).
Оговорка: inv% у C1 включает нереализованный PnL хеджа (метрика чуть искажена).
"""
import sqlite3, time
from datetime import date
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_carry import CarryPortfolio

BASE_C1 = {'2022H2': -0.37, '2023': 37.14, '2024': -10.97, '2025': 23.40, '2026': 5.74}

class C1Carry(E.BacktestC1):
    def __init__(self, loader, mode, universe, rate):
        super().__init__(loader, mode, universe)
        self.pf = CarryPortfolio(E.INITIAL_CAPITAL, rate)

def main():
    t0 = time.time()
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    windows = [('2022H2','2022-07-01','2022-12-31','futoi',2022),
               ('2023','2023-01-01','2023-12-31','futoi',2023),
               ('2024','2024-01-01','2024-12-31','futoi',2024),
               ('2025','2025-01-01','2025-12-31','futoi',2025),
               ('2026','2026-01-01','2026-11-05','bt',2026)]
    rows = []; mdds = []
    print(f"{'окно':<8}{'вар':<10}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'альфа':>9}  контроль")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for tag, rate in (('без carry', 0.0), ('с carry', CARRY[y])):
            pf, _ = C1Carry(loader, 'A', uni, rate).run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            ctrl = ''
            if rate == 0.0:
                ctrl = 'OK' if abs(ret-BASE_C1[label]) < 0.05 else f'MISMATCH exp {BASE_C1[label]:+.2f}'
            else:
                rows.append((label, ret)); mdds.append(m)
            print(f"{label:<8}{tag:<10}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{ret-iR:>+9.2f}  {ctrl}")
    def summ(rows_):
        p = 1.0; q = 1.0; neg = 0
        for label, r in rows_:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        return (p-1)*100, (q-1)*100, (q**(1/3.35)-1)*100, neg
    c1c = summ(rows)
    c1b = summ(list(BASE_C1.items()))
    print(f"\n{'стратегия':<22}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    print(f"{'C1 без carry':<22}{c1b[0]:>+12.1f}{c1b[1]:>+11.1f}{c1b[2]:>9.1f}{'—':>10}{c1b[3]:>11}")
    print(f"{'C1 с carry':<22}{c1c[0]:>+12.1f}{c1c[1]:>+11.1f}{c1c[2]:>9.1f}{max(mdds):>10.2f}{c1c[3]:>11}")
    print(f"{'Sectors 1/30+carry':<22}{184.3:>+12.1f}{59.2:>+11.1f}{14.9:>9.1f}{11.21:>10.2f}{0:>11}")
    print(f"{'Leaders-95 (carry)':<22}{40.5:>+12.1f}{-17.0:>+11.1f}{-5.0:>9.1f}{29.68:>10.2f}{2:>11}")
    print("(Sectors и Leaders — ранее измеренные значения, справочно)")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
