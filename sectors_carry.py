#!/usr/bin/env python3
"""sectors_carry.py — шаг 6: carry на свободный кэш + сайзинг floor (1/max(N,15)).
Наследник SectorsSizing (floor验证 контролем в шаге 5) + CarryPortfolio.
Движок backtest_engine.py НЕ изменяется.
Ставки по годам = допущение (денежный рынок, НЕ длинные ОФЗ): 10/10/16/18/14%.
Замер: средняя инвестированная доля, ret, MDD, альфа к IMOEX2, дельта к floor без carry.
"""
import sqlite3, time
from datetime import date
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_sizing import SectorsSizing

BASE_FLOOR = {'2022H2': 1.40, '2023': 73.97, '2024': 3.75, '2025': 13.32, '2026': 2.41}

class CarryPortfolio(E.Portfolio):
    """[STEP6] Кэш начисляет carry ежедневно. Остальное поведение Portfolio сохранено."""
    def __init__(self, capital, rate):
        super().__init__(capital)
        self.rate = rate
        self.inv_sum = 0.0; self.inv_n = 0
    def mark(self, dt, prices):
        self.cash *= (1 + self.rate / 252)      # начисление на остаток кэша за день
        eq = super().mark(dt, prices)
        if eq > 0:
            self.inv_sum += (eq - self.cash) / eq   # доля в бумагах
        self.inv_n += 1
        return eq
    def avg_inv(self):
        return self.inv_sum / self.inv_n * 100 if self.inv_n else 0.0

class SectorsCarry(SectorsSizing):
    def __init__(self, loader, mode, universe, sectors_map, rate):
        super().__init__(loader, mode, universe, sectors_map, wmode='floor', wfloor=15)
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
    acc = []
    print(f"{'окно':<8}{'floor без carry':>16}{'с carry':>10}{'delta':>8}"
          f"{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'IMOEX2%':>9}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        bt = SectorsCarry(loader, 'A', uni, smap, CARRY[y])
        pf, _ = bt.run()
        vals = [v for _, v in pf.equity_curve]
        peak = E.INITIAL_CAPITAL; mdd = 0.0
        for v in vals:
            peak = max(peak, v); mdd = max(mdd, (peak-v)/peak*100)
        ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
        acc.append((label, ret))
        print(f"{label:<8}{BASE_FLOOR[label]:>+16.2f}{ret:>+10.2f}{ret-BASE_FLOOR[label]:>+8.2f}"
              f"{mdd:>8.2f}{pf.avg_inv():>7.1f}{len(pf.trades):>8}{iR:>+9.2f}{ret-iR:>+9.2f}")
    p = 1.0; q = 1.0; r = 1.0
    for label, x in acc:
        p *= (1+x/100)
        if label != '2023': q *= (1+x/100)
        if label != '2022H2': r *= (1+x/100)
    print(f"\nкомпаунд итог {(p-1)*100:+.1f}% | без 2023 {(q-1)*100:+.1f}% "
          f"(~{(q**(1/3.35)-1)*100:.1f}%/год) | без 2022H2 {(r-1)*100:+.1f}%")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
