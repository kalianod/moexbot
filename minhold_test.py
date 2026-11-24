#!/usr/bin/env python3
"""minhold_test.py — минимальный срок удержания против whipsaw.
Подавляет ТОЛЬКО мягкие выходы (mom12_neg, sma_signal) для позиций моложе N дней.
ATR-стоп работает всегда. Реализация: super()._check_exits + фильтр pending.
Конфигурация base (1/30), капитал 100 000, издержки Финама внутри модели 0.15%, без абонплаты.
Карта hybrid. Замер: издержки, сделки <=2 дней, доходность, просадка.
"""
import json, sqlite3, time
from datetime import date
from collections import defaultdict, deque
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor
from sectors_carry import CarryPortfolio

CAP = 100_000.0
SOFT = ('mom12_neg', 'sma_signal')

class MinHold(SectorsCarryFloor):
    def __init__(self, loader, mode, uni, smap, rate, minhold):
        super().__init__(loader, mode, uni, smap, rate, 30)
        self.pf = CarryPortfolio(CAP, rate)
        self.minhold = minhold
    def _check_exits(self, dt, snaps):
        super()._check_exits(dt, snaps)
        if self.minhold <= 0: return
        d = date.fromisoformat(dt)
        kept = []
        for o in self.pending:
            act, sym, w, reason = o
            if act == 'SELL' and reason in SOFT:
                p = self.pf.positions.get(sym)
                ed = p.get('entry_date') if p else None
                if isinstance(ed, str): ed = date.fromisoformat(ed)
                if ed is not None and (d - ed).days < self.minhold:
                    continue
            kept.append(o)
        self.pending = kept

def stats(pf, c):
    lots = defaultdict(deque); cost = 0.0; short = 0; closed = 0
    for t in pf.trades:
        sym = t['symbol']; px = float(t['price']); qty = int(t['qty'])
        cost += c * qty * px
        d = t['date']
        if isinstance(d, str): d = date.fromisoformat(d)
        if t['action'] == 'BUY':
            lots[sym].append([d, qty]); continue
        if t['action'] != 'SELL': continue
        left = qty
        while left > 0 and lots[sym]:
            lot = lots[sym][0]; take = min(left, lot[1]); left -= take; lot[1] -= take
            closed += 1
            if (d - lot[0]).days <= 2: short += 1
            if lot[1] == 0: lots[sym].popleft()
    return cost, short, closed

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
    res = {n: [] for n in (0,5,10)}; mdds = {n: [] for n in (0,5,10)}
    print(f"{'окно':<8}{'minHold':>8}{'ret%':>9}{'MDD%':>8}{'сделок':>8}{'закрыто':>8}"
          f"{'<=2дн':>7}{'издержки':>10}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for n in (0, 5, 10):
            pf, _ = MinHold(loader, 'A', uni, smap, CARRY[y], n).run()
            vals = [v for _, v in pf.equity_curve]
            peak = CAP; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/CAP-1)*100
            cost, short, closed = stats(pf, E.TOTAL_COST)
            res[n].append((label, ret)); mdds[n].append(m)
            print(f"{label:<8}{n:>8}{ret:>+9.2f}{m:>8.2f}{len(pf.trades):>8}{closed:>8}"
                  f"{short:>7}{cost:>10,.0f}{ret-iR:>+9.2f}")
    print(f"\n{'minHold':>8}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for n in (0,5,10):
        p=1.0; q=1.0; neg=0
        for label, r in res[n]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        print(f"{n:>8}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[n]):>10.2f}{neg:>11}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
