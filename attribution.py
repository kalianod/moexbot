#!/usr/bin/env python3
"""attribution.py — что именно дало доходность: кэш или акции, и какие бумаги.
Разбивка по окнам: прибыль всего = carry (начисления на кэш) + реализованный P&L + бумажный P&L.
Реализованный P&L по FIFO из pf.trades. Концентрация: доля топ-3 бумаг в прибыли от акций.
Конфиг боевой: floor 30, карта hybrid, 1 млн, carry, режим A, вселенная 1-2 эшелон.
"""
import json, sqlite3, time
from datetime import date
from collections import defaultdict, deque
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor
from sectors_carry import CarryPortfolio

class CarryTrack(CarryPortfolio):
    def __init__(self, capital, rate):
        super().__init__(capital, rate)
        self.carry_total = 0.0
    def mark(self, dt, prices):
        c0 = self.cash
        eq = super().mark(dt, prices)
        self.carry_total += (self.cash - c0)   # mark меняет кэш только начислением
        return eq

class Strat(SectorsCarryFloor):
    def __init__(self, loader, mode, uni, smap, rate):
        super().__init__(loader, mode, uni, smap, rate, 30)
        self.pf = CarryTrack(E.INITIAL_CAPITAL, rate)

def realized(trades):
    lots = defaultdict(deque); pnl = defaultdict(float); n = defaultdict(int)
    for t in trades:
        sym = t['symbol']; px = float(t['price']); qty = int(t['qty'])
        if t['action'] == 'BUY':
            lots[sym].append([px, qty]); continue
        if t['action'] != 'SELL': continue
        left = qty
        while left > 0 and lots[sym]:
            lot = lots[sym][0]; take = min(left, lot[1])
            pnl[sym] += (px - lot[0]) * take
            left -= take; lot[1] -= take; n[sym] += 1
            if lot[1] == 0: lots[sym].popleft()
    return pnl, n

def main():
    t0 = time.time()
    smap = json.load(open('/home/kalian/moexbot/sectors_config_hybrid.json', encoding='utf-8'))
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    windows = [('2022H2','2022-07-01','2022-12-31','futoi',2022),
               ('2023','2023-01-01','2023-12-31','futoi',2023),
               ('2024','2024-01-01','2024-12-31','futoi',2024),
               ('2025','2025-01-01','2025-12-31','futoi',2025),
               ('2026','2026-01-01','2026-11-05','bt',2026)]
    print(f"{'окно':<8}{'прибыль':>12}{'кэш':>12}{'акции реализ':>14}{'акции бумаж':>13}"
          f"{'доля кэша':>11}{'бумаг':>7}{'топ-3 доля':>11}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        st = Strat(loader, 'A', uni, smap, CARRY[y])
        pf, _ = st.run()
        total = pf.equity_curve[-1][1] - E.INITIAL_CAPITAL
        carry = st.pf.carry_total
        pnl, ntr = realized(pf.trades)
        # бумажный P&L по открытым позициям на конец окна
        unreal = 0.0; upnl = {}
        last_dt = pf.equity_curve[-1][0]
        for sym, p in pf.positions.items():
            h = loader.history(sym, 'A')
            if h is None: continue
            ds, o, hi, lo, c = h
            idx = max((i for i, d in enumerate(ds) if d <= last_dt), default=None)
            if idx is None: continue
            q = p.get('qty') or 0; ep = p.get('entry_price') or 0
            v = (c[idx] - ep) * q
            upnl[sym] = v; unreal += v
        eq_real = sum(pnl.values())
        allp = dict(pnl)
        for s, v in upnl.items(): allp[s] = allp.get(s, 0) + v
        pos = sorted(((s, v) for s, v in allp.items() if v > 0), key=lambda x: -x[1])
        eq_all = eq_real + unreal
        top3 = sum(v for _, v in pos[:3]) / eq_all * 100 if eq_all > 0 else 0
        share = carry / total * 100 if total else 0
        print(f"{label:<8}{total:>12,.0f}{carry:>12,.0f}{eq_real:>14,.0f}{unreal:>13,.0f}"
              f"{share:>10.1f}%{len(allp):>7}{top3:>10.1f}%")
        best = ', '.join(f'{s} {v:+,.0f}' for s, v in sorted(allp.items(), key=lambda x: -x[1])[:5])
        worst = ', '.join(f'{s} {v:+,.0f}' for s, v in sorted(allp.items(), key=lambda x: x[1])[:3])
        print(f'         лучшие: {best}')
        print(f'         худшие: {worst}')
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
