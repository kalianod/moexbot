#!/usr/bin/env python3
"""sectors_hedge.py — шаг 8: хедж-overlay поверх лучшей конфигурации (1/30 + carry).
Шорт IMOEX2 при close<SMA200, закрытие при close>SMA200. Сигнал close(t) -> open(t+1).
Размер = ratio * инвестированная стоимость. ratio 0 (контроль) / 0.5 / 1.0.
Наследник SectorsCarryFloor(floor=30). Движок НЕ меняется.
ОГРАНИЧЕНИЕ: хедж без комиссий/маржи/роллирования (синтетический шорт индекса).
"""
import sqlite3, time
from datetime import date
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor

BASE = {'2022H2': 5.69, '2023': 78.60, '2024': 12.47, '2025': 22.47, '2026': 9.35}
RATIOS = (0.0, 0.5, 1.0)

class SectorsHedge(SectorsCarryFloor):
    def __init__(self, loader, mode, universe, sectors_map, rate, ratio):
        super().__init__(loader, mode, universe, sectors_map, rate, 30)
        self.ratio = ratio
        self.hedge_notional = 0.0
        self.hedge_days = 0

    def _hedge_signal(self, dt_str):
        if self.ratio <= 0: return
        h = self.loader.history(E.HEDGE_INDEX, mode=self.mode)
        if h is None: return
        dates, o, hi, lo, c = h
        idx = None
        for i, d in enumerate(dates):
            if d > dt_str: break
            idx = i
        if idx is None or idx < 199: return
        sma200 = sum(c[idx-199:idx+1]) / 200.0
        below = c[idx] < sma200
        if below and self.pf.hedge is None:
            eq = self.pf.equity_curve[-1][1] if self.pf.equity_curve else self.pf.cash
            notional = max(0.0, eq - self.pf.cash) * self.ratio
            if notional > 0:
                self.hedge_notional = notional
                self.pending.append(('HEDGE_OPEN', E.HEDGE_INDEX, None, 'hedge_on'))
        elif not below and self.pf.hedge is not None:
            self.pending.append(('HEDGE_CLOSE', E.HEDGE_INDEX, None, 'hedge_off'))

    def run(self):
        cal = [d for d in self.loader.calendars[self.mode]
               if E.START_DATE <= date.fromisoformat(d) <= E.END_DATE]
        last_reb = None
        for dt_str in cal:
            dt = date.fromisoformat(dt_str)
            for act, sym, w, reason in self.pending:
                bar = self.loader.bar_on(sym, dt_str)
                if bar is None: continue
                if act == 'BUY':
                    self.pf.buy(dt, sym, bar[0], w, self.pf.equity(), reason)
                elif act == 'SELL':
                    self.pf.sell(dt, sym, bar[0], reason)
                elif act == 'HEDGE_OPEN':
                    self.pf.open_hedge(dt, bar[0], self.hedge_notional)
                elif act == 'HEDGE_CLOSE':
                    self.pf.close_hedge(dt, bar[0])
            self.pending = []
            snaps = {}
            for sym in self.universe:
                if sym in (E.HEDGE_INDEX, E.BENCHMARK): continue
                s = self._mom_by_calendar(sym, dt_str)
                if s: snaps[sym] = s
            self._check_exits(dt_str, snaps)
            bench6 = self._check_bench(dt_str)
            if last_reb is None or (dt - last_reb).days >= 1:
                self._do_rebalance(dt_str, snaps, bench6); last_reb = dt
            self._hedge_signal(dt_str)
            prices = {sym: s['price'] for sym, s in snaps.items()}
            hb = self.loader.bar_on(E.HEDGE_INDEX, dt_str)
            if hb: prices[E.HEDGE_INDEX] = hb[3]
            self.pf.mark(dt_str, prices)
            if self.pf.hedge is not None: self.hedge_days += 1
        return self.pf, dict(self.reject_stats)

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
    res = {r: [] for r in RATIOS}; mdds = {r: [] for r in RATIOS}
    print(f"{'окно':<8}{'ratio':>6}{'ret%':>9}{'MDD%':>8}{'альфа':>9}{'hedge дн':>10}  контроль")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for r in RATIOS:
            bt = SectorsHedge(loader, 'A', uni, smap, CARRY[y], r)
            pf, _ = bt.run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            res[r].append((label, ret)); mdds[r].append(m)
            ctrl = ''
            if r == 0.0:
                ctrl = 'OK' if abs(ret-BASE[label]) < 0.05 else f'MISMATCH exp {BASE[label]:+.2f}'
            print(f"{label:<8}{r:>6.1f}{ret:>+9.2f}{m:>8.2f}{ret-iR:>+9.2f}{bt.hedge_days:>10}  {ctrl}")
    print(f"\n{'ratio':>6}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for r in RATIOS:
        p = 1.0; q = 1.0; neg = 0
        for label, x in res[r]:
            p *= (1+x/100)
            if label != '2023': q *= (1+x/100)
            if x < 0: neg += 1
        print(f"{r:>6.1f}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[r]):>10.2f}{neg:>11}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
