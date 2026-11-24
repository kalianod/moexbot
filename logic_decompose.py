#!/usr/bin/env python3
"""logic_decompose.py — разложение разницы engine vs bot на три причины.
Уже измерено: engine (абс. моментумы + бенч 179 баров, без выхода 6M<бенч) = +186.8%
              bot    (лаг. моментумы + бенч 180 кал.дн + выход 6M<бенч)   = +170.8%
Здесь: fixbench = engine, но бенч за 180 календарных дней (изоляция окна)
       exit6m   = engine + выход 6M<бенч (изоляция дополнительного выхода)
Остальное идентично engine. Капитал 1 млн, carry, карта hybrid, 1-2 эшелон.
"""
import json, sqlite3, time
from datetime import date, timedelta as _td
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor

def bench_180cal(self, upto_date=None):
    h = self.loader.history(E.BENCHMARK, mode=self.mode)
    if h is None: return None
    dates, o, hi, lo, c = h
    if upto_date is None: upto_date = dates[-1]
    idx = None
    for i, d in enumerate(dates):
        if d > upto_date: break
        idx = i
    if idx is None: return None
    target = (date.fromisoformat(upto_date) - _td(days=180)).isoformat()
    j = None
    for k in range(idx, -1, -1):
        if dates[k] <= target: j = k; break
    if j is None: return None
    return (c[idx]/c[j] - 1)*100

class FixBench(SectorsCarryFloor):
    _check_bench = bench_180cal

class Exit6m(SectorsCarryFloor):
    def _check_exits(self, dt, snaps):
        super()._check_exits(dt, snaps)
        b6 = self._check_bench(dt)
        if b6 is None: return
        for sym in list(self.pf.positions.keys()):
            s = snaps.get(sym)
            if not s: continue
            if s['m6'] < b6 and not any(o[0]=='SELL' and o[1]==sym for o in self.pending):
                self.pending.append(('SELL', sym, None, 'bench6_exit'))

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
    res = {'fixbench': [], 'exit6m': []}; mdds = {'fixbench': [], 'exit6m': []}
    print(f"{'окно':<8}{'вариант':<10}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for name, cls in (('fixbench', FixBench), ('exit6m', Exit6m)):
            pf, _ = cls(loader, 'A', uni, smap, CARRY[y], 30).run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            res[name].append((label, ret)); mdds[name].append(m)
            print(f"{label:<8}{name:<10}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{ret-iR:>+9.2f}")
    print(f"\n{'вариант':<10}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for name in res:
        p=1.0; q=1.0; neg=0
        for label, r in res[name]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        print(f"{name:<10}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[name]):>10.2f}{neg:>11}")
    print('справочно: engine +186.8% / 15.4%/год / MDD 10.63 | bot +170.8% / 14.8%/год / MDD 11.31')
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
