#!/usr/bin/env python3
"""logic_compare.py — сравнение логики бэктест-движка и боевого бота.
engine: абсолютные моментумы, бенч 179 баров, без выхода 6M<бенч.
bot   : лаговые моментумы (как в moexmomentumbot_sectors), бенч 180 календ. дней,
        + выход 6M<бенч, недельная дата сдвинута на понедельник.
Обе: капитал 1 млн, carry, карта hybrid, издержки 0.15%, вселенная 1-2 эшелон.
Движок НЕ изменяется — вариант bot реализован наследником.
"""
import json, sqlite3, time
from datetime import date, timedelta as _td
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor

class BotLogic(SectorsCarryFloor):
    def _mom_by_calendar(self, sym, upto_date):
        h = self.loader.history(sym, mode=self.mode)
        if h is None: return None
        dates, o, hi, lo, c = h
        idx = None
        for i, d in enumerate(dates):
            if d > upto_date: break
            idx = i
        if idx is None or idx < 252: return None
        base_d = date.fromisoformat(upto_date)
        def price_on(d):
            t = d.isoformat()
            for j in range(idx, -1, -1):
                if dates[j] <= t: return c[j]
            return None
        wa = base_d - _td(days=7); wa = wa - _td(days=wa.weekday())
        p_now = c[idx]
        p1w = price_on(wa)
        p1m = price_on(base_d - _td(days=30))
        p6m = price_on(base_d - _td(days=180))
        p12m = price_on(base_d - _td(days=365))
        if None in (p_now, p1w, p1m, p6m, p12m): return None
        m1_lag  = (p1w/p1m - 1)*100 if p1m > 0 else 0
        m6_lag  = (p1m/p6m - 1)*100 if p6m > 0 else 0
        m12_lag = (p1m/p12m - 1)*100 if p12m > 0 else 0
        m12_abs = (p_now/p12m - 1)*100 if p12m > 0 else 0
        m6_abs  = (p_now/p6m - 1)*100 if p6m > 0 else 0
        w = self.params['weights']
        comb = m12_lag*w['m12'] + m6_lag*w['m6'] + m1_lag*w['m1']
        sf = E.sma(c[:idx+1], self.params['sma_fast'])
        ss = E.sma(c[:idx+1], self.params['sma_slow'])
        at = E.atr(hi[:idx+1], lo[:idx+1], c[:idx+1], self.params['atr_period'])
        if None in (sf, ss, at): return None
        return dict(sym=sym, price=p_now, m12=m12_lag, m12_abs=m12_abs,
                    m6=m6_abs, m1=m1_lag, comb=comb, sf=sf, ss=ss, atr=at,
                    sector=self.sectors_map_symbol(sym))

    def _check_bench(self, upto_date=None):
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

    def _check_exits(self, dt, snaps):
        # бот выходит по АБСОЛЮТНОМУ 12M; подменяем m12 только на время вызова
        swapped = {}
        for k, v in snaps.items():
            v2 = dict(v); v2['m12'] = v.get('m12_abs', v['m12']); swapped[k] = v2
        super()._check_exits(dt, swapped)
        # дополнительный выход бота: абсолютный 6M < бенча
        b6 = self._check_bench(dt)
        if b6 is None: return
        for sym in list(self.pf.positions.keys()):
            s = snaps.get(sym)
            if not s: continue
            if s['m6'] < b6 and not any(o[0] == 'SELL' and o[1] == sym for o in self.pending):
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
    res = {'engine': [], 'bot': []}; mdds = {'engine': [], 'bot': []}
    print(f"{'окно':<8}{'логика':<8}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for name, cls in (('engine', SectorsCarryFloor), ('bot', BotLogic)):
            pf, _ = cls(loader, 'A', uni, smap, CARRY[y], 30).run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            res[name].append((label, ret)); mdds[name].append(m)
            print(f"{label:<8}{name:<8}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{ret-iR:>+9.2f}")
    print(f"\n{'логика':<8}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for name in res:
        p=1.0; q=1.0; neg=0
        for label, r in res[name]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        print(f"{name:<8}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[name]):>10.2f}{neg:>11}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
