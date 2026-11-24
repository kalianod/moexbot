#!/usr/bin/env python3
"""echelon3_test.py — даёт ли 3 эшелон альфу.
Вселенные: level12 (как сейчас) vs all (1+2+3). Карта: sectors_config_hybrid.json.
Сайзинг 1/30 + carry. Дополнительно: realized PnL по эшелонам (FIFO).
ЭТАП 1 — стандартные издержки. Если сигнал есть, ЭТАП 2 — повышенные (спред 3 эшелона).
"""
import json, sqlite3, time
from datetime import date
from collections import defaultdict, deque
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor

REF = {'2022H2':5.69,'2023':81.43,'2024':12.42,'2025':23.14,'2026':9.61}  # hybrid без YDEX, справочно

def by_echelon(pf, lvl, c):
    lots = defaultdict(deque); agg = defaultdict(float); cnt = defaultdict(int)
    for t in pf.trades:
        sym = t['symbol']; act = t['action']; px = float(t['price']); qty = int(t['qty'])
        if act == 'BUY': lots[sym].append([px, qty]); continue
        if act != 'SELL': continue
        left = qty
        while left > 0 and lots[sym]:
            lot = lots[sym][0]; take = min(left, lot[1]); left -= take; lot[1] -= take
            g = 'L3' if lvl.get(sym) == 3 else ('L12' if lvl.get(sym) in (1,2) else '?')
            agg[g] += take*(px*(1-c) - lot[0]*(1+c)); cnt[g] += 1
            if lot[1] == 0: lots[sym].popleft()
    return agg, cnt

def main():
    t0 = time.time()
    smap = json.load(open('/home/kalian/moexbot/sectors_config_hybrid.json', encoding='utf-8'))
    con = sqlite3.connect(E.DB_FILE)
    lvl = dict(con.execute("SELECT symbol, listlevel FROM ticker_meta"))
    l12 = sorted(s for s, v in lvl.items() if v in (1,2))
    allu = sorted(s for s, v in lvl.items() if v in (1,2,3))
    print(f'level12: {len(l12)} | all: {len(allu)} | L3: {len(allu)-len(l12)}')
    windows = [('2022H2','2022-07-01','2022-12-31','futoi',2022),
               ('2023','2023-01-01','2023-12-31','futoi',2023),
               ('2024','2024-01-01','2024-12-31','futoi',2024),
               ('2025','2025-01-01','2025-12-31','futoi',2025),
               ('2026','2026-01-01','2026-11-05','bt',2026)]
    res = {'level12': [], 'all': []}; mdds = {'level12': [], 'all': []}
    print(f"\n{'окно':<8}{'вселенная':<10}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}"
          f"{'PnL L12':>12}{'PnL L3':>12}{'сделок L3':>10}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        for name, u in (('level12', l12), ('all', allu)):
            uni = [s for s in u if loader.history(s,'A')]
            pf, _ = SectorsCarryFloor(loader, 'A', uni, smap, CARRY[y], 30).run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            res[name].append((label, ret)); mdds[name].append(m)
            agg, cnt = by_echelon(pf, lvl, E.TOTAL_COST)
            print(f"{label:<8}{name:<10}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{agg.get('L12',0):>+12,.0f}{agg.get('L3',0):>+12,.0f}{cnt.get('L3',0):>10}")
    print(f"\n{'вселенная':<10}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for name in res:
        p = 1.0; q = 1.0; neg = 0
        for label, r in res[name]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        print(f"{name:<10}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[name]):>10.2f}{neg:>11}")
    print('справочно hybrid без YDEX:', REF)
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
