#!/usr/bin/env python3
"""year_matrix.py — матрица стратегий по годам: Leaders(B), C1, Sectors + MCFTR buy&hold.
2022H2/2023/2024/2025 из futoi.db (после дозагрузки), 2026 из backtest_2026.db.
Режим года — по IMOEX2 (доходность и просадка индекса).
Ограничения: 2022 = только H2 (lookback с 2021-09); carry по годам = допущение;
в Sectors бенчмарк-фильтр bench6 считается по концу ряда (известный look-ahead движка).
"""
import sqlite3, time, csv
from bisect import bisect_right
from datetime import date
from collections import defaultdict
import numpy as np
import backtest_engine as E
import leaders_replica as LR

CARRY = {2022: 0.10, 2023: 0.10, 2024: 0.16, 2025: 0.18, 2026: 0.14}

class Loader:
    def __init__(self, db, d0, d1):
        con = sqlite3.connect(db)
        self.data = defaultdict(list)
        for sym, dt, o, h, l, c, v in con.execute(
                "SELECT secid,tradedate,open,high,low,close,volume_shares FROM volume_analyze_daily "
                "WHERE tradedate BETWEEN ? AND ? ORDER BY secid,tradedate", (d0, d1)):
            self.data[sym].append((dt, o, h, l, c, v))
        con.close()
        all_days = sorted({r[0] for r in self.data.get('IMOEX2', [])})
        self.calendars = {'A': [d for d in all_days if date.fromisoformat(d).weekday() < 5],
                          'B': all_days}
        self._cache = {}
    def history(self, symbol, mode='A'):
        k = (symbol, mode)
        if k in self._cache: return self._cache[k]
        rows = self.data.get(symbol, [])
        if mode == 'A': rows = [r for r in rows if date.fromisoformat(r[0]).weekday() < 5]
        if not rows: self._cache[k] = None; return None
        a = np.array([(r[1], r[2], r[3], r[4]) for r in rows], dtype=float)
        self._cache[k] = ([r[0] for r in rows], a[:, 0], a[:, 1], a[:, 2], a[:, 3])
        return self._cache[k]
    def bar_on(self, symbol, dt):
        for r in self.data.get(symbol, []):
            if r[0] == dt: return (r[1], r[2], r[3], r[4])
        return None

def stats(eq, trades):
    vals = [v for _, v in eq]
    peak = E.INITIAL_CAPITAL; mdd = 0.0
    for v in vals:
        peak = max(peak, v); mdd = max(mdd, (peak - v) / peak * 100)
    return (vals[-1] / E.INITIAL_CAPITAL - 1) * 100, mdd, len(trades)

def bench(loader, d0, d1, sym='MCFTR'):
    h = loader.history(sym, 'A')
    if not h: return None, None
    ds, _, _, _, c = h
    i0 = bisect_right(ds, d0) - 1; i1 = bisect_right(ds, d1) - 1
    if i0 < 0 or i1 <= i0: return None, None
    ret = (c[i1] / c[i0] - 1) * 100
    peak = c[i0]; mdd = 0.0
    for v in c[i0:i1+1]:
        peak = max(peak, v); mdd = max(mdd, (peak - v) / peak * 100)
    return ret, mdd

def main():
    t0 = time.time()
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    smap = E.load_sectors_map()
    rows = []
    windows = [('2022H2', '2022-07-01', '2022-12-31', 'futoi'),
               ('2023', '2023-01-01', '2023-12-31', 'futoi'),
               ('2024', '2024-01-01', '2024-12-31', 'futoi'),
               ('2025', '2025-01-01', '2025-12-31', 'futoi'),
               ('2026', '2026-01-01', '2026-11-05', 'bt')]
    for label, d0, d1, src in windows:
        if src == 'futoi':
            loader = Loader('/home/kalian/moexbot/futoi.db', '2021-09-01', d1)
        else:
            loader = E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s, 'A')]
        full = loader.calendars['A']
        cal = [d for d in full if d0 <= d <= d1]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        LR.CARRY = CARRY[int(label[:4])]
        L = LR.Leaders(loader, uni); L.run(cal, full)
        rL = stats(L.eq_curve, L.trades)
        pf1, _ = E.BacktestC1(loader, 'A', uni).run(); rC = stats(pf1.equity_curve, pf1.trades)
        pf2, _ = E.BacktestSectors(loader, 'A', uni, smap).run(); rS = stats(pf2.equity_curve, pf2.trades)
        bR, bD = bench(loader, d0, d1)
        iR, iD = bench(loader, d0, d1, 'IMOEX2')
        for name, r in (('Leaders', rL), ('C1', rC), ('Sectors', rS)):
            rows.append(dict(year=label, strategy=name, n_uni=len(uni),
                             ret=r[0], mdd=r[1], trades=r[2], bench=bR, idx=iR))
        rows.append(dict(year=label, strategy='MCFTR_bh', n_uni=len(uni),
                         ret=bR, mdd=bD, trades=0, bench=bR, idx=iR))
        print(f"{label}: uni={len(uni)} | Leaders {rL[0]:+7.2f}% (mdd {rL[1]:5.2f}) | "
              f"C1 {rC[0]:+7.2f}% (mdd {rC[1]:5.2f}) | Sectors {rS[0]:+7.2f}% (mdd {rS[1]:5.2f}) | "
              f"MCFTR {bR:+7.2f}% | IMOEX2 {iR:+7.2f}% (mdd {iD:5.2f})")
    with open(E.OUT_DIR / 'year_matrix.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=['year','strategy','n_uni','ret','mdd','trades','bench','idx'])
        w.writeheader(); w.writerows(rows)
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
