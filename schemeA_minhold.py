#!/usr/bin/env python3
"""schemeA_minhold.py — финальный тест: схема A (10 секторов x 1) x minHold {0,5}.
Капитал 100 000, Финам без абонплаты (издержки 0.15%/сторону включают 0.065% тарифа + спред).
minHold подавляет только мягкие выходы (mom12_neg, sma_signal); ATR-стоп всегда активен.
Карта hybrid. Контроль A+0 обязан повторить замер без абонплаты.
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
CTRL_A0 = {'2022H2': 6.46, '2023': 79.68, '2024': 9.65, '2025': 14.29, '2026': 3.31}
REF_BASE5 = {'2022H2': 5.72, '2023': 80.52, '2024': 11.62, '2025': 22.60, '2026': 11.19}

class SchemeA(SectorsCarryFloor):
    def __init__(self, loader, mode, uni, smap, rate, minhold):
        super().__init__(loader, mode, uni, smap, rate, 30)
        self.pf = CarryPortfolio(CAP, rate)
        self.params['max_active'] = 10
        self.minhold = minhold

    def _check_exits(self, dt, snaps):
        super()._check_exits(dt, snaps)
        if self.minhold <= 0: return
        d = date.fromisoformat(dt); kept = []
        for o in self.pending:
            act, sym, w, reason = o
            if act == 'SELL' and reason in SOFT:
                p = self.pf.positions.get(sym)
                ed = p.get('entry_date') if p else None
                if isinstance(ed, str): ed = date.fromisoformat(ed)
                if ed is not None and (d - ed).days < self.minhold: continue
            kept.append(o)
        self.pending = kept

    def _do_rebalance(self, dt, snaps, bench6):
        by = defaultdict(list)
        for sym, s in snaps.items():
            if s['m12'] < self.params['min_12m_momentum']:
                self.reject_stats['mom12'] += 1; continue
            if s['sf'] <= s['ss']:
                self.reject_stats['trend'] += 1; continue
            if bench6 is not None and s['m6'] <= bench6:
                self.reject_stats['bench'] += 1; continue
            by[s['sector']].append(s)
        for k in by: by[k].sort(key=lambda x: x['comb'], reverse=True)
        if not by: return
        cand = sorted((i[0] for i in by.values()), key=lambda x: x['comb'], reverse=True)[:10]
        w = 1.0 / 10
        n_buy = sum(1 for p in self.pending if p[0]=='BUY')
        n_sell = sum(1 for p in self.pending if p[0]=='SELL')
        held = set(self.pf.positions); sell_set = {p[1] for p in self.pending if p[0]=='SELL'}
        for s in cand:
            sym = s['sym']
            if sym in held or sym in {p[1] for p in self.pending if p[0]=='BUY'}: continue
            if len(self.pf.positions) + n_buy - n_sell < self.params['max_active']:
                self.pending.append(('BUY', sym, w, 'rebalance_new')); n_buy += 1
            else:
                worst, ws = None, None
                for h in held:
                    if h in sell_set: continue
                    hs = snaps.get(h); sc = hs['comb'] if hs else -1e9
                    if ws is None or sc < ws: ws, worst = sc, h
                if worst is not None and s['comb'] > ws:
                    self.pending.append(('SELL', worst, None, 'rotation_replace'))
                    self.pending.append(('BUY', sym, w, 'rebalance_replace'))
                    n_sell += 1; n_buy += 1; sell_set.add(worst)

def stats(pf, c):
    lots = defaultdict(deque); cost = 0.0; short = 0; closed = 0
    for t in pf.trades:
        sym = t['symbol']; px = float(t['price']); qty = int(t['qty'])
        cost += c * qty * px
        d = t['date']
        if isinstance(d, str): d = date.fromisoformat(d)
        if t['action'] == 'BUY': lots[sym].append([d, qty]); continue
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
    res = {n: [] for n in (0,5)}; mdds = {n: [] for n in (0,5)}
    print(f"{'окно':<8}{'minHold':>8}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}"
          f"{'<=2дн':>7}{'издержки':>10}{'альфа':>9}  контроль")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for n in (0, 5):
            pf, _ = SchemeA(loader, 'A', uni, smap, CARRY[y], n).run()
            vals = [v for _, v in pf.equity_curve]
            peak = CAP; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/CAP-1)*100
            cost, short, closed = stats(pf, E.TOTAL_COST)
            res[n].append((label, ret)); mdds[n].append(m)
            ctrl = ''
            if n == 0:
                ctrl = 'OK' if abs(ret-CTRL_A0[label]) < 0.05 else f'MISMATCH exp {CTRL_A0[label]:+.2f}'
            print(f"{label:<8}{n:>8}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}{len(pf.trades):>8}"
                  f"{short:>7}{cost:>10,.0f}{ret-iR:>+9.2f}  {ctrl}")
    print(f"\n{'вариант':<14}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for n in (0,5):
        p=1.0; q=1.0; neg=0
        for label, r in res[n]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        print(f"{'A+minHold'+str(n):<14}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[n]):>10.2f}{neg:>11}")
    p=1.0; q=1.0
    for label, r in REF_BASE5.items():
        p *= (1+r/100)
        if label != '2023': q *= (1+r/100)
    print(f"{'base+minHold5':<14}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
          f"{(q**(1/3.35)-1)*100:>9.1f}{10.19:>10.2f}{0:>11}  (справочно)")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
