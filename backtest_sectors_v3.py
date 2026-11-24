#!/usr/bin/env python3
"""backtest_sectors_v3.py — перепрогон ТОЛЬКО Sectors с мягкой ротацией.
Движок не меняется: ротация переопределена в наследнике.
Старые Sectors_* файлы НЕ трогаются (сравнение до/после).
Запуск: ./venv/bin/python backtest_sectors_v3.py
"""
import csv, time
from collections import defaultdict
import backtest_engine as E

class SectorsV3(E.BacktestSectors):
    def _do_rebalance(self, dt, snaps, bench6):
        # мягкая ротация: есть место -> купить; нет места -> заменить худшего,
        # только если новый сильнее; иначе ничего не делать
        by_sector = defaultdict(list)
        for sym, s in snaps.items():
            if s['m12'] < self.params['min_12m_momentum']:
                self.reject_stats['mom12'] += 1; continue
            if s['sf'] <= s['ss']:
                self.reject_stats['trend'] += 1; continue
            if bench6 is not None and s['m6'] <= bench6:
                self.reject_stats['bench'] += 1; continue
            by_sector[s['sector']].append(s)
        cands = []
        for sector, items in by_sector.items():
            items.sort(key=lambda x: x['comb'], reverse=True)
            cands.extend(items[:self.top_n_by_sector.get(sector, 3)])
        cands.sort(key=lambda x: x['comb'], reverse=True)
        cands = cands[:self.params['max_active']]
        w = 1.0 / self.params['max_active']  # допущение: фикс. вес 1/30; уточним по grep
        n_buy = sum(1 for p in self.pending if p[0] == 'BUY')
        n_sell = sum(1 for p in self.pending if p[0] == 'SELL')
        sell_set = {p[1] for p in self.pending if p[0] == 'SELL'}
        buy_set = {p[1] for p in self.pending if p[0] == 'BUY'}
        held = set(self.pf.positions.keys())
        for s in cands:
            sym = s['sym']
            if sym in held or sym in buy_set:
                continue
            if len(self.pf.positions) + n_buy - n_sell < self.params['max_active']:
                self.pending.append(('BUY', sym, w, 'rebalance_new'))
                n_buy += 1; buy_set.add(sym)
            else:
                worst, ws = None, None
                for h in held:
                    if h in sell_set: continue
                    hs = snaps.get(h); sc = hs['comb'] if hs else -1e9
                    if ws is None or sc < ws: ws, worst = sc, h
                if worst is not None and s['comb'] > ws:
                    self.pending.append(('SELL', worst, None, 'rotation_replace'))
                    self.pending.append(('BUY', sym, w, 'rebalance_replace'))
                    n_sell += 1; n_buy += 1
                    sell_set.add(worst); buy_set.add(sym)

def main():
    t0 = time.time()
    loader = E.DataLoader(E.DB_FILE)
    smap = E.load_sectors_map()
    all_syms = sorted(s for s in loader.data
                      if s not in (E.HEDGE_INDEX, E.BENCHMARK, 'IMOEX'))
    cur = loader.conn.execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)")
    l12 = sorted(s for (s,) in cur.fetchall() if s in set(all_syms))
    rows = []
    for mode in ('A', 'B'):
        for uname, uni in (('level12', l12), ('all', all_syms)):
            tag = f'SectorsV3_{mode}_{uname}'
            bt = SectorsV3(loader, mode, uni, smap)
            pf, rej = bt.run()
            st = E.summary_stats(pf.equity_curve, pf.trades, E.INITIAL_CAPITAL)
            st.update(tag=tag, mode=mode, universe=uname, n_universe=len(uni))
            rows.append(st)
            with open(E.OUT_DIR / f'{tag}_trades.csv', 'w', newline='', encoding='utf-8') as f:
                w = csv.DictWriter(f, fieldnames=['date','symbol','action','price','qty','reason','profit_pct'])
                w.writeheader(); w.writerows(pf.trades)
            with open(E.OUT_DIR / f'{tag}_equity.csv', 'w', newline='', encoding='utf-8') as f:
                w = csv.writer(f); w.writerow(['date','equity']); w.writerows(pf.equity_curve)
            mrows = E.monthly_report(pf.equity_curve)
            with open(E.OUT_DIR / f'{tag}_monthly.csv', 'w', newline='', encoding='utf-8') as f:
                w = csv.DictWriter(f, fieldnames=['month','equity_first','equity_last','ret_pct',
                                                  'max_dd_pct','bench_ret_pct','alpha_pct'])
                w.writeheader(); w.writerows(mrows)
            print(f"{tag}: ret={st['total_ret_pct']:+.2f}% mdd={st['mdd_pct']:.2f}% "
                  f"trades={st['n_trades']} weekend={st['n_weekend_trades']}")
    with open(E.OUT_DIR / 'summary_sectors_v3.csv', 'w', newline='', encoding='utf-8') as f:
        cols = ['tag','mode','universe','n_universe','total_ret_pct','mdd_pct','sharpe',
                'sortino','n_trades','n_closed','win_rate_pct','profit_factor',
                'n_weekend_trades','final_equity']
        w = csv.DictWriter(f, fieldnames=cols, extrasaction='ignore')
        w.writeheader(); w.writerows(rows)
    print(f"done {time.time()-t0:.1f}s")

if __name__ == '__main__':
    main()
