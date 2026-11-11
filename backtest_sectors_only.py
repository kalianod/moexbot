#!/usr/bin/env python3
"""backtest_sectors_only.py — перепрогон только Sectors после фикса ротации.
C1 не затрагивается. Существующие CSV C1_* не перезаписываются."""
import time
from datetime import date
from collections import defaultdict
import csv
from backtest_engine import (
    DataLoader, BacktestSectors, load_sectors_map, summary_stats, monthly_report,
    DB_FILE, HEDGE_INDEX, BENCHMARK, START_DATE, END_DATE, INITIAL_CAPITAL, OUT_DIR, log,
)

def main():
    t0 = time.time()
    log("=== backtest_sectors_only.py старт ===")
    loader = DataLoader(DB_FILE)
    sectors_map = load_sectors_map()

    all_syms = [s for s in loader.data.keys() if s not in (HEDGE_INDEX, BENCHMARK, 'IMOEX')]
    level12 = set()
    cur = loader.conn.execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)")
    for (s,) in cur.fetchall():
        if s in all_syms: level12.add(s)
    level12 = sorted(level12); all_syms = sorted(all_syms)
    log(f"Набор level12: {len(level12)}, all: {len(all_syms)}")

    bench_A = loader.history(BENCHMARK, mode='A')
    bench_B = loader.history(BENCHMARK, mode='B')

    results = []
    for mode in ['A', 'B']:
        for uname, uni in [('level12', level12), ('all', all_syms)]:
            tag = f"Sectors_{mode}_{uname}"
            log(f"\n--- {tag} ---")
            bt = BacktestSectors(loader, mode, uni, sectors_map)
            pf, rejects = bt.run()
            bench = bench_A if mode == 'A' else bench_B
            bench_curve = []
            if bench:
                bdates, bclose = bench[0], bench[4]
                for i, d in enumerate(bdates):
                    if START_DATE <= date.fromisoformat(d) <= END_DATE:
                        bench_curve.append((d, bclose[i]))
            stats = summary_stats(pf.equity_curve, pf.trades, INITIAL_CAPITAL)
            stats.update(tag=tag, strategy='Sectors', mode=mode, universe=uname,
                         n_universe=len(uni), rejects=rejects)
            results.append(stats)
            # CSV
            with open(OUT_DIR / f"{tag}_trades.csv", 'w', newline='', encoding='utf-8') as f:
                w = csv.DictWriter(f, fieldnames=['date','symbol','action','price','qty','reason','profit_pct'])
                w.writeheader(); w.writerows(pf.trades)
            mrows = monthly_report(pf.equity_curve, bench_curve)
            with open(OUT_DIR / f"{tag}_monthly.csv", 'w', newline='', encoding='utf-8') as f:
                w = csv.DictWriter(f, fieldnames=['month','equity_first','equity_last','ret_pct',
                                                   'max_dd_pct','bench_ret_pct','alpha_pct'])
                w.writeheader(); w.writerows(mrows)
            with open(OUT_DIR / f"{tag}_equity.csv", 'w', newline='', encoding='utf-8') as f:
                w = csv.writer(f); w.writerow(['date','equity']); w.writerows(pf.equity_curve)
            log(f"    stats: ret={stats['total_ret_pct']:+.2f}%  mdd={stats['mdd_pct']:.2f}%  "
                f"sharpe={stats['sharpe']:.2f}  trades={stats['n_trades']}  weekend={stats['n_weekend_trades']}")

    log(f"\n=== Sectors перепрогон за {time.time()-t0:.1f} с ===")
    print("\n=== НОВЫЕ РЕЗУЛЬТАТЫ SECTORS (после мягкой ротации) ===")
    print(f"{'tag':<28} {'ret%':>8} {'mdd%':>7} {'sharpe':>7} {'trades':>7} {'weekend':>8}")
    for r in results:
        print(f"{r['tag']:<28} {r['total_ret_pct']:>+7.2f} {r['mdd_pct']:>7.2f} "
              f"{r['sharpe']:>7.2f} {r['n_trades']:>7} {r['n_weekend_trades']:>8}")
    print("\nC1-файлы не тронуты (C1_A_level12_*, C1_A_all_*, C1_B_*).")

if __name__ == '__main__':
    main()
