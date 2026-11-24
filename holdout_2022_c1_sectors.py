#!/usr/bin/env python3
"""holdout_2022_c1_sectors.py — holdout C1 и Sectors на 2022 H2 (futoi.db).
Использует те же параметры, что и backtest_engine.py, но на данных futoi.db.
"""
import sqlite3, time
from datetime import date
from collections import defaultdict
from pathlib import Path
import backtest_engine as E

FUTOI_DB = Path('/home/kalian/moexbot/futoi.db')

def load_futoi_as_loader():
    """Создаёт DataLoader-подобный объект из futoi.db."""
    con = sqlite3.connect(FUTOI_DB)
    cur = con.execute("""
        SELECT secid, tradedate, open, high, low, close, volume_shares
        FROM volume_analyze_daily
        WHERE tradedate >= '2021-09-01' AND tradedate <= '2022-12-31'
        ORDER BY secid, tradedate
    """)
    data = defaultdict(list)
    for sym, dt, o, h, l, c, v in cur.fetchall():
        data[sym].append((dt, o, h, l, c, v))
    con.close()
    return data

class FutoiLoader:
    """Адаптер futoi.db под интерфейс DataLoader из backtest_engine."""
    def __init__(self, data):
        self.data = data
        self._cache = {}
        # FIX: добавляем calendars (нужен для BacktestC1.run)
        all_days = sorted({r[0] for sym in data for r in data[sym]})
        trading = [d for d in all_days if date.fromisoformat(d).weekday() < 5]
        self.calendars = {'A': trading, 'B': all_days}
    
    def history(self, symbol, mode='A'):
        key = (symbol, mode)
        if key in self._cache:
            return self._cache[key]
        rows = self.data.get(symbol, [])
        if not rows:
            self._cache[key] = None
            return None
        arr = [(r[1], r[2], r[3], r[4]) for r in rows]
        dates = [r[0] for r in rows]
        import numpy as np
        self._cache[key] = (dates, np.array([r[0] for r in arr], dtype=float),
                            np.array([r[1] for r in arr], dtype=float),
                            np.array([r[2] for r in arr], dtype=float),
                            np.array([r[3] for r in arr], dtype=float))
        return self._cache[key]
    
    def bar_on(self, symbol, dt):
        for r in self.data.get(symbol, []):
            if r[0] == dt:
                return (r[1], r[2], r[3], r[4])
        return None

def main():
    t0 = time.time()
    # FIX: переопределяем временные окна движка под holdout
    E.START_DATE = date(2022, 7, 1)
    E.END_DATE   = date(2022, 12, 31)
    print("=== Holdout C1 и Sectors на 2022 H2 ===")
    
    data = load_futoi_as_loader()
    loader = FutoiLoader(data)
    
    # Вселенная: level12 из backtest_2026.db, пересечение с futoi
    con2 = sqlite3.connect(E.DB_FILE)
    cur = con2.execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)")
    l12 = sorted(s for (s,) in cur.fetchall() if s in data)
    con2.close()
    print(f"level12 тикеров в futoi: {len(l12)}")
    
    # Календарь 2022 H2
    all_dates = set()
    for sym in l12:
        for r in data[sym]:
            dt = date.fromisoformat(r[0])
            if date(2022, 7, 1) <= dt <= date(2022, 12, 31):
                all_dates.add(dt)
    cal = sorted(d.isoformat() for d in all_dates)
    print(f"Календарь 2022 H2: {cal[0]} … {cal[-1]} ({len(cal)} дней)")
    
    # Запуск C1
    print("\n--- C1_A_level12 (2022 H2) ---")
    bt_c1 = E.BacktestC1(loader, 'A', l12)
    pf_c1, rej_c1 = bt_c1.run()
    stats_c1 = E.summary_stats(pf_c1.equity_curve, pf_c1.trades, E.INITIAL_CAPITAL)
    print(f"C1: ret={stats_c1['total_ret_pct']:+.2f}% mdd={stats_c1['mdd_pct']:.2f}% trades={stats_c1['n_trades']}")
    
    # Запуск Sectors
    print("\n--- Sectors_A_level12 (2022 H2) ---")
    sectors_map = E.load_sectors_map()
    bt_sec = E.BacktestSectors(loader, 'A', l12, sectors_map)
    pf_sec, rej_sec = bt_sec.run()
    stats_sec = E.summary_stats(pf_sec.equity_curve, pf_sec.trades, E.INITIAL_CAPITAL)
    print(f"Sectors: ret={stats_sec['total_ret_pct']:+.2f}% mdd={stats_sec['mdd_pct']:.2f}% trades={stats_sec['n_trades']}")
    
    print(f"\n=== Итоговая таблица ===")
    print(f"{'Стратегия':<20} {'2022 H2':>10} {'2026':>10}")
    print(f"{'Только Лидеры':<20} {'+8.94%':>10} {'-11.83%':>10}")
    print(f"{'C1':<20} {stats_c1['total_ret_pct']:>+9.2f}% {5.74:>+9.2f}%")
    print(f"{'Sectors':<20} {stats_sec['total_ret_pct']:>+9.2f}% {0.50:>+9.2f}%")
    
    print(f"\ndone {time.time()-t0:.1f}s")

if __name__ == '__main__':
    main()
