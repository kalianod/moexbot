#!/usr/bin/env python3
"""compound_leaders.py — компаунд-прогон Leaders(B) с 1 млн: 2022H2->2026.
Equity переносится между годами (как на слайде). Печатает годовые % и рублёвый доход,
рядом — слайдовые % для сверки. 2017-2021 и полный 2022 недоступны (нет истории).
"""
import sqlite3, time
from datetime import date
import backtest_engine as E
import leaders_replica as LR
from year_matrix import Loader, CARRY

SLIDE = {2022: -19.1, 2023: 84.0, 2024: -12.2, 2025: -10.9, 2026: -22.0}

def main():
    t0 = time.time()
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    equity = 1_000_000.0
    windows = [('2022H2', '2022-07-01', '2022-12-31', 'futoi', 2022),
               ('2023', '2023-01-01', '2023-12-31', 'futoi', 2023),
               ('2024', '2024-01-01', '2024-12-31', 'futoi', 2024),
               ('2025', '2025-01-01', '2025-12-31', 'futoi', 2025),
               ('2026', '2026-01-01', '2026-11-05', 'bt', 2026)]
    print(f"{'окно':<8}{'база, млн':>10}{'наш %':>9}{'слайд %':>9}{'доход, руб':>14}{'equity, млн':>12}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db', '2021-09-01', d1) if src == 'futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s, 'A')]
        full = loader.calendars['A']
        cal = [d for d in full if d0 <= d <= d1]
        E.INITIAL_CAPITAL = equity
        LR.CARRY = CARRY[y]
        L = LR.Leaders(loader, uni); L.run(cal, full)
        end = L.eq_curve[-1][1]
        ret = (end / equity - 1) * 100
        print(f"{label:<8}{equity/1e6:>10.3f}{ret:>+9.2f}{SLIDE[y]:>+9.1f}"
              f"{end-equity:>+14,.0f}{end/1e6:>12.3f}")
        equity = end
    print(f"итого equity: {equity:,.0f} руб; done {time.time()-t0:.0f}s")

if __name__ == '__main__':
    main()
