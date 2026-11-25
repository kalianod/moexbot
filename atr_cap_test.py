#!/usr/bin/env python3
"""atr_cap_test.py — потолок ATR% как ФИЛЬТР ВХОДА.
Идея: не покупать бумаги с аномальной волатильностью (ATR/цена выше порога).
LSRG на 24.11 имела ATR 9.76% — порог 6% отсёк бы её без всяких новостей.
Риск: моментум любит волатильные бумаги, они же лидеры; фильтр может срезать прибыль.
Фильтр только на вход: держимые позиции остаются видимыми для выходов и ротации.
Контроль cap=None обязан повторить engine из logic_compare (+186.8%, 15.4%/год, MDD 10.63).
"""
import json, sqlite3, time
from datetime import date
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor

class AtrCap(SectorsCarryFloor):
    def __init__(self, loader, mode, uni, smap, rate, cap):
        super().__init__(loader, mode, uni, smap, rate, 30)
        self.atr_cap = cap
        self.n_excl = 0
    def _do_rebalance(self, dt, snaps, bench6):
        if self.atr_cap is None:
            return super()._do_rebalance(dt, snaps, bench6)
        held = set(self.pf.positions)
        f = {}
        for k, v in snaps.items():
            if k in held:
                f[k] = v; continue          # держимые не трогаем: выходы и ротация работают
            px = v.get('price') or 0
            at = v.get('atr') or 0
            if px > 0 and at / px * 100 <= self.atr_cap:
                f[k] = v
            else:
                self.n_excl += 1
        return super()._do_rebalance(dt, f, bench6)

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
    caps = [None, 6.0, 8.0, 10.0]
    res = {c: [] for c in caps}; mdds = {c: [] for c in caps}
    print(f"{'окно':<8}{'cap%':>6}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'отсечено':>9}{'альфа':>9}")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for cap in caps:
            st = AtrCap(loader, 'A', uni, smap, CARRY[y], cap)
            pf, _ = st.run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            res[cap].append((label, ret)); mdds[cap].append(m)
            cs = 'нет' if cap is None else f'{cap:.0f}'
            print(f"{label:<8}{cs:>6}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{st.n_excl:>9}{ret-iR:>+9.2f}")
    print(f"\n{'cap%':>6}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for cap in caps:
        p=1.0; q=1.0; neg=0
        for label, r in res[cap]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        cs = 'нет' if cap is None else f'{cap:.0f}'
        print(f"{cs:>6}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdds[cap]):>10.2f}{neg:>11}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
