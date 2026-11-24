#!/usr/bin/env python3
"""sector_maps_5y.py — три sector-карты на 5 окнах: config / official-only / hybrid.
config    — sectors_config.json как есть (контроль: обязан повторить известные цифры).
official  — только биржевые отрасли (official_sectors.json), top_n=3.
hybrid    — копия config с переносом тикеров по биржевой карте; top_n и Echelon сохранены.
Сайзинг 1/30 + carry во всех вариантах. Движок и конфиг НЕ изменяются.
"""
import json, copy, sqlite3, time
from datetime import date
import backtest_engine as E
from year_matrix import Loader, bench, CARRY
from sectors_floor_map import SectorsCarryFloor

BASE = {'2022H2': 5.69, '2023': 78.60, '2024': 12.47, '2025': 22.47, '2026': 9.35}

def t2s_of(m):
    out = {}
    for name, d in m.get('sectors', {}).items():
        for s in d.get('stocks', []):
            out[(s.get('Ticker') or '').upper()] = name
    return out

def make_hybrid(cfg, off):
    h = copy.deepcopy(cfg)
    loc = {}
    for name, d in h['sectors'].items():
        for s in d.get('stocks', []):
            loc[(s.get('Ticker') or '').upper()] = (name, s)
    moved = 0
    for t, new in off.items():
        if t in loc:
            old, sd = loc[t]
            if old == new: continue
            h['sectors'][old]['stocks'] = [x for x in h['sectors'][old]['stocks']
                                           if (x.get('Ticker') or '').upper() != t]
            h['sectors'].setdefault(new, {'stocks': [], 'top_n': 3})['stocks'].append(sd)
            loc[t] = (new, sd); moved += 1
        else:
            h['sectors'].setdefault(new, {'stocks': [], 'top_n': 3})['stocks'].append({'Ticker': t})
    print('hybrid: перенесено тикеров:', moved)
    return h

def main():
    t0 = time.time()
    cfg = json.load(open('/home/kalian/moexbot/sectors_config.json', encoding='utf-8'))
    offm = json.load(open('/home/kalian/moexbot/official_sectors.json', encoding='utf-8'))
    off = t2s_of(offm)
    print('config top_n по секторам:',
          {k: v.get('top_n', 3) for k, v in cfg['sectors'].items()})
    maps = {'config': cfg, 'official': offm, 'hybrid': make_hybrid(cfg, off)}
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    windows = [('2022H2','2022-07-01','2022-12-31','futoi',2022),
               ('2023','2023-01-01','2023-12-31','futoi',2023),
               ('2024','2024-01-01','2024-12-31','futoi',2024),
               ('2025','2025-01-01','2025-12-31','futoi',2025),
               ('2026','2026-01-01','2026-11-05','bt',2026)]
    res = {k: [] for k in maps}; mdd = {k: [] for k in maps}
    print(f"\n{'окно':<8}{'карта':<10}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}{'альфа':>9}  контроль")
    for label, d0, d1, src, y in windows:
        loader = Loader('/home/kalian/moexbot/futoi.db','2021-09-01',d1) if src=='futoi' \
                 else E.DataLoader(E.DB_FILE)
        uni = [s for s in l12 if loader.history(s,'A')]
        E.START_DATE = date.fromisoformat(d0); E.END_DATE = date.fromisoformat(d1)
        iR, _ = bench(loader, d0, d1, 'IMOEX2')
        for name, sm in maps.items():
            pf, _ = SectorsCarryFloor(loader, 'A', uni, sm, CARRY[y], 30).run()
            vals = [v for _, v in pf.equity_curve]
            peak = E.INITIAL_CAPITAL; m = 0.0
            for v in vals:
                peak = max(peak, v); m = max(m, (peak-v)/peak*100)
            ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
            res[name].append((label, ret)); mdd[name].append(m)
            ctrl = ''
            if name == 'config':
                ctrl = 'OK' if abs(ret-BASE[label]) < 0.05 else f'MISMATCH exp {BASE[label]:+.2f}'
            print(f"{label:<8}{name:<10}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}"
                  f"{len(pf.trades):>8}{ret-iR:>+9.2f}  {ctrl}")
    print(f"\n{'карта':<10}{'компаунд%':>12}{'без2023%':>11}{'%/год':>9}{'maxMDD%':>10}{'минус-лет':>11}")
    for name in maps:
        p = 1.0; q = 1.0; neg = 0
        for label, r in res[name]:
            p *= (1+r/100)
            if label != '2023': q *= (1+r/100)
            if r < 0: neg += 1
        print(f"{name:<10}{(p-1)*100:>+12.1f}{(q-1)*100:>+11.1f}"
              f"{(q**(1/3.35)-1)*100:>9.1f}{max(mdd[name]):>10.2f}{neg:>11}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
