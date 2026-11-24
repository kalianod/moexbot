#!/usr/bin/env python3
"""official_sectors.py — официальная отраслевая карта MOEX против sectors_config.json.
Источник: ISS analytics по 8 отраслевым индексам (актуальный состав).
Пишет official_sectors.json (НОВЫЙ файл, конфиг не трогает).
Прогон 2026 на трёх картах: config / official-only / hybrid(official+config fallback).
"""
import requests, urllib3, json, sqlite3, time, copy
from datetime import date
from collections import defaultdict
import backtest_engine as E
from sectors_floor_map import SectorsCarryFloor

urllib3.disable_warnings()
IDX = {'MOEXOG':'Нефть и газ','MOEXFN':'Финансы','MOEXMM':'Металлы и добыча',
       'MOEXEU':'Электроэнергетика','MOEXTL':'Телекоммуникации','MOEXTN':'Транспорт',
       'MOEXCN':'Потребительские товары','MOEXCH':'Химия и нефтехимия'}

def fetch(idx):
    s = requests.Session(); s.verify = False
    url = f'https://iss.moex.com/iss/statistics/engines/stock/markets/index/analytics/{idx}.json'
    rows = []; start = 0
    for _ in range(10):
        j = s.get(url, params={'iss.meta':'off','limit':100,'start':start}, timeout=25).json()
        b = j.get('analytics', {}); cols = b.get('columns', []); data = b.get('data', [])
        if not data: break
        rows += [dict(zip(cols, r)) for r in data]
        if len(data) < 100: break
        start += len(data)
    if not rows: return []
    last = max(r['tradedate'] for r in rows)
    return [r for r in rows if r['tradedate'] == last]

def build_map(t2s, top_n=3):
    sec = defaultdict(list)
    for t, s in t2s.items(): sec[s].append({'Ticker': t})
    return {'sectors': {k: {'stocks': v, 'top_n': top_n} for k, v in sec.items()}}

def main():
    t0 = time.time()
    off = {}
    print('=== состав официальных индексов ===')
    for idx, name in IDX.items():
        rs = fetch(idx)
        for r in rs: off[r['ticker']] = name
        print(f"{idx:<8}{name:<26}{len(rs):>4} бумаг  дата {rs[0]['tradedate'] if rs else '—'}")
    print('всего тикеров в офиц. карте:', len(off))
    json.dump(build_map(off), open('/home/kalian/moexbot/official_sectors.json','w',encoding='utf-8'),
              ensure_ascii=False, indent=1)
    cfg = json.load(open('/home/kalian/moexbot/sectors_config.json', encoding='utf-8'))
    c2s = {}
    for name, d in cfg['sectors'].items():
        for s in d.get('stocks', []):
            c2s[(s.get('Ticker') or '').upper()] = name
    same = [t for t in off if c2s.get(t) == off[t]]
    diff = [(t, c2s[t], off[t]) for t in off if t in c2s and c2s[t] != off[t]]
    only_off = [t for t in off if t not in c2s]
    print(f"\nсовпало: {len(same)} | разошлось: {len(diff)} | есть только в офиц.: {len(only_off)}")
    print('РАСХОЖДЕНИЯ (тикер, ваш сектор -> офиц.):')
    for t, a, b in sorted(diff): print(f'  {t:<8}{a:<28}-> {b}')
    if only_off: print('только в офиц.:', ', '.join(sorted(only_off)))
    hybrid = dict(c2s); hybrid.update(off)
    maps = {'config': cfg, 'official-only': build_map(off), 'hybrid': build_map(hybrid)}
    loader = E.DataLoader(E.DB_FILE)
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    uni = [s for s in l12 if loader.history(s,'A')]
    E.START_DATE = date(2026,1,1); E.END_DATE = date(2026,11,5)
    print(f"\n{'карта':<16}{'ret%':>9}{'MDD%':>8}{'inv%':>7}{'сделок':>8}")
    for name, sm in maps.items():
        bt = SectorsCarryFloor(loader, 'A', uni, sm, 0.14, 30)
        pf, _ = bt.run()
        vals = [v for _, v in pf.equity_curve]
        peak = E.INITIAL_CAPITAL; m = 0.0
        for v in vals:
            peak = max(peak, v); m = max(m, (peak-v)/peak*100)
        ret = (vals[-1]/E.INITIAL_CAPITAL-1)*100
        print(f"{name:<16}{ret:>+9.2f}{m:>8.2f}{pf.avg_inv():>7.1f}{len(pf.trades):>8}")
    print(f'done {time.time()-t0:.0f}s')

if __name__ == '__main__':
    main()
