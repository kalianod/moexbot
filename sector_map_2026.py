#!/usr/bin/env python3
"""sector_map_2026.py — сектора бумаг из сделок 2026 + распределение PnL по секторам.
Источник секторов: sectors_config.json (тот же файл, что читает движок).
Только чтение, ничего не меняет.
"""
import csv, json
from collections import defaultdict
import backtest_engine as E

cfg = json.load(open('/home/kalian/moexbot/sectors_config.json', encoding='utf-8'))
sec_of = {}; ech_of = {}
for name, d in cfg['sectors'].items():
    for s in d.get('stocks', []):
        t = (s.get('Ticker') or '').upper()
        sec_of[t] = name; ech_of[t] = s.get('Echelon')
print('секторов в конфиге:', len(cfg['sectors']))
for name, d in cfg['sectors'].items():
    print(f"  {name}: {len(d.get('stocks', []))} бумаг")

rows = list(csv.DictReader(open(E.OUT_DIR / 'trades_2026_named.csv', encoding='utf-8-sig')))
tickers = sorted({r['Тикер'] for r in rows})
print(f"\nтикеров в сделках 2026: {len(tickers)}")
print(f"{'Тикер':<8}{'Название':<28}{'Сектор':<24}{'Эшелон'}")
missing = []
for t in tickers:
    nm = next(r['Название'] for r in rows if r['Тикер'] == t)
    s = sec_of.get(t)
    if s is None: missing.append(t)
    print(f"{t:<8}{nm:<28}{str(s):<24}{ech_of.get(t)}")
if missing:
    print('НЕТ в конфиге:', ', '.join(missing))

agg = defaultdict(lambda: [0, 0.0, 0.0])
for r in rows:
    s = sec_of.get(r['Тикер'], 'НЕ В КОНФИГЕ')
    agg[s][0] += 1
    agg[s][1] += float(r['PnL (RUB)'])
    agg[s][2] += float(r['Размер позиции (RUB)'])
print(f"\n{'Сектор':<26}{'сделок':>8}{'объём входов ₽':>16}{'PnL ₽':>12}")
for s, (n, pnl, vol) in sorted(agg.items(), key=lambda x: x[1][1]):
    print(f"{s:<26}{n:>8}{vol:>16,.0f}{pnl:>+12,.0f}")
print(f"\nвсего сделок: {len(rows)} | суммарный PnL: {sum(v[1] for v in agg.values()):+,.0f}")
