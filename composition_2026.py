#!/usr/bin/env python3
"""composition_2026.py — состав портфеля по дням (100% стек) для окна 2026.
Holdings строятся из pf.trades (FIFO-количество), цены — закрытие дня из загрузчика.
Кэш = equity - сумма рыночной стоимости позиций. Не зависит от структуры positions.
Выход: composition_2026.csv + печать срезов + проверка наличия matplotlib.
"""
import json, sqlite3, csv
from datetime import date
from collections import defaultdict
import backtest_engine as E
from year_matrix import CARRY
from sectors_floor_map import SectorsCarryFloor

def main():
    smap = json.load(open('/home/kalian/moexbot/sectors_config_hybrid.json', encoding='utf-8'))
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    loader = E.DataLoader(E.DB_FILE)
    uni = [s for s in l12 if loader.history(s, 'A')]
    E.START_DATE = date(2026,1,1); E.END_DATE = date(2026,11,5)
    pf, _ = SectorsCarryFloor(loader, 'A', uni, smap, CARRY[2026], 30).run()

    trades = sorted(pf.trades, key=lambda t: E.d2s(t['date']))
    qty = defaultdict(int); ti = 0
    rows = []; raw = []
    for dt, eq in pf.equity_curve:
        while ti < len(trades) and E.d2s(trades[ti]['date']) <= E.d2s(dt):
            t = trades[ti]
            q = int(t['qty'])
            qty[t['symbol']] += q if t['action'] == 'BUY' else -q
            if qty[t['symbol']] <= 0: qty.pop(t['symbol'], None)
            ti += 1
        mv = {}
        for sym, q in qty.items():
            h = loader.history(sym, 'A')
            if h is None: continue
            ds, o, hi, lo, c = h
            idx = None
            for i, d in enumerate(ds):
                if d > dt: break
                idx = i
            if idx is None: continue
            mv[sym] = q * c[idx]
        invested = sum(mv.values())
        cash = max(eq - invested, 0.0)
        raw.append((dt, eq, mv, cash))
        rows.append(dict(date=dt, equity=eq, cash_w=cash/eq*100,
                         **{s: v/eq*100 for s, v in mv.items()}))

    # топ-12 по среднему весу, остальные в «прочие»
    mean_w = defaultdict(float)
    for r in rows:
        for k, v in r.items():
            if k not in ('date','equity','cash_w'): mean_w[k] += v/len(rows)
    top = [s for s, _ in sorted(mean_w.items(), key=lambda x: -x[1])[:12]]
    cols = ['date','cash_w'] + top + ['other_w']
    out = []
    for r in rows:
        o = {'date': r['date'], 'cash_w': round(r['cash_w'],2)}
        oth = 0.0
        for k, v in r.items():
            if k in ('date','equity','cash_w'): continue
            if k in top: o[k] = round(v,2)
            else: oth += v
        o['other_w'] = round(oth,2)
        out.append(o)
    # полный CSV: все бумаги; группировку делает график (топ-N выбирается там)
    allsyms = sorted({k for r in rows for k in r if k not in ('date','equity','cash_w')})
    pfull = '/home/kalian/moexbot/composition_2026_full.csv'
    with open(pfull,'w',newline='',encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=['date','cash_w']+allsyms); w.writeheader()
        for r in rows:
            w.writerow({'date': r['date'], 'cash_w': round(r['cash_w'],3),
                        **{s: round(r.get(s,0),3) for s in allsyms}})
    print(f'ПОЛНЫЙ CSV: {pfull} | бумаг {len(allsyms)}')
    path = '/home/kalian/moexbot/composition_2026.csv'
    with open(path,'w',newline='',encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=cols); w.writeheader()
        for o in out: w.writerow({c: o.get(c,0) for c in cols})
    print(f'ЗАПИСАНО: {path} | дней {len(out)} | столбцов {len(cols)}')
    print('топ-12 по среднему весу:', ', '.join(f'{s} {mean_w[s]:.1f}%' for s in top))
    print(f"\n{'дата':<12}{'кэш%':>7}{'прочие%':>8}  состав (топ-12, вес>0.5%)")
    for o in out[::max(1,len(out)//12)]:
        parts = ', '.join(f"{s} {o[s]:.1f}" for s in top if o.get(s,0) > 0.5)
        print(f"{o['date']:<12}{o['cash_w']:>7.1f}{o['other_w']:>8.1f}  {parts}")
    try:
        import matplotlib
        print('\nmatplotlib ДОСТУПЕН', matplotlib.__version__)
    except ImportError:
        print('\nmatplotlib НЕ установлен')
    try:
        import plotly
        print('plotly ДОСТУПЕН', plotly.__version__)
    except ImportError:
        print('plotly НЕ установлен')

if __name__ == '__main__':
    main()
