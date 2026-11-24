#!/usr/bin/env python3
"""trades_2026.py — сделки Sectors (боевая конфигурация 1/30 + carry 14%) за 2026.
Round-trip таблица: Тикер,Название,Дата сигнала,Тип сигнала,Причина входа,Дата входа,
Цена входа,Размер позиции (RUB),Дата выхода,Цена выхода,Причина выхода,Дней в сделке,PnL %,PnL RUB.
Названия — ISS TQBR (SHORTNAME), fallback = тикер. Сходимость: сделки + carry ~ прирост equity.
Движок НЕ меняется.
"""
import sqlite3, csv, time
from datetime import date
from collections import defaultdict, deque
import backtest_engine as E
from sectors_floor_map import SectorsCarryFloor
from sectors_carry import CarryPortfolio

C = E.TOTAL_COST
OUT = E.OUT_DIR / 'trades_2026.csv'
COLS = ['Тикер','Название','Дата сигнала','Тип сигнала','Причина входа','Дата входа',
        'Цена входа','Размер позиции (RUB)','Дата выхода','Цена выхода','Причина выхода',
        'Дней в сделке','PnL (%)','PnL (RUB)']

class CarryTrack(CarryPortfolio):
    def __init__(self, capital, rate):
        super().__init__(capital, rate); self.carry_total = 0.0
    def mark(self, dt, prices):
        before = self.cash
        eq = super().mark(dt, prices)
        self.carry_total += before * (self.rate / 252)
        return eq

class Sectors2026(SectorsCarryFloor):
    def __init__(self, loader, mode, uni, smap, rate):
        super().__init__(loader, mode, uni, smap, rate, 30)
        self.pf = CarryTrack(E.INITIAL_CAPITAL, rate)

def load_names():
    try:
        import requests, urllib3
        urllib3.disable_warnings()
        url = 'https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities.json'
        names = {}; start = 0
        while True:
            j = requests.get(url, params={'iss.meta':'off','securities.columns':'SECID,SHORTNAME',
                                          'start':start}, verify=False, timeout=30).json()
            blk = j['securities']; cols = blk['columns']; data = blk['data']
            if not data: break
            for r in data:
                d = dict(zip(cols, r)); names[d['SECID']] = d['SHORTNAME']
            start += len(data)
            if len(data) < 100: break
        return names
    except Exception as e:
        print('names fallback:', type(e).__name__); return {}

def norm(t):
    if isinstance(t, dict):
        return (str(t.get('date') or t.get('dt')), t.get('sym') or t.get('symbol'),
                t.get('action') or t.get('act'), float(t['price']), int(t['qty']),
                t.get('reason',''))
    return (str(t[0]), t[1], t[2], float(t[3]), int(t[4]), t[5] if len(t) > 5 else '')

def main():
    t0 = time.time()
    loader = E.DataLoader(E.DB_FILE)
    l12 = sorted(s for (s,) in sqlite3.connect(E.DB_FILE)
                 .execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)"))
    uni = [s for s in l12 if loader.history(s,'A')]
    E.START_DATE = date(2026,1,1); E.END_DATE = date(2026,11,5)
    cal = [d for d in loader.calendars['A'] if '2026-01-01' <= d <= '2026-11-05']
    prev = {cal[i]: cal[i-1] for i in range(1, len(cal))}
    names = load_names()
    bt = Sectors2026(loader, 'A', uni, E.load_sectors_map(), 0.14)
    pf, _ = bt.run()
    lots = defaultdict(deque); rows = []; realized = 0.0
    for rec in pf.trades:
        d, sym, act, px, qty, reason = norm(rec)
        if act == 'BUY':
            lots[sym].append([d, px, qty, reason]); continue
        if act != 'SELL': continue
        left = qty
        while left > 0 and lots[sym]:
            lot = lots[sym][0]
            take = min(left, lot[2]); left -= take; lot[2] -= take
            basis = take * lot[1] * (1+C)
            pnl = take * (px*(1-C) - lot[1]*(1+C))
            realized += pnl
            sig = prev.get(lot[0], lot[0])
            typ = 'Замена слабого' if 'replace' in lot[3] else 'Новый кандидат'
            rows.append([sym, names.get(sym, sym), sig, typ, lot[3], lot[0],
                         round(lot[1],4), round(basis,2), d, round(px,4), reason,
                         (date.fromisoformat(d)-date.fromisoformat(lot[0])).days,
                         round(pnl/basis*100,2), round(pnl,2)])
            if lot[2] == 0: lots[sym].popleft()
    last = cal[-1]; unreal = 0.0
    for sym, ls in lots.items():
        for d0, px, q, reason in ls:
            if q <= 0: continue
            bar = loader.bar_on(sym, last); lp = bar[3] if bar else px
            basis = q*px*(1+C); pnl = q*(lp - px*(1+C)); unreal += pnl
            typ = 'Замена слабого' if 'replace' in reason else 'Новый кандидат'
            rows.append([sym, names.get(sym,sym), prev.get(d0,d0), typ, reason, d0,
                         round(px,4), round(basis,2), '', round(lp,4), 'позиция открыта',
                         (date.fromisoformat(last)-date.fromisoformat(d0)).days,
                         round(pnl/basis*100,2), round(pnl,2)])
    rows.sort(key=lambda r: (r[5], r[0]))
    with open(OUT,'w',newline='',encoding='utf-8-sig') as f:
        w = csv.writer(f); w.writerow(COLS); w.writerows(rows)
    print(','.join(COLS))
    for r in rows: print(','.join(str(x) for x in r))
    fin = pf.equity_curve[-1][1]; gain = fin - E.INITIAL_CAPITAL
    wins = sum(1 for r in rows if r[13] > 0)
    print(f"\nстрок: {len(rows)} | закрытых прибыльных: {wins}")
    print(f"realized PnL: {realized:,.0f} | открытые PnL: {unreal:,.0f} | carry: {pf.carry_total:,.0f}")
    print(f"прирост equity: {gain:,.0f} | сходимость (остаток): {gain-realized-unreal-pf.carry_total:,.0f}")
    print(f"equity: {fin:,.0f} | CSV: {OUT} | done {time.time()-t0:.0f}s")

if __name__ == '__main__':
    main()
