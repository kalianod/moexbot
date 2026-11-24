#!/usr/bin/env python3
"""holdout_2022.py — holdout-тест реплики «Только Лидеры» на 2022 (futoi.db).
Использует вариант B (якоря = начала месяцев), slots = N/3, carry = 14%.
Запускает с июля 2022 (первый валидный сигнал) по декабрь 2022.
"""
import sqlite3, math, time
from bisect import bisect_right
from datetime import date
from collections import defaultdict
from pathlib import Path

FUTOI_DB = Path('/home/kalian/moexbot/futoi.db')
BACKTEST_DB = Path('/home/kalian/moexbot/backtest_2026.db')
INITIAL_CAPITAL = 1_000_000.0
CARRY = 0.14
TOTAL_COST = 0.0015  # 0.05% комиссия + 0.1% slippage

def minus_months(d, m):
    y, mo = d.year, d.month - m
    while mo <= 0: mo += 12; y -= 1
    return date(y, mo, min(d.day, 28))

def load_futoi_data(universe):
    """Загружает OHLC из futoi.db для заданной вселенной."""
    con = sqlite3.connect(FUTOI_DB)
    cur = con.execute("""
        SELECT secid, tradedate, open, high, low, close 
        FROM volume_analyze_daily 
        WHERE secid IN ({}) ORDER BY secid, tradedate
    """.format(','.join('?' * len(universe))), universe)
    data = defaultdict(list)
    for secid, dt, o, h, l, c in cur.fetchall():
        data[secid].append((dt, o, h, l, c))
    con.close()
    return data

def get_level12_universe():
    """Возвращает level12 тикеры из backtest_2026.db."""
    con = sqlite3.connect(BACKTEST_DB)
    cur = con.execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)")
    l12 = [s for (s,) in cur.fetchall()]
    con.close()
    return l12

class LeadersHoldout:
    def __init__(self, data, uni, slots_override=None):
        self.data = data
        self.uni = uni
        self.h = {s: data[s] for s in uni if s in data}
        self.slots = slots_override if slots_override else max(1, math.ceil(len(self.h)/3))
        self.cash = INITIAL_CAPITAL
        self.pos = {}
        self.eq_curve = []
        self.trades = []
        self.holdings = []

    def mom(self, s, sig):
        """Моментум: close(e−1) / close(e−9) − 1, где e = начало месяца."""
        bars = self.h[s]
        dates = [b[0] for b in bars]
        closes = [b[4] for b in bars]
        m0 = date(sig.year, sig.month, 1)
        i1 = bisect_right(dates, m0.isoformat()) - 1
        i9 = bisect_right(dates, minus_months(m0, 8).isoformat()) - 1
        if i9 < 0 or i1 <= i9:
            return None
        return closes[i1] / closes[i9] - 1

    def signal(self, sig):
        sc = []
        for s in self.h:
            m = self.mom(s, sig)
            if m is not None and m > 0:
                sc.append((m, s))
        sc.sort(reverse=True)
        return [s for _, s in sc[:self.slots]]

    def equity(self, d):
        eq = self.cash
        for s, q in self.pos.items():
            bars = self.h[s]
            dates = [b[0] for b in bars]
            i = bisect_right(dates, d.isoformat()) - 1  # FIX: d is date, dates are strings
            if i >= 0:
                eq += q * bars[i][4]
        return eq

    def bar_on(self, s, d):
        """Возвращает (open, high, low, close) для даты d."""
        bars = self.h.get(s, [])
        dates = [b[0] for b in bars]
        i = bisect_right(dates, d) - 1
        if i >= 0:
            return bars[i][1:]
        return None

    def run(self, start_date, end_date):
        # Строим календарь из данных
        all_dates = set()
        for s in self.h:
            for b in self.h[s]:
                dt = date.fromisoformat(b[0])
                if start_date <= dt <= end_date:
                    all_dates.add(dt)
        cal = sorted(all_dates)
        
        # Группировка по месяцам
        months = defaultdict(list)
        for d in cal:
            months[d.strftime('%Y-%m')].append(d)
        mk = sorted(months.keys())
        last_of = {m: months[m][-1] for m in mk}
        
        # Маппинг: exec_date → signal_date
        exec_map = {}
        for i in range(len(mk) - 1):
            exec_date = months[mk[i+1]][0]
            signal_date = last_of[mk[i]]
            exec_map[exec_date] = signal_date
        
        w = 1.0 / self.slots
        
        for d in cal:
            if d in exec_map:
                target = self.signal(exec_map[d])
                # Продаём выходящих
                for s in list(self.pos):
                    if s not in target:
                        bar = self.bar_on(s, d.isoformat())
                        if bar:
                            self.cash += self.pos[s] * bar[0] * (1 - TOTAL_COST)
                            self.trades.append((d.isoformat(), s, 'SELL', bar[0], self.pos[s]))
                            del self.pos[s]
                # Покупка входящих
                eq = self.equity(d)
                for s in target:
                    if s in self.pos:
                        continue
                    bar = self.bar_on(s, d.isoformat())
                    if not bar:
                        continue
                    px = bar[0] * (1 + TOTAL_COST)
                    qty = int(eq * w / px)
                    if qty > 0 and qty * px <= self.cash:
                        self.cash -= qty * px
                        self.pos[s] = qty
                        self.trades.append((d.isoformat(), s, 'BUY', bar[0], qty))
            
            # Начисление carry
            self.cash *= (1 + CARRY / 252)
            
            # Запись equity
            eq = self.equity(d)
            self.eq_curve.append((d.isoformat(), eq))
            
            # Holdings на конец месяца
            if d in last_of.values():
                self.holdings.append((d.strftime('%Y-%m'), sorted(self.pos)))

def main():
    t0 = time.time()
    print("=== Holdout-тест на 2022 ===")
    
    # Загрузка вселенной
    l12 = get_level12_universe()
    print(f"level12 тикеров: {len(l12)}")
    
    # Загрузка данных
    data = load_futoi_data(l12)
    print(f"Тикеров с данными: {len(data)}")
    
    # Фильтрация: только тикеры с данными с 2021-09-01 (для 9-мес lookback)
    valid = []
    for s in data:
        dates = [date.fromisoformat(b[0]) for b in data[s]]
        if min(dates) <= date(2021, 9, 30):
            valid.append(s)
    print(f"Тикеров с valid lookback (до 2021-09): {len(valid)}")
    
    # Запуск holdout: июль 2022 — декабрь 2022
    start = date(2022, 7, 1)
    end = date(2022, 12, 31)
    
    L = LeadersHoldout(data, valid, slots_override=None)
    L.run(start, end)
    
    # Результаты
    vals = [v for _, v in L.eq_curve]
    peak = INITIAL_CAPITAL
    mdd = 0.0
    for v in vals:
        peak = max(peak, v)
        mdd = max(mdd, (peak - v) / peak * 100)
    ret = (vals[-1] / INITIAL_CAPITAL - 1) * 100
    
    print(f"\n=== Результаты 2022 H2 ===")
    print(f"ret: {ret:+.2f}%")
    print(f"MDD: {mdd:.2f}%")
    print(f"trades: {len(L.trades)}")
    print(f"final equity: {vals[-1]:,.0f}")
    
    # Holdings по месяцам
    print(f"\n=== Holdings по месяцам ===")
    for m, hs in L.holdings:
        print(f"{m} ({len(hs)}): {', '.join(hs) if hs else '—'}")
    
    # PnL по тикерам
    by_ticker = defaultdict(lambda: {'buys': [], 'sells': []})
    for d, s, act, px, qty in L.trades:
        by_ticker[s][act.lower() + 's'].append((d, px, qty))
    
    pnl_by_ticker = []
    for s, data in by_ticker.items():
        if not data['sells']:
            continue
        total_pnl = 0
        for sell_d, sell_px, sell_qty in data['sells']:
            for i, (buy_d, buy_px, buy_qty) in enumerate(data['buys']):
                if buy_d <= sell_d and buy_qty > 0:
                    matched = min(buy_qty, sell_qty)
                    pnl = (sell_px - buy_px) * matched * (1 - 2 * TOTAL_COST)
                    total_pnl += pnl
                    data['buys'][i] = (buy_d, buy_px, buy_qty - matched)
                    break
        pnl_by_ticker.append((s, total_pnl))
    
    pnl_by_ticker.sort(key=lambda x: x[1], reverse=True)
    
    print(f"\n=== PnL по тикерам (top 5 и bottom 5) ===")
    print("Top 5:")
    for s, pnl in pnl_by_ticker[:5]:
        print(f"  {s:8} {pnl:>+10,.0f} руб")
    print("Bottom 5:")
    for s, pnl in pnl_by_ticker[-5:]:
        print(f"  {s:8} {pnl:>+10,.0f} руб")
    
    # Сравнение с 2026
    print(f"\n=== Сравнение с 2026 ===")
    print(f"2022 H2: ret={ret:+.2f}%, MDD={mdd:.2f}%")
    print(f"2026:    ret=-11.83%, MDD=24.64% (level12_thr0)")
    
    print(f"\ndone {time.time()-t0:.1f}s")

if __name__ == '__main__':
    main()
