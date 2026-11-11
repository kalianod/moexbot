#!/usr/bin/env python3
"""analyze_all.py — подробный анализ результатов бэктеста.
Без matplotlib. Только ASCII + CSV.
Читает: backtest_results/*.csv
Пишет:  backtest_results/summary_final.csv, *_tickers_by_month.csv, *_hold_days.csv, *_pnl_by_ticker.csv
Не перезаписывает summary_all.csv и trades-файлы.
"""
import csv
from pathlib import Path
from collections import defaultdict
from datetime import date
import numpy as np

BASE = Path(__file__).resolve().parent
R = BASE / 'backtest_results'

def load_csv(name):
    p = R / name
    if not p.exists(): return []
    with open(p, 'r', encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))

def ascii_bar(val, mx, width=30):
    if mx <= 0: return ''
    return ('#' if val >= 0 else '-') * int(abs(val) / mx * width)

def summary_final():
    """Пересобрать сводку по 8 прогонам из актуальных CSV."""
    print("\n" + "="*78)
    print("СВОДКА 8 ПРОГОНОВ (2026-01-01 … 2026-11-05)")
    print("="*78)
    tags = [
        ('C1_A_level12', 'C1', 'A', 'level12'),
        ('C1_A_all',     'C1', 'A', 'all'),
        ('C1_B_level12', 'C1', 'B', 'level12'),
        ('C1_B_all',     'C1', 'B', 'all'),
        ('Sectors_A_level12', 'Sectors', 'A', 'level12'),
        ('Sectors_A_all',     'Sectors', 'A', 'all'),
        ('Sectors_B_level12', 'Sectors', 'B', 'level12'),
        ('Sectors_B_all',     'Sectors', 'B', 'all'),
    ]
    rows = []
    for tag, strat, mode, uni in tags:
        m = load_csv(f'{tag}_monthly.csv')
        tr = load_csv(f'{tag}_trades.csv')
        if not m: continue
        eq_first = float(m[0]['equity_first'])
        eq_last = float(m[-1]['equity_last'])
        ret = (eq_last/eq_first - 1)*100
        mdd = max(float(x['max_dd_pct']) for x in m)
        eqs = [float(x['equity_last']) for x in m]
        # простая оценка sharpe по месячным returns
        mrets = [float(x['ret_pct'])/100 for x in m]
        mean_m = np.mean(mrets); std_m = np.std(mrets) if len(mrets)>1 else 0
        sharpe = mean_m/std_m*np.sqrt(12) if std_m > 0 else 0
        sells = [t for t in tr if t['action'] == 'SELL']
        wins = 0
        for s in sells:
            try:
                if float(s['profit_pct']) > 0: wins += 1
            except: pass
        wr = wins/len(sells)*100 if sells else 0
        weekend = sum(1 for t in tr if date.fromisoformat(t['date']).weekday() >= 5)
        rows.append(dict(tag=tag, strategy=strat, mode=mode, universe=uni,
                          ret_pct=ret, mdd_pct=mdd, sharpe=sharpe,
                          n_trades=len(tr), win_rate_pct=wr,
                          n_weekend_trades=weekend,
                          final_equity=eq_last))
    print(f"{'tag':<22} {'ret%':>8} {'mdd%':>7} {'sharpe':>7} {'trades':>7} {'wr%':>6} {'weekend':>8}")
    print("-"*78)
    for r in rows:
        print(f"{r['tag']:<22} {r['ret_pct']:>+7.2f} {r['mdd_pct']:>7.2f} "
              f"{r['sharpe']:>7.2f} {r['n_trades']:>7} {r['win_rate_pct']:>6.1f} "
              f"{r['n_weekend_trades']:>8}")
    with open(R / 'summary_final.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader(); w.writerows(rows)
    print(f"\nСохранено: summary_final.csv")

def tickers_by_month(tag):
    """На конец каждого месяца — какие тикеры активны."""
    trades = load_csv(f'{tag}_trades.csv')
    if not trades: return
    # активные позиции = BUY - SELL (по тикеру)
    active = defaultdict(int)  # sym -> qty
    events_by_month = defaultdict(list)  # month -> [(date, sym, action)]
    for t in trades:
        events_by_month[t['date'][:7]].append(t)
    months = sorted(events_by_month.keys())
    print(f"\n=== {tag}: тикеры в портфеле по месяцам ===")
    rows = []
    for m in months:
        for t in events_by_month[m]:
            if t['action'] == 'BUY':
                active[t['symbol']] += 1
            elif t['action'] == 'SELL':
                active[t['symbol']] -= 1
                if active[t['symbol']] <= 0:
                    del active[t['symbol']]
        tickers = sorted(active.keys())
        print(f"  {m}  ({len(tickers):>2}): {', '.join(tickers) if tickers else '—'}")
        rows.append(dict(month=m, n_tickers=len(tickers), tickers=';'.join(tickers)))
    with open(R / f'{tag}_tickers_by_month.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=['month','n_tickers','tickers'])
        w.writeheader(); w.writerows(rows)

def hold_days(tag):
    """Сколько дней держалась каждая закрытая позиция."""
    trades = load_csv(f'{tag}_trades.csv')
    if not trades: return
    by_sym = defaultdict(list)  # sym -> [(entry_date, exit_date, pnl)]
    for t in trades:
        if t['action'] == 'BUY':
            by_sym[t['symbol']].append({'entry': t['date'], 'exit': None, 'pnl': None})
        elif t['action'] == 'SELL':
            # закрытие ближайшего открытого
            for p in reversed(by_sym[t['symbol']]):
                if p['exit'] is None:
                    p['exit'] = t['date']
                    p['pnl'] = float(t['profit_pct']) if t['profit_pct'] else 0
                    break
    rows = []
    for sym, pos in by_sym.items():
        closed = [p for p in pos if p['exit']]
        if not closed: continue
        days = [(date.fromisoformat(p['exit']) - date.fromisoformat(p['entry'])).days for p in closed]
        pnls = [p['pnl'] for p in closed]
        rows.append(dict(sym=sym, n_trades=len(closed),
                          avg_days=round(np.mean(days),1),
                          median_days=int(np.median(days)),
                          max_days=max(days),
                          sum_pnl=round(sum(pnls),2)))
    rows.sort(key=lambda r: r['sum_pnl'], reverse=True)
    print(f"\n=== {tag}: дни удержания и суммарный PnL по тикерам ===")
    print(f"  {'ticker':<7} {'N':>3} {'avg_d':>6} {'med_d':>6} {'max_d':>6} {'sumPnl%':>9}")
    for r in rows:
        print(f"  {r['sym']:<7} {r['n_trades']:>3} {r['avg_days']:>6} {r['median_days']:>6} "
              f"{r['max_days']:>6} {r['sum_pnl']:>+9.2f}")
    with open(R / f'{tag}_hold_days.csv', 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=['sym','n_trades','avg_days','median_days','max_days','sum_pnl'])
        w.writeheader(); w.writerows(rows)

    # Суммарный PnL по тикерам — ASCII
    print(f"\n=== {tag}: кумулятивный PnL по тикерам (top +5 / bottom -5) ===")
    mx = max(abs(r['sum_pnl']) for r in rows) or 1
    for r in rows[:5]:
        print(f"  {r['sym']:<7} {r['sum_pnl']:>+8.2f}%  {ascii_bar(r['sum_pnl'], mx)}")
    print("  ...")
    for r in rows[-5:]:
        print(f"  {r['sym']:<7} {r['sum_pnl']:>+8.2f}%  {ascii_bar(r['sum_pnl'], mx)}")

def main():
    summary_final()
    for tag in ['C1_A_level12', 'Sectors_A_level12']:
        print("\n" + "="*78)
        print(f"ДЕТАЛЬНЫЙ АНАЛИЗ: {tag}")
        print("="*78)
        tickers_by_month(tag)
        hold_days(tag)

if __name__ == '__main__':
    main()
