#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Flip-бэктест: 1 контракт по обычному юрику, закрытие на противоположном сигнале.
Только чтение БД. Сохраняет сделки в trubin_flip_trades (UPSERT), печатает сводку."""
import argparse, sqlite3
from pathlib import Path
from datetime import datetime
import pandas as pd, numpy as np

DB = Path(__file__).resolve().parent / 'futoi.db'
COMMISSION = 1.0   # брокер, рублей за контракт на сторону (сборы MOEX в v1 не учтены)

DDL = """CREATE TABLE IF NOT EXISTS trubin_flip_trades(
 symbol TEXT, entered_at TEXT, exited_at TEXT, side TEXT,
 entry_px REAL, exit_px REAL, pnl_pts REAL, pnl_rub REAL,
 commission REAL, bars_held INTEGER, exit_side TEXT,
 computed_at TEXT,
 UNIQUE(symbol, entered_at))"""

def run(syms, a, b, com, dry):
    con = sqlite3.connect(DB); con.executescript(DDL); con.commit()
    wf = pd.read_sql_query("""SELECT symbol,bar_ts,side,flag FROM trubin_whale_flow
        WHERE symbol IN ({}) AND tradedate BETWEEN ? AND ? AND flag=1
        AND side IN ('yur_long','yur_short')""".format(','.join('?'*len(syms))),
        con, params=[*syms, a, b]).sort_values(['symbol','bar_ts']).reset_index(drop=True)
    if wf.empty: print('Флагов обычных юриков в диапазоне нет'); return
    print(f'=== ФЛАГОВ В ДИАПАЗОНЕ: {len(wf)} ===')
    all_trades = []
    for sym, g in wf.groupby('symbol'):
        g = g.sort_values('bar_ts').reset_index(drop=True)
        # позиция: всегда в рынке по последнему сигналу
        # смена позиции = смена стороны сигнала
        cur = None; trades = []
        for i, r in enumerate(g.itertuples(index=False)):
            side = 'long' if r.side == 'yur_long' else 'short'
            if cur is None:
                cur = dict(entered_at=r.bar_ts, side=side)
            elif side != cur['side']:
                cur['exited_at'] = r.bar_ts
                cur['exit_side'] = r.side
                trades.append(cur)
                cur = dict(entered_at=r.bar_ts, side=side)
        # последний открытый — помечаем как открытый до конца
        if cur is not None:
            cur['exited_at'] = None; cur['exit_side'] = 'OPEN'; trades.append(cur)
        # склеиваем с ценами
        bars = pd.read_sql_query("""SELECT begin,open FROM candles_cache
            WHERE symbol=? AND period='5min' AND begin>=? AND begin<=?""",
            con, params=[sym, g.bar_ts.iloc[0], g.bar_ts.iloc[-1]])
        bars = bars.set_index('begin')['open']
        for t in trades:
            entry = bars.get(t['entered_at'])
            exit_px = bars.get(t['exited_at']) if t['exited_at'] else None
            if entry is None or exit_px is None:
                t['pnl_pts'] = t['pnl_rub'] = t['bars_held'] = None; continue
            d = 1 if t['side'] == 'long' else -1
            t['entry_px'] = float(entry); t['exit_px'] = float(exit_px)
            t['pnl_pts'] = float(d * (exit_px - entry))
            t['pnl_rub'] = float(t['pnl_pts'] - 2 * com)
            # бары между входом и выходом
            t['bars_held'] = int(bars.index.get_loc(t['exited_at']) - bars.index.get_loc(t['entered_at'])) if t['exited_at'] in bars.index else None
        df = pd.DataFrame(trades)
        df.insert(0, 'symbol', sym)
        all_trades.append(df)
        # эквити-кривая (по закрытым)
        closed = df.dropna(subset=['pnl_pts'])
        eq = closed['pnl_pts'].cumsum()
        dd = (eq.cummax() - eq).max()
        wr = (closed.pnl_pts > 0).mean() * 100 if len(closed) else 0
        print(f'\n=== {sym} ===')
        print(f'  сделок: {len(closed)} закрытых, {int((df.exit_side=="OPEN").sum())} открытых')
        print(f'  winrate: {wr:.1f}%')
        print(f'  средний P&L: {closed.pnl_pts.mean():.1f} п. ({closed.pnl_rub.mean():.1f} ₽ после комиссий)')
        print(f'  сумма P&L: {closed.pnl_pts.sum():.1f} п. / {closed.pnl_rub.sum():.1f} ₽ (комиссия {2*com:.0f} ₽/сделка)')
        print(f'  макс. просадка: {dd:.1f} п.')
        print(f'  среднее удержание: {closed.bars_held.mean():.0f} баров = {closed.bars_held.mean()*5/60:.1f} ч')
        print('  --- последние 6 сделок ---')
        print(closed[['entered_at','side','entry_px','exit_px','pnl_pts','pnl_rub','bars_held']].tail(6).to_string(index=False))
    all_t = pd.concat(all_trades, ignore_index=True)
    if dry: print('\nDRY-RUN: запись не выполнялась'); return
    now = datetime.now().isoformat(timespec='seconds')
    rows = []
    for r in all_t.itertuples(index=False):
        rows.append((r.symbol, r.entered_at, r.exited_at, r.side, r.entry_px, r.exit_px,
                     r.pnl_pts, r.pnl_rub, com*2, r.bars_held, r.exit_side, now))
    con.executemany("""INSERT INTO trubin_flip_trades(symbol,entered_at,exited_at,side,entry_px,exit_px,
        pnl_pts,pnl_rub,commission,bars_held,exit_side,computed_at)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol,entered_at) DO UPDATE SET
        exited_at=excluded.exited_at,exit_side=excluded.exit_side,
        pnl_pts=excluded.pnl_pts,pnl_rub=excluded.pnl_rub,commission=excluded.commission,
        bars_held=excluded.bars_held,computed_at=excluded.computed_at""", rows)
    con.commit()
    print(f'\nЗаписано в trubin_flip_trades: {len(rows)} строк')
    con.close()

if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbols', nargs='+', default=['CRZ6','SiZ6'])
    ap.add_argument('--from', dest='a', default='2026-06-27')
    ap.add_argument('--to', dest='b', default='2026-12-11')
    ap.add_argument('--commission', type=float, default=COMMISSION, help='рублей за контракт в одну сторону')
    ap.add_argument('--dry-run', action='store_true')
    A = ap.parse_args()
    run(A.symbols, A.a, A.b, A.commission, A.dry_run)
