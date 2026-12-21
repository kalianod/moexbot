#!/usr/bin/env python3
"""[NEW causal] Пересчёт флага юриков БЕЗ заглядывания вперёд.

Оригинал ставил порог объёма v_min_y как перцентиль по ВСЕЙ истории символа,
поэтому в момент события использовалось будущее. Здесь порог — расширяющийся
перцентиль только по прошлым барам (shift 1, min_periods=MIN_BASE). Всё остальное
(dom, diff внутри суток, ts = dt-5min) повторяет оригинал один в один.
Пишет в новую таблицу trubin_whale_flow_causal, оригинал не трогает.
"""
import sqlite3
import numpy as np, pandas as pd
import compute_trubin_daily as ctd
from backtest_yur_seq_grid import run_seq
from backtest_fiz_fade_tp import load, session_table
from backtest_fiz_ticks import spec

PCT_Y, YURDOM, GAP = 95.0, 1.0, 0
A, B = '2026-06-01', '2026-12-17'
DDL = """CREATE TABLE IF NOT EXISTS trubin_whale_flow_causal(
 symbol TEXT, bar_ts TEXT, tradedate TEXT, side TEXT,
 d_cnt REAL, d_num REAL, ratio REAL, base_avg REAL, v_min REAL,
 flag INTEGER, computed_at TEXT, UNIQUE(symbol,bar_ts,side))"""


def build(sym, con):
    raw = ctd.read(con, [sym], A, B)
    b = ctd.pivot(raw, ['symbol', 'tradedate', 'tradetime'])
    b['dt'] = ctd._parse_dt(b)
    b = b.sort_values(['symbol', 'dt']).reset_index(drop=True)
    gb = b.groupby(['symbol', 'tradedate'], sort=False)
    for c in ctd.COLS:
        b['d_' + c] = gb[c].diff()
    d = b.sort_values('dt').reset_index(drop=True)
    rows = []
    for side in ('long', 'short'):
        cnt, num = d[f'd_yur_{side}'], d[f'd_yur_{side}_num']
        fiz_same = d[f'd_fiz_{side}']
        dom = (fiz_same <= 0) | (cnt >= YURDOM * fiz_same.abs())
        pos = cnt.where(cnt > 0)
        vmin = pos.expanding(min_periods=ctd.MIN_BASE).quantile(PCT_Y / 100).shift(1)
        flag = (cnt >= vmin) & dom & vmin.notna()
        ts = (d.dt - pd.Timedelta(minutes=5)).dt.strftime('%Y-%m-%d %H:%M:%S')
        for i in range(len(d)):
            if pd.isna(cnt.iloc[i]):
                continue
            rows.append((sym, ts.iloc[i], d.tradedate.iloc[i], f'yur_{side}',
                         float(cnt.iloc[i]), float(num.iloc[i]), None, None,
                         None if pd.isna(vmin.iloc[i]) else float(vmin.iloc[i]),
                         int(bool(flag.iloc[i])), 'causal'))
    return pd.DataFrame(rows, columns=['symbol', 'bar_ts', 'tradedate', 'side', 'd_cnt',
                                        'd_num', 'ratio', 'base_avg', 'v_min', 'flag', 'computed_at'])


def main():
    con = sqlite3.connect(ctd.DB)
    con.executescript(DDL)
    con.execute('DELETE FROM trubin_whale_flow_causal')
    for sym in ('SiZ6', 'SiU6', 'CRZ6'):
        df = build(sym, con)
        con.executemany("INSERT OR REPLACE INTO trubin_whale_flow_causal"
                        "(symbol,bar_ts,tradedate,side,d_cnt,d_num,ratio,base_avg,v_min,flag,computed_at) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                        [tuple(None if (isinstance(v, float) and v != v) else v for v in r)
                         for r in df.itertuples(index=False, name=None)])
        old = pd.read_sql_query("SELECT bar_ts,side FROM trubin_whale_flow "
                                "WHERE symbol=? AND flag=1", con, params=[sym])
        new = df[df.flag == 1][['bar_ts', 'side']]
        o, n = set(map(tuple, old.values)), set(map(tuple, new.values))
        print(f'{sym}: событий ориг {len(o)}, причин {len(n)}, пересечение {len(o & n)}')
    con.commit()

    print('\n=== прогон 350/425, seq: ориг против причин ===')
    for sym in ('SiZ6', 'SiU6', 'CRZ6'):
        sp = spec(sym); ms, spx = sp['minstep'], sp['stepprice']
        m = load(sym); st = session_table(m)
        cut = int(len(st) * 0.6)
        for tag, q in (('ориг', "SELECT bar_ts,side FROM trubin_whale_flow WHERE symbol=? AND flag=1"),
                       ('причин', "SELECT bar_ts,side FROM trubin_whale_flow_causal WHERE symbol=? AND flag=1")):
            ev = pd.read_sql_query(q, con, params=[sym])
            ev['bar_ts'] = pd.to_datetime(ev['bar_ts'])
            ev = ev.sort_values('bar_ts').reset_index(drop=True)
            out = []
            for mode, lab in (('against', 'против'), ('follow', 'за    '), ('short', 'шорт  ')):
                dd = run_seq(m, st, ev, 350 * ms, 425 * ms, 3, 3 * ms, mode)
                if dd.empty:
                    out.append(f'{lab} —'); continue
                v = dd['pnl'].to_numpy(float) / ms * spx
                tr = v[dd['si'].to_numpy() < cut]; te = v[dd['si'].to_numpy() >= cut]
                out.append(f'{lab} {len(dd):4d}с {v.mean():8.1f}₽ tr{(tr.mean() if len(tr) else float("nan")):8.1f} te{(te.mean() if len(te) else float("nan")):8.1f}')
            print(f'{sym} {tag:6s} | ' + ' | '.join(out))
    con.close()


if __name__ == '__main__':
    main()
