#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] trubin_daily + trubin_whale_flow. Аддитивно: только новые таблицы trubin_*."""
import argparse, sqlite3
from pathlib import Path
from datetime import datetime
import numpy as np, pandas as pd

DB = Path(__file__).resolve().parent / 'futoi.db'
K_CONC, PCT_V, W_BASE, MIN_BASE = 3.0, 90, 200, 60   # PCT_V=90: подобран по 3 якорям видео (не валидирован на отрицательных примерах)
T_CROWD = {'SiZ6': 1400, 'CRZ6': 5000}   # пороги числа счетов с дашборда пользователя
T_CROWD_DEFAULT = 1500
COLS = ['fiz_long','fiz_short','fiz_long_num','fiz_short_num',
        'yur_long','yur_short','yur_long_num','yur_short_num']

DDL = ["""CREATE TABLE IF NOT EXISTS trubin_daily(
 symbol TEXT, tradedate TEXT, prev_date TEXT,
 d_fiz_long REAL, d_fiz_short REAL, d_fiz_long_num REAL, d_fiz_short_num REAL,
 d_yur_long REAL, d_yur_short REAL, d_yur_long_num REAL, d_yur_short_num REAL,
 oi_total REAL, d_oi REAL, liquidity_case TEXT,
 snaps INTEGER, last_time TEXT, prev_last_time TEXT, gap_days INTEGER,
 balance_diff REAL, is_partial INTEGER, is_clean INTEGER,
 crowd_thr REAL, crowd_long INTEGER, crowd_short INTEGER, computed_at TEXT,
 UNIQUE(symbol,tradedate))""",
"""CREATE TABLE IF NOT EXISTS trubin_whale_flow(
 symbol TEXT, bar_ts TEXT, tradedate TEXT, side TEXT,
 d_cnt REAL, d_num REAL, ratio REAL, base_avg REAL, v_min REAL,
 flag INTEGER, computed_at TEXT, UNIQUE(symbol,bar_ts,side))"""]


def _parse_dt(df):
    """[FIX dt] Разбор tradedate+tradetime, устойчивый к дробным секундам.

    У части строк (например SiU6) tradetime приходит как '10:15:00.000000',
    и строгий формат '%Y-%m-%d %H:%M:%S' падает с ValueError. Дробная часть
    отбрасывается: точность снапшотов FUTOI — минута, субсекунды не значимы.
    Для строк без дроби результат совпадает с прежним разбором."""
    tt = df['tradetime'].astype(str).str.replace(r'\.\d+$', '', regex=True)
    return pd.to_datetime(df['tradedate'].astype(str) + ' ' + tt,
                          format='%Y-%m-%d %H:%M:%S')

def pivot(df, keys):
    df = df.copy(); df['pos_short'] = df['pos_short'].abs()
    w = df.pivot_table(index=keys, columns='clgroup',
        values=['pos_long','pos_short','pos_long_num','pos_short_num'], aggfunc='max')
    w.columns = [f'{g.lower()}_{c}' for c, g in w.columns]
    return w.rename(columns={'fiz_pos_long':'fiz_long','fiz_pos_short':'fiz_short',
        'yur_pos_long':'yur_long','yur_pos_short':'yur_short',
        'fiz_pos_long_num':'fiz_long_num','fiz_pos_short_num':'fiz_short_num',
        'yur_pos_long_num':'yur_long_num','yur_pos_short_num':'yur_short_num'}).reset_index()

def read(con, syms, a, b, last=False):
    ph = ','.join('?'*len(syms))
    d = pd.read_sql_query(f"""SELECT symbol,tradedate,tradetime,clgroup,
        MAX(pos_long) pos_long, MIN(pos_short) pos_short,
        MAX(pos_long_num) pos_long_num, MAX(pos_short_num) pos_short_num
        FROM futoi_data WHERE symbol IN ({ph}) AND tradedate BETWEEN ? AND ?
        GROUP BY symbol,tradedate,tradetime,clgroup""", con, params=[*syms,a,b])
    d = d.sort_values(['symbol','tradedate','tradetime'])
    if last:
        d = d.groupby(['symbol','tradedate','clgroup'], as_index=False).tail(1)
    return d

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbols', nargs='+', default=['CRZ6','SiZ6'])
    ap.add_argument('--from', dest='a', required=True); ap.add_argument('--to', dest='b', required=True)
    ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--pct', type=float, default=90, help='перцентиль объёма по стороне')
    ap.add_argument('--kconc', type=float, default=3.0, help='кратность контрактов/счёт к базовому среднему')
    ap.add_argument('--yurdom', type=float, default=1.0, help='во сколько раз юрик должен превышать физиков')
    ap.add_argument('--gap', type=int, default=0, help='мин. баров между флагами одной стороны')
    ap.add_argument('--pcty', type=float, default=95, help='перцентиль объёма для юриков')
    ap.add_argument('--accmin', type=float, default=0.003, help='мин. |Δсчетов/уровень| при росте контрактов')
    A = ap.parse_args(); con = sqlite3.connect(DB)
    K_CONC, PCT_V, GAP, YURDOM = A.kconc, A.pct, A.gap, A.yurdom
    PCT_Y, ACC_MIN = A.pcty, A.accmin
    for s in DDL: con.executescript(s)
    have = {r[1] for r in con.execute('PRAGMA table_info(trubin_daily)')}
    for col, typ in [('snaps','INTEGER'),('last_time','TEXT'),('prev_last_time','TEXT'),
                     ('gap_days','INTEGER'),('balance_diff','REAL'),('is_partial','INTEGER'),('is_clean','INTEGER'),
                     ('crowd_thr','REAL'),('crowd_long','INTEGER'),('crowd_short','INTEGER')]:
        if col not in have:
            con.execute(f'ALTER TABLE trubin_daily ADD COLUMN {col} {typ}')
    con.commit(); now = datetime.now().isoformat(timespec='seconds')

    # --- (а) ДНЕВНЫЕ ДЕЛЬТЫ К ПРЕДЫДУЩЕМУ ЗАКРЫТИЮ + КЕЙС ЛИКВИДНОСТИ ---
    w = pivot(read(con, A.symbols, A.a, A.b, last=True), ['symbol','tradedate']).sort_values(['symbol','tradedate'])
    g = w.groupby('symbol')
    for c in COLS: w['d_'+c] = g[c].diff()
    w['prev_date'] = g['tradedate'].shift(1)
    w['oi_total'] = w.fiz_long + w.yur_long
    w['d_oi'] = w.d_fiz_long + w.d_yur_long          # баланс: = d_fiz_short + d_yur_short
    def case(r):
        if pd.isna(r.d_oi): return None
        if r.d_oi > 0 and ((r.d_fiz_long>0 and r.d_yur_short>0) or (r.d_fiz_short>0 and r.d_yur_long>0)): return 'A'
        if r.d_oi < 0 and ((r.d_fiz_short>0 and r.d_yur_short<0) or (r.d_fiz_long>0 and r.d_yur_long<0)): return 'B'
        return 'none'
    w['liquidity_case'] = w.apply(case, axis=1)
    ph = ','.join('?'*len(A.symbols))
    meta = pd.read_sql_query(f"""SELECT symbol,tradedate,COUNT(DISTINCT tradetime) snaps,
        MAX(tradetime) last_time FROM futoi_data WHERE symbol IN ({ph})
        AND tradedate BETWEEN ? AND ? GROUP BY symbol,tradedate""", con, params=[*A.symbols, A.a, A.b])
    w = w.merge(meta, on=['symbol','tradedate'], how='left').sort_values(['symbol','tradedate'])
    w['prev_last_time'] = w.groupby('symbol')['last_time'].shift(1)
    w['gap_days'] = (pd.to_datetime(w.tradedate) - pd.to_datetime(w.prev_date)).dt.days
    w['balance_diff'] = (w.d_fiz_long + w.d_yur_long) - (w.d_fiz_short + w.d_yur_short)
    def exp_last(dts):
        return pd.Series(np.where(pd.to_datetime(dts).dt.weekday >= 5, '18:00:00', '23:00:00'), index=dts.index)
    part = (w.last_time.fillna('00:00:00') < exp_last(w.tradedate)) | \
           (w.prev_last_time.fillna('00:00:00') < exp_last(w.prev_date.fillna(w.tradedate)))
    w['is_partial'] = part.astype(int)
    w['is_clean'] = ((w.gap_days == 1) & (~part) & (w.balance_diff.abs() <= 5)).astype(int)
    # [NEW] ТОЛПА на исправленной метрике: прирост числа счетов FIZ к предыдущему закрытию
    w['crowd_thr'] = w.symbol.map(T_CROWD).fillna(T_CROWD_DEFAULT)
    w['crowd_long'] = (w.d_fiz_long_num >= w.crowd_thr).astype(int)
    w['crowd_short'] = (w.d_fiz_short_num >= w.crowd_thr).astype(int)
    dc = ['symbol','tradedate','prev_date']+['d_'+c for c in COLS]+['oi_total','d_oi','liquidity_case','snaps','last_time','prev_last_time','gap_days','balance_diff','is_partial','is_clean','crowd_thr','crowd_long','crowd_short']
    drows = [tuple(None if pd.isna(v) else v for v in r)+(now,) for r in w[dc].itertuples(index=False,name=None)]

    # --- (б) СКРЫТЫЙ ЮРИК: КОНТРАКТЫ НА НОВЫЙ СЧЁТ ПРОТИВ БАЗОВОГО СРЕДНЕГО ---
    b = pivot(read(con, A.symbols, A.a, A.b), ['symbol','tradedate','tradetime'])
    b['dt'] = _parse_dt(b)
    b = b.sort_values(['symbol','dt']); gb = b.groupby(['symbol','tradedate'], sort=False)
    for c in COLS: b['d_'+c] = gb[c].diff()
    wrows = []
    for sym, d in b.groupby('symbol'):
        d = d.sort_values('dt').reset_index(drop=True)
        for side in ('long','short'):
            # [FIX] порог считаем ПО СТОРОНЕ: общий порог завышал планку для long
            vp = d[f'd_fiz_{side}'].to_numpy(); vp = vp[vp>0]
            v_min = float(np.percentile(vp, PCT_V)) if len(vp) else np.inf
            base = (d[f'fiz_{side}']/d[f'fiz_{side}_num'].replace(0,np.nan)).shift(1)
            base = base.rolling(W_BASE, min_periods=MIN_BASE).median()
            cnt, num = d[f'd_fiz_{side}'], d[f'd_fiz_{side}_num']
            ratio = cnt/num.where(num>0, np.nan)
            ratio = ratio.where(~((num<=0)&(cnt>0)), np.inf)   # контракты есть, счетов нет -> максимум
            lvl = d[f'fiz_{side}_num'].replace(0, np.nan)
            acc = (num/lvl).abs()
            conc = (num>0) & (ratio >= K_CONC*base)         # новые счета с аномальной плотностью
            exitc = (num<=0) & (cnt>0) & (acc >= ACC_MIN)   # контракты растут, счета заметно уходят
            flag = (cnt>=v_min) & (conc | exitc)
            if GAP > 0:  # прореживание: не чаще одного флага на GAP баров
                keep = flag.to_numpy().copy(); lastk = -10**9
                for j in range(len(keep)):
                    if keep[j]:
                        if j - lastk < GAP: keep[j] = False
                        else: lastk = j
                flag = pd.Series(keep, index=flag.index)
            ts = (d.dt - pd.Timedelta(minutes=5)).dt.strftime('%Y-%m-%d %H:%M:%S')
            for i in range(len(d)):
                if pd.isna(cnt.iloc[i]): continue
                rr = ratio.iloc[i]; bb = base.iloc[i]
                wrows.append((sym, ts.iloc[i], d.tradedate.iloc[i], side,
                    float(cnt.iloc[i]), float(num.iloc[i]),
                    None if np.isinf(rr) or pd.isna(rr) else float(rr),
                    None if pd.isna(bb) else float(bb), v_min, int(bool(flag.iloc[i])), now))
        # [NEW] ОБЫЧНЫЙ ЮРИК: набор бара делает юрлик (Ю 100% на скриншоте).
        # Концентрация контракты/счёт для YUR неинформативна (у них всегда крупные позиции),
        # поэтому критерий = доминирование дельты юриков над дельтой физиков той же стороны.
        for side in ('long','short'):
            vp = d[f'd_yur_{side}'].to_numpy(); vp = vp[vp>0]
            v_min_y = float(np.percentile(vp, PCT_Y)) if len(vp) else np.inf
            base_y = (d[f'yur_{side}']/d[f'yur_{side}_num'].replace(0,np.nan)).shift(1)
            base_y = base_y.rolling(W_BASE, min_periods=MIN_BASE).median()
            cnt, num = d[f'd_yur_{side}'], d[f'd_yur_{side}_num']
            ratio = cnt/num.where(num>0, np.nan)
            ratio = ratio.where(~((num<=0)&(cnt>0)), np.inf)
            fiz_same = d[f'd_fiz_{side}']
            dom = (fiz_same <= 0) | (cnt >= YURDOM*fiz_same.abs())   # физики не открывали ту же сторону, либо юрик вдвое сильнее
            flag = (cnt>=v_min_y) & dom
            if GAP > 0:
                keep = flag.to_numpy().copy(); lastk = -10**9
                for j in range(len(keep)):
                    if keep[j]:
                        if j - lastk < GAP: keep[j] = False
                        else: lastk = j
                flag = pd.Series(keep, index=flag.index)
            ts = (d.dt - pd.Timedelta(minutes=5)).dt.strftime('%Y-%m-%d %H:%M:%S')
            for i in range(len(d)):
                if pd.isna(cnt.iloc[i]): continue
                rr = ratio.iloc[i]; bb = base_y.iloc[i]
                wrows.append((sym, ts.iloc[i], d.tradedate.iloc[i], f'yur_{side}',
                    float(cnt.iloc[i]), float(num.iloc[i]),
                    None if np.isinf(rr) or pd.isna(rr) else float(rr),
                    None if pd.isna(bb) else float(bb), v_min_y, int(bool(flag.iloc[i])), now))
    if A.dry_run:
        print(f'DRY-RUN: daily={len(drows)} whale_flow={len(wrows)} (запись не выполнялась)')
    else:
        con.executemany(f"INSERT INTO trubin_daily({','.join(dc)},computed_at) VALUES({','.join('?'*(len(dc)+1))}) "
                        f"ON CONFLICT(symbol,tradedate) DO UPDATE SET "+','.join(f'{c}=excluded.{c}' for c in dc[2:]+['computed_at']), drows)
        con.executemany("INSERT INTO trubin_whale_flow(symbol,bar_ts,tradedate,side,d_cnt,d_num,ratio,base_avg,v_min,flag,computed_at) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol,bar_ts,side) DO UPDATE SET "
                        "d_cnt=excluded.d_cnt,d_num=excluded.d_num,ratio=excluded.ratio,base_avg=excluded.base_avg,"
                        "v_min=excluded.v_min,flag=excluded.flag,computed_at=excluded.computed_at", wrows)
        con.commit(); print(f'Записано: daily={len(drows)} whale_flow={len(wrows)}')
    con.close()

if __name__ == '__main__':
    main()
