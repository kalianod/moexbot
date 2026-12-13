#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
compute_trubin_signals.py [NEW 2026-12-11]

Формализация 4 понятий методики "ТРУБИН ТРЕЙД" в проверяемые сигналы.
АДДИТИВНО: не изменяет существующие таблицы/файлы, создаёт только таблицы trubin_*.

Понятия (подтверждены дашбордом/письмами пользователя и кодом compute_otc_suspect.py):
  1) OTC "внебиржевой объём" — НЕ пересчитываем, читаем готовый otc_suspect_events.
  2) crowd "толпа массово"   — накопительно с начала tradedate: sum(max(d pos_*_num,0)) по FIZ.
  3) whale "скрытый юрик"    — аномалия среднего |pos|/pos_num по FIZ (robust z) + концентрация.
  4) cluster "кластер юрлиц" — дельты позиций YUR за бар; long=зелёная скобка снизу,
                               short=красная сверху; подряд одного знака = кластер.

Соглашения (чтобы числа совпадали с рабочим алертом):
  - Дубли: MAX(pos_long)/MIN(pos_short) по (symbol,tradedate,tradetime,clgroup) — берём
    максимальную по модулю величину (pos_short в БД ОТРИЦАТЕЛЬНЫЙ). Аналог [FIX 2026-10-22].
  - Дельты и накопление — ТОЛЬКО внутри одного tradedate (без ночных/выходных гэпов).
  - tradetime = конец 5-мин бара [T-5,T); свеча candles_cache.begin = T-5мин.
  - Без look-ahead: базовые линии считаются по ПРЕДЫДУЩИМ барам (shift(1)).
    fwd_ret_* — только для оценки качества, в формировании сигналов НЕ участвуют.
"""
import argparse
import sqlite3
from pathlib import Path
from datetime import datetime

import numpy as np
import pandas as pd

# ==== Пути и параметры (всё калибруемое — здесь) ====
DB_PATH = Path(__file__).resolve().parent / 'futoi.db'
SYMBOLS_DEFAULT = ['CRZ6', 'SiZ6']
T_CROWD = {'SiZ6': 1400, 'CRZ6': 5000}   # пороги "толпы" с дашборда пользователя
T_CROWD_DEFAULT = 1500                   # fallback для прочих символов
W_BASE, MIN_BASE = 200, 60               # окно базовой линии (баров) и минимум наблюдений
Z_WHALE = 3.0                            # порог robust z для "скрытого юрика"
MIN_CONTRACTS_WHALE = 1000               # отсечь шум при малых объёмах
CONC_NUM_EPS = 5                         # концентрация: счетов почти не прибавилось
CONC_PCT = 95                            # перцентиль дельты контрактов для концентрации
CLUSTER_PCT = 90                         # перцентиль дельты YUR для кластера
FWD = (1, 3, 6, 12)                      # горизонты оценки (бары), НЕ для сигналов

PREFIX = 'trubin_'                       # единственное разрешённое пространство записи


def _guard(table):
    """Защита: писать разрешено ТОЛЬКО в таблицы с префиксом trubin_."""
    if not (table.startswith(PREFIX) or table.startswith('idx_' + PREFIX)):
        raise RuntimeError(f'Запись в {table} запрещена (не trubin_*)')


DDL = [
    # Широкая таблица метрик по каждому 5-мин бару
    """CREATE TABLE IF NOT EXISTS trubin_bars (
        symbol TEXT NOT NULL, tradedate TEXT NOT NULL, tradetime TEXT NOT NULL,
        bar_ts TEXT NOT NULL, trade_session_date TEXT,
        fiz_long REAL, fiz_short REAL, fiz_long_num REAL, fiz_short_num REAL,
        yur_long REAL, yur_short REAL, yur_long_num REAL, yur_short_num REAL,
        d_fiz_long REAL, d_fiz_short REAL, d_fiz_long_num REAL, d_fiz_short_num REAL,
        d_yur_long REAL, d_yur_short REAL, oi_total REAL, d_oi REAL,
        vol REAL, otc_ratio REAL, otc_suspect INTEGER, otc_strict INTEGER, otc_direction TEXT,
        crowd_cum_long_num REAL, crowd_cum_short_num REAL,
        crowd_cum_long_cnt REAL, crowd_cum_short_cnt REAL,
        crowd_flag_long INTEGER, crowd_flag_short INTEGER, crowd_thr REAL,
        cnt_per_acct_long REAL, cnt_per_acct_short REAL,
        fiz_avg_long REAL, fiz_avg_short REAL,
        z_avg_long REAL, z_avg_short REAL,
        whale_flag_long INTEGER, whale_flag_short INTEGER,
        conc_flag_long INTEGER, conc_flag_short INTEGER,
        d_net_yur REAL, cluster_side TEXT, cluster_thr REAL,
        close_price REAL, fwd_ret_1 REAL, fwd_ret_3 REAL, fwd_ret_6 REAL, fwd_ret_12 REAL,
        computed_at TEXT, UNIQUE(symbol, bar_ts))""",
    "CREATE INDEX IF NOT EXISTS idx_trubin_bars_sym_date ON trubin_bars(symbol, tradedate)",
    # Кластеры юрлиц как интервалы
    """CREATE TABLE IF NOT EXISTS trubin_clusters (
        symbol TEXT NOT NULL, start_ts TEXT NOT NULL, end_ts TEXT NOT NULL,
        side TEXT NOT NULL, bars INTEGER, sum_long REAL, sum_short REAL, net_volume REAL,
        thr REAL, computed_at TEXT, UNIQUE(symbol, start_ts, side))""",
    # Плоский журнал событий — то, что удобно бэктестить
    """CREATE TABLE IF NOT EXISTS trubin_signals (
        symbol TEXT NOT NULL, bar_ts TEXT NOT NULL, signal_type TEXT NOT NULL,
        side TEXT NOT NULL, value REAL, threshold REAL, details TEXT,
        computed_at TEXT, UNIQUE(symbol, bar_ts, signal_type, side))""",
    "CREATE INDEX IF NOT EXISTS idx_trubin_signals_type ON trubin_signals(signal_type, symbol)",
    # Аудит запусков (параметры и результат) — для верификации
    """CREATE TABLE IF NOT EXISTS trubin_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT, run_at TEXT, symbols TEXT,
        date_from TEXT, date_to TEXT, params TEXT,
        bars INTEGER, clusters INTEGER, signals INTEGER, oi_match_pct REAL)""",
]


def ensure_tables(con):
    """Создаём только новые таблицы/индексы trubin_*."""
    for sql in DDL:
        _guard(sql.split('EXISTS ')[1].split()[0].strip('('))
        con.executescript(sql)
    con.commit()


def upsert(con, table, cols, rows, keys):
    """Идемпотентная запись (UPSERT) только в trubin_*."""
    _guard(table)
    if not rows:
        return 0
    ph = ','.join('?' * len(cols))
    upd = ','.join(f'{c}=excluded.{c}' for c in cols if c not in keys)
    sql = (f"INSERT INTO {table} ({','.join(cols)}) VALUES ({ph}) "
           f"ON CONFLICT({','.join(keys)}) DO UPDATE SET {upd}")
    con.executemany(sql, rows)
    con.commit()
    return len(rows)


def load_wide(con, symbols, dfrom, dto):
    """Читаем FUTOI с защитой от дублей и разворачиваем FIZ/YUR в столбцы."""
    ph = ','.join('?' * len(symbols))
    q = f"""SELECT symbol, tradedate, tradetime, clgroup,
                   MAX(pos_long) AS pos_long, MIN(pos_short) AS pos_short,
                   MAX(pos_long_num) AS pos_long_num, MAX(pos_short_num) AS pos_short_num,
                   MAX(trade_session_date) AS sess
            FROM futoi_data
            WHERE symbol IN ({ph}) AND tradedate BETWEEN ? AND ?
            GROUP BY symbol, tradedate, tradetime, clgroup"""
    df = pd.read_sql_query(q, con, params=[*symbols, dfrom, dto])
    if df.empty:
        return df
    df['pos_short'] = df['pos_short'].abs()          # шорт в БД отрицательный -> модуль
    sess = df.groupby(['symbol', 'tradedate', 'tradetime'])['sess'].max()
    w = df.pivot_table(index=['symbol', 'tradedate', 'tradetime'], columns='clgroup',
                       values=['pos_long', 'pos_short', 'pos_long_num', 'pos_short_num'],
                       aggfunc='max')
    w.columns = [f'{g.lower()}_{c}' for c, g in w.columns]
    w = w.rename(columns={'fiz_pos_long': 'fiz_long', 'fiz_pos_short': 'fiz_short',
                          'yur_pos_long': 'yur_long', 'yur_pos_short': 'yur_short',
                          'fiz_pos_long_num': 'fiz_long_num', 'fiz_pos_short_num': 'fiz_short_num',
                          'yur_pos_long_num': 'yur_long_num', 'yur_pos_short_num': 'yur_short_num'})
    w = w.reset_index().join(sess, on=['symbol', 'tradedate', 'tradetime'])
    # [FIX 2026-12-11] НЕ округляем: снапшоты вне сетки (напр. 11:19:54) — отдельные
    # наблюдения; округление склеивало их с 11:15:00 и ломало ΔOI и метку бара.
    w['dt'] = pd.to_datetime(w['tradedate'] + ' ' + w['tradetime'])
    return w.sort_values(['symbol', 'dt']).reset_index(drop=True)


def robust_z(s):
    """Robust z по ПРЕДЫДУЩИМ барам: (x - median) / (IQR/1.349). Без look-ahead."""
    p = s.shift(1)
    med = p.rolling(W_BASE, min_periods=MIN_BASE).median()
    iqr = (p.rolling(W_BASE, min_periods=MIN_BASE).quantile(.75)
           - p.rolling(W_BASE, min_periods=MIN_BASE).quantile(.25))
    return (s - med) / (iqr / 1.349).replace(0, np.nan)


def process_symbol(d, con, symbol):
    """Все метрики/флаги по одному символу. Возвращает (bars, clusters, signals, oi_match)."""
    d = d.sort_values('dt').reset_index(drop=True)
    g = d.groupby('tradedate', sort=False)
    base = ['fiz_long', 'fiz_short', 'fiz_long_num', 'fiz_short_num',
            'yur_long', 'yur_short', 'yur_long_num', 'yur_short_num']
    d['oi_total'] = d['fiz_long'] + d['yur_long']        # OI = сумма лонгов FIZ+YUR
    for c in base + ['oi_total']:
        d['d_' + c] = g[c].diff()                        # дельты ТОЛЬКО внутри дня
    d = d.rename(columns={'d_oi_total': 'd_oi'})
    g = d.groupby('tradedate', sort=False)  # [FIX] rename создаёт новый объект

    # --- 2) ТОЛПА: накопленные положительные приросты счетов/контрактов с начала дня ---
    for side, ncol, ccol in (('long', 'd_fiz_long_num', 'd_fiz_long'),
                             ('short', 'd_fiz_short_num', 'd_fiz_short')):
        d[f'open_{side}_num'] = d[ncol].clip(lower=0).fillna(0)
        d[f'open_{side}_cnt'] = d[ccol].clip(lower=0).fillna(0)
        d[f'crowd_cum_{side}_num'] = g[f'open_{side}_num'].cumsum()
        d[f'crowd_cum_{side}_cnt'] = g[f'open_{side}_cnt'].cumsum()
    thr_crowd = T_CROWD.get(symbol, T_CROWD_DEFAULT)
    d['crowd_thr'] = thr_crowd
    d['crowd_flag_long'] = (d['crowd_cum_long_num'] >= thr_crowd).astype(int)
    d['crowd_flag_short'] = (d['crowd_cum_short_num'] >= thr_crowd).astype(int)
    d['cnt_per_acct_long'] = d['crowd_cum_long_cnt'] / d['crowd_cum_long_num'].replace(0, np.nan)
    d['cnt_per_acct_short'] = d['crowd_cum_short_cnt'] / d['crowd_cum_short_num'].replace(0, np.nan)

    # --- 3) СКРЫТЫЙ ЮРИК: аномалия среднего размера позиции FIZ + концентрация ---
    d['fiz_avg_long'] = d['fiz_long'] / d['fiz_long_num'].replace(0, np.nan)
    d['fiz_avg_short'] = d['fiz_short'] / d['fiz_short_num'].replace(0, np.nan)
    d['z_avg_long'] = robust_z(d['fiz_avg_long'])
    d['z_avg_short'] = robust_z(d['fiz_avg_short'])
    for side in ('long', 'short'):
        d[f'whale_flag_{side}'] = ((d[f'z_avg_{side}'] >= Z_WHALE) &
                                   (d[f'fiz_{side}'] >= MIN_CONTRACTS_WHALE)).astype(int)
    pos_d = d[['d_fiz_long', 'd_fiz_short']].to_numpy()
    conc_thr = np.nanpercentile(pos_d[pos_d > 0], CONC_PCT) if (pos_d > 0).any() else np.inf
    for side, ncol in (('long', 'd_fiz_long_num'), ('short', 'd_fiz_short_num')):
        d[f'conc_flag_{side}'] = ((d[f'd_fiz_{side}'] >= conc_thr) &
                                  (d[ncol] <= CONC_NUM_EPS)).astype(int)

    # --- 4) КЛАСТЕРЫ ЮРЛИЦ: маркер по дельте YUR, затем группировка подряд одного знака ---
    dy = d[['d_yur_long', 'd_yur_short']].to_numpy()
    cluster_thr = np.nanpercentile(dy[dy > 0], CLUSTER_PCT) if (dy > 0).any() else np.inf
    d['cluster_thr'] = cluster_thr
    d['d_net_yur'] = d['d_yur_long'] - d['d_yur_short']
    side = np.where((d['d_yur_long'] >= cluster_thr) & (d['d_yur_long'] > d['d_yur_short']), 'long',
                    np.where((d['d_yur_short'] >= cluster_thr) & (d['d_yur_short'] > d['d_yur_long']),
                             'short', None))
    d['cluster_side'] = side

    # --- OTC: читаем готовый результат, НЕ пересчитываем ---
    otc = pd.read_sql_query(
        "SELECT bar_ts, delta_oi, volume, delta_oi_ratio, otc_suspect, otc_strict, oi_direction "
        "FROM otc_suspect_events WHERE symbol=?", con, params=[symbol])
    if not otc.empty:
        # [FIX 2026-12-11] В otc_suspect_events bar_ts = НАЧАЛО бара (снапшот-5мин),
        # наш dt = время снапшота (конец бара). Приводим к одной шкале.
        otc['dt'] = pd.to_datetime(otc['bar_ts']) + pd.Timedelta(minutes=5)
        d = d.merge(otc[['dt', 'delta_oi', 'volume', 'delta_oi_ratio',
                         'otc_suspect', 'otc_strict', 'oi_direction']], on='dt', how='left')
    else:
        for c in ['delta_oi', 'volume', 'delta_oi_ratio', 'otc_suspect', 'otc_strict', 'oi_direction']:
            d[c] = np.nan
    d = d.rename(columns={'volume': 'vol', 'delta_oi_ratio': 'otc_ratio',
                          'oi_direction': 'otc_direction'})
    # самопроверка: наш d_oi должен совпадать с рабочим алертом
    both = d['d_oi'].notna() & d['delta_oi'].notna()
    oi_match = float((d.loc[both, 'd_oi'] == d.loc[both, 'delta_oi']).mean() * 100) if both.any() else float('nan')

    # --- Цена и форвардные доходности (ТОЛЬКО для оценки, не для сигналов) ---
    cd = pd.read_sql_query(
        "SELECT begin, close FROM candles_cache WHERE symbol=? AND period='5min'", con, params=[symbol])
    if not cd.empty:
        # [FIX 2026-12-11] Свеча стыкуется по началу бара; для снапшотов вне сетки — floor-приближение
        cd['dt_candle'] = pd.to_datetime(cd['begin'])
        d['dt_candle'] = (d['dt'] - pd.Timedelta(minutes=5)).dt.floor('5min')
        d = d.merge(cd[['dt_candle', 'close']].rename(columns={'close': 'close_price'}),
                    on='dt_candle', how='left')
    else:
        d['close_price'] = np.nan
    for k in FWD:
        d[f'fwd_ret_{k}'] = d['close_price'].shift(-k) / d['close_price'] - 1

    # --- Сборка строк для записи ---
    now = datetime.now().isoformat(timespec='seconds')
    # [FIX 2026-12-11] Метка бара = НАЧАЛО интервала (как в otc_suspect_events и письмах)
    bar_start = d['dt'] - pd.Timedelta(minutes=5)
    d['bar_ts'] = bar_start.dt.strftime('%Y-%m-%d %H:%M:%S')
    d['tradetime'] = bar_start.dt.strftime('%H:%M:%S')
    bar_cols = ['symbol', 'tradedate', 'tradetime', 'bar_ts', 'sess',
                'fiz_long', 'fiz_short', 'fiz_long_num', 'fiz_short_num',
                'yur_long', 'yur_short', 'yur_long_num', 'yur_short_num',
                'd_fiz_long', 'd_fiz_short', 'd_fiz_long_num', 'd_fiz_short_num',
                'd_yur_long', 'd_yur_short', 'oi_total', 'd_oi',
                'vol', 'otc_ratio', 'otc_suspect', 'otc_strict', 'otc_direction',
                'crowd_cum_long_num', 'crowd_cum_short_num', 'crowd_cum_long_cnt', 'crowd_cum_short_cnt',
                'crowd_flag_long', 'crowd_flag_short', 'crowd_thr',
                'cnt_per_acct_long', 'cnt_per_acct_short',
                'fiz_avg_long', 'fiz_avg_short', 'z_avg_long', 'z_avg_short',
                'whale_flag_long', 'whale_flag_short', 'conc_flag_long', 'conc_flag_short',
                'd_net_yur', 'cluster_side', 'cluster_thr', 'close_price',
                'fwd_ret_1', 'fwd_ret_3', 'fwd_ret_6', 'fwd_ret_12']
    db_cols = [c if c != 'sess' else 'trade_session_date' for c in bar_cols] + ['computed_at']
    def _py(v):
        # [FIX] sqlite3 не принимает numpy int64 и Inf -> нативные типы / NULL
        if hasattr(v, 'item'):
            v = v.item()
        if v is None or (isinstance(v, float) and (np.isnan(v) or np.isinf(v))):
            return None
        return v
    bars = [tuple(_py(v) for v in row) + (now,)
            for row in d[bar_cols].itertuples(index=False, name=None)]

    clusters, signals = [], []
    run = None
    for i, r in enumerate(d.itertuples(index=False)):
        s = d.at[i, 'cluster_side']
        if s is not None:
            if run and run['side'] == s and i == run['last_i'] + 1:
                run['last_i'], run['end'] = i, d.at[i, 'bar_ts']
                run['sl'] += float(d.at[i, 'd_yur_long'] or 0)
                run['ss'] += float(d.at[i, 'd_yur_short'] or 0)
                run['n'] += 1
            else:
                if run:
                    clusters.append(run)
                run = dict(side=s, start=d.at[i, 'bar_ts'], end=d.at[i, 'bar_ts'], last_i=i, n=1,
                           sl=float(d.at[i, 'd_yur_long'] or 0), ss=float(d.at[i, 'd_yur_short'] or 0))
        elif run:
            clusters.append(run); run = None
    if run:
        clusters.append(run)
    cl_rows = [(symbol, c['start'], c['end'], c['side'], c['n'], c['sl'], c['ss'],
                c['sl'] - c['ss'], _py(cluster_thr), now) for c in clusters]
    for c in clusters:
        signals.append((symbol, c['start'], 'cluster', c['side'], c['sl'] - c['ss'],
                        _py(cluster_thr), f"bars={c['n']};end={c['end']}", now))

    # события: толпа (первый бар пробоя порога за день), скрытый юрик, концентрация, OTC
    for side in ('long', 'short'):
        sub = d[d[f'crowd_flag_{side}'] == 1]
        first = sub[sub.groupby('tradedate')['bar_ts'].transform('min') == sub['bar_ts']]
        for r in first.itertuples(index=False):
            signals.append((symbol, r.bar_ts, 'crowd', side,
                            float(getattr(r, f'crowd_cum_{side}_num')), thr_crowd, 'cum_accounts', now))
        for col, typ in ((f'whale_flag_{side}', 'whale_avg'), (f'conc_flag_{side}', 'whale_conc')):
            for r in d[d[col] == 1].itertuples(index=False):
                signals.append((symbol, r.bar_ts, typ, side,
                                float(getattr(r, f'z_avg_{side}') if typ == 'whale_avg'
                                      else getattr(r, f'd_fiz_{side}')),
                                Z_WHALE if typ == 'whale_avg' else _py(conc_thr), '', now))
    for col, typ in (('otc_suspect', 'otc_suspect'), ('otc_strict', 'otc_strict')):
        sub = d[pd.to_numeric(d[col], errors='coerce') == 1]
        for r in sub.itertuples(index=False):
            signals.append((symbol, r.bar_ts, typ, str(r.otc_direction or ''),
                            float(r.otc_ratio) if pd.notna(r.otc_ratio) else None,
                            2.0 if typ == 'otc_suspect' else 4.0, f'dOI={r.d_oi};vol={r.vol}', now))
    return (db_cols, bars), cl_rows, signals, oi_match


def main():
    ap = argparse.ArgumentParser(description='Формализация методики Трубина (аддитивно, trubin_*)')
    ap.add_argument('--symbols', nargs='+', default=SYMBOLS_DEFAULT)
    ap.add_argument('--from', dest='dfrom', default=None)
    ap.add_argument('--to', dest='dto', default=None)
    ap.add_argument('--days', type=int, default=7)
    ap.add_argument('--dry-run', action='store_true', help='считать и показать, БЕЗ записи')
    ap.add_argument('--init-only', action='store_true', help='только создать таблицы trubin_*')
    a = ap.parse_args()

    con = sqlite3.connect(DB_PATH)
    ensure_tables(con)
    if a.init_only:
        print('Созданы/проверены таблицы trubin_*. Записи данных не было.')
        con.close(); return

    dto = a.dto or datetime.now().strftime('%Y-%m-%d')
    dfrom = a.dfrom or (pd.Timestamp(dto) - pd.Timedelta(days=a.days)).strftime('%Y-%m-%d')
    w = load_wide(con, a.symbols, dfrom, dto)
    if w.empty:
        print('Нет данных futoi_data за период.'); con.close(); return

    tot_b = tot_c = tot_s = 0; matches = []
    for sym, d in w.groupby('symbol'):
        (cols, bars), cls, sig, oi_match = process_symbol(d, con, sym)
        print(f'{sym}: баров={len(bars)} кластеров={len(cls)} сигналов={len(sig)} '
              f'совпадение d_oi с алертом={oi_match:.1f}%')
        matches.append(oi_match)
        if not a.dry_run:
            tot_b += upsert(con, 'trubin_bars', cols, bars, ['symbol', 'bar_ts'])
            tot_c += upsert(con, 'trubin_clusters',
                            ['symbol', 'start_ts', 'end_ts', 'side', 'bars', 'sum_long',
                             'sum_short', 'net_volume', 'thr', 'computed_at'],
                            cls, ['symbol', 'start_ts', 'side'])
            tot_s += upsert(con, 'trubin_signals',
                            ['symbol', 'bar_ts', 'signal_type', 'side', 'value',
                             'threshold', 'details', 'computed_at'],
                            sig, ['symbol', 'bar_ts', 'signal_type', 'side'])
    if a.dry_run:
        print('DRY-RUN: запись не выполнялась.')
    else:
        con.execute("INSERT INTO trubin_runs (run_at,symbols,date_from,date_to,params,bars,clusters,signals,oi_match_pct)"
                    " VALUES (?,?,?,?,?,?,?,?,?)",
                    (datetime.now().isoformat(timespec='seconds'), ','.join(a.symbols), dfrom, dto,
                     f'T={T_CROWD};Z={Z_WHALE};W={W_BASE};cluster_pct={CLUSTER_PCT}',
                     tot_b, tot_c, tot_s, float(np.nanmean(matches)) if matches else None))
        con.commit()
        print(f'Записано: bars={tot_b} clusters={tot_c} signals={tot_s}')
        print('Результат нужно проверить запросами (следующий шаг).')
    con.close()


if __name__ == '__main__':
    main()
