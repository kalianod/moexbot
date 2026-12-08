#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_zone_breach.py

Гипотеза: после дня роста числа счетов физлиц (FIZ) в лонг или шорт на SiZ6
цена в течение следующих 3 торговых сессий уходит ЗА зону набора этих счетов
в противоположную сторону:
    лонги физлиц выросли  -> обвал НИЖЕ зоны набора лонгов
    шорты физлиц выросли  -> рост  ВЫШЕ зоны набора шортов

Зона набора = ценовой диапазон тех баров, на которых число счетов росло.
Контроль: те же расчёты на днях БЕЗ роста счетов — чтобы отделить эффект
сигнала от обычного факта «цена часто выходит за диапазон прошлого дня».

Никаких данных не выдумывает: всё считается из futoi.db.
"""
from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

DB = Path(__file__).resolve().parent / 'futoi.db'


# ---------------------------------------------------------------- загрузка
def _parse_begin(series):
    """[FIX 2026-12-08 load] begin в candles_cache может быть числом (epoch)
    или строкой. Числовую эпоху pd.to_datetime без unit трактует как наносекунды
    и уводит даты в 1970 год — определяем единицу по масштабу значения."""
    if pd.api.types.is_numeric_dtype(series):
        v = pd.to_numeric(series, errors='coerce')
        good = v.dropna()
        med = float(good.median()) if len(good) else 0.0
        unit = 'ms' if med > 1e11 else 's'
        return pd.to_datetime(v, unit=unit, errors='coerce')
    return pd.to_datetime(series.astype(str), errors='coerce')


def load(symbol, start=None, end=None, verbose=True):
    c = sqlite3.connect(str(DB))
    try:
        fcols = {r[1] for r in c.execute("PRAGMA table_info(futoi_data)")}
        extra = [x for x in ('trade_session_date', 'sess_id') if x in fcols]
        sel = ', '.join(['tradedate', 'tradetime', 'pos_long', 'pos_short',
                         'pos_long_num', 'pos_short_num'] + extra)
        fiz = pd.read_sql_query(
            f"SELECT {sel} FROM futoi_data WHERE symbol=? AND clgroup='FIZ' "
            f"ORDER BY tradedate, tradetime", c, params=[symbol])
        ccols = [r[1] for r in c.execute("PRAGMA table_info(candles_cache)")]
        # [FIX 2026-12-08 load] period не хардкодим: берём все свечи символа
        # и выбираем таймфрейп по фактическому шагу сетки.
        cand_all = pd.read_sql_query(
            "SELECT * FROM candles_cache WHERE symbol=?", c, params=[symbol])
    finally:
        c.close()

    empty = pd.DataFrame()
    if verbose:
        print('candles_cache колонки:', ', '.join(ccols) or '—')
        if cand_all.empty:
            print(f'candles_cache: для {symbol} строк НЕТ')
        else:
            if 'period' in cand_all.columns:
                print('candles_cache period -> строк:')
                print(cand_all.groupby('period').size().to_string())
            print('пример begin:', cand_all['begin'].head(3).tolist())
        print(f'futoi_data FIZ {symbol}: {len(fiz)} строк')

    if fiz.empty or cand_all.empty:
        return empty, empty

    cand_all['begin'] = _parse_begin(cand_all['begin'])
    cand_all = cand_all.dropna(subset=['begin'])
    if cand_all.empty:
        print('candles_cache: begin не распознан ни как дата, ни как эпоха')
        return empty, empty

    cand = cand_all
    if 'period' in cand_all.columns and cand_all['period'].nunique() > 1:
        scores = []
        for per, g in cand_all.groupby('period'):
            b = g['begin'].sort_values()
            if len(b) < 10:
                continue
            step = float(b.diff().dt.total_seconds().median())
            scores.append((abs(step - 300.0), per, step, len(b)))
        if scores:
            scores.sort()
            _, per, step, nb = scores[0]
            cand = cand_all[cand_all['period'] == per].copy()
            if verbose:
                print(f'выбран period={per}: шаг {step:.0f} c, баров {nb}')

    cand = cand.sort_values('begin').drop_duplicates('begin', keep='last')
    cand = cand.reset_index(drop=True)
    for k in ('open', 'high', 'low', 'close', 'volume'):
        if k in cand.columns:
            cand[k] = pd.to_numeric(cand[k], errors='coerce')
    if not {'high', 'low', 'close'}.issubset(cand.columns):
        print('candles_cache: нет колонок high/low/close')
        return empty, empty

    fiz['dt'] = pd.to_datetime(fiz['tradedate'].astype(str) + ' ' +
                               fiz['tradetime'].astype(str), errors='coerce')
    fiz = fiz.dropna(subset=['dt']).sort_values('dt')
    fiz = fiz.drop_duplicates('dt', keep='last').reset_index(drop=True)

    if 'trade_session_date' in fiz.columns:
        ss = fiz['trade_session_date'].astype(str).str.slice(0, 10)
        bad = ss.isin(['None', 'nan', 'NaT', ''])
        fiz['sess'] = ss.where(~bad, fiz['tradedate'].astype(str))
    else:
        fiz['sess'] = fiz['tradedate'].astype(str)

    # Снимок FUTOI в момент T относится к бару [T-5min, T] — как в app.py.
    fiz['target'] = fiz['dt'] - pd.Timedelta(minutes=5)
    m = pd.merge_asof(fiz.sort_values('target'), cand,
                      left_on='target', right_on='begin',
                      tolerance=pd.Timedelta(minutes=2), direction='nearest')
    m = m.dropna(subset=['high', 'low']).sort_values('dt').reset_index(drop=True)
    if verbose:
        print(f'сопоставлено FIZ-бар со свечой: {len(m)} из {len(fiz)}')
    if m.empty:
        return empty, cand

    if start:
        m = m[m['sess'] >= str(start)]
    if end:
        m = m[m['sess'] <= str(end)]
    return m.reset_index(drop=True), cand


# ---------------------------------------------------------------- сессии
def wq(values, weights, q):
    v = np.asarray(values, dtype=float)
    w = np.asarray(weights, dtype=float)
    ok = np.isfinite(v) & np.isfinite(w) & (w > 0)
    if not ok.any():
        return float('nan')
    v, w = v[ok], w[ok]
    i = np.argsort(v)
    v, w = v[i], w[i]
    cw = np.cumsum(w) / w.sum()
    return float(np.interp(q, cw, v))


def build_sessions(m):
    rows, bars = [], {}
    for sess, g in m.groupby('sess', sort=True):
        g = g.sort_values('dt').reset_index(drop=True)
        if len(g) < 3:
            continue
        ln = pd.to_numeric(g['pos_long_num'], errors='coerce')
        sn = pd.to_numeric(g['pos_short_num'], errors='coerce').abs()
        lc = pd.to_numeric(g['pos_long'], errors='coerce')
        sc = pd.to_numeric(g['pos_short'], errors='coerce').abs()

        d_la = ln.diff().fillna(0.0)
        d_sa = sn.diff().fillna(0.0)
        d_lc = lc.diff().fillna(0.0)
        d_sc = sc.diff().fillna(0.0)

        g = g.assign(d_la=d_la, d_sa=d_sa, d_lc=d_lc, d_sc=d_sc)
        bars[sess] = g

        rows.append({
            'sess': sess,
            't0': g['dt'].iloc[0], 't1': g['dt'].iloc[-1], 'bars': len(g),
            'high': float(g['high'].max()), 'low': float(g['low'].min()),
            'close': float(g['close'].iloc[-1]),
            'net_la': float(ln.iloc[-1] - ln.iloc[0]),
            'net_sa': float(sn.iloc[-1] - sn.iloc[0]),
            'net_lc': float(lc.iloc[-1] - lc.iloc[0]),
            'net_sc': float(sc.iloc[-1] - sc.iloc[0]),
            'gross_la': float(d_la.clip(lower=0).sum()),
            'gross_sa': float(d_sa.clip(lower=0).sum()),
        })
    s = pd.DataFrame(rows).sort_values('sess').reset_index(drop=True)
    if s.empty:
        return s, bars
    prev = s['close'].shift(1)
    tr = np.maximum(s['high'] - s['low'],
                    np.maximum((s['high'] - prev).abs(), (s['low'] - prev).abs()))
    s['atr'] = tr.rolling(14, min_periods=3).mean()
    s['atr'] = s['atr'].fillna(tr.expanding(min_periods=1).mean())
    # [NEW 2026-12-08 depth] Режим рынка: без него падение вниз по тренду
    # выдаётся за «обвал после набора лонгов».
    ema = s['close'].ewm(span=20, adjust=False).mean()
    s['regime'] = np.where(s['close'] >= ema, 'up', 'down')
    return s, bars


def zone_of(g, side, kind, atr):
    col = 'd_la' if side == 'long' else 'd_sa'
    p = g[g[col] > 0]
    if p.empty:
        return None
    if kind == 'day':
        return float(g['low'].min()), float(g['high'].max())
    if kind == 'open':
        return float(p['low'].min()), float(p['high'].max())
    if kind == 'core':
        lo = wq(p['close'], p[col], 0.25)
        hi = wq(p['close'], p[col], 0.75)
        if not np.isfinite(lo) or not np.isfinite(hi):
            return None
        return (min(lo, hi), max(lo, hi)) if hi > lo else (lo - 1e-6, hi + 1e-6)
    if kind == 'awap':
        a = wq(p['close'], p[col], 0.5)
        if not np.isfinite(a):
            return None
        band = 0.25 * float(atr if np.isfinite(atr) else (g['high'].max() - g['low'].min()))
        band = max(band, 1e-6)
        return a - band, a + band
    return None


# ---------------------------------------------------------------- прогон
def evaluate(s, bars, side, zone_kind, fwd, min_acc, pen_atr, mode):
    key_net = 'net_la' if side == 'long' else 'net_sa'
    key_gross = 'gross_la' if side == 'long' else 'gross_sa'
    growth = s[key_net] if mode == 'net' else s[key_gross]
    recs = []

    for i in range(len(s)):
        if i + fwd >= len(s):
            continue
        row = s.iloc[i]
        g = bars[row['sess']]
        z = zone_of(g, side, zone_kind, row['atr'])
        if z is None:
            continue
        zl, zh = z
        atr = float(row['atr']) if np.isfinite(row['atr']) else max(zh - zl, 1.0)
        pen = pen_atr * atr
        is_sig = bool(growth.iloc[i] > min_acc)

        # контрарианский пробой: лонги -> вниз, шорты -> вверх
        c_level = zl - pen if side == 'long' else zh + pen
        t_level = zh + pen if side == 'long' else zl - pen

        c_day = t_day = 0
        c_ts = t_ts = None
        c_ext = t_ext = np.nan
        for k in range(1, fwd + 1):
            fg = bars[s.iloc[i + k]['sess']]
            if side == 'long':
                hit_c = fg[fg['low'] < c_level]
                hit_t = fg[fg['high'] > t_level]
            else:
                hit_c = fg[fg['high'] > c_level]
                hit_t = fg[fg['low'] < t_level]
            if c_day == 0 and not hit_c.empty:
                c_day, c_ts = k, hit_c['dt'].iloc[0]
                c_ext = (c_level - hit_c['low'].min()) if side == 'long' \
                    else (hit_c['high'].max() - c_level)
            if t_day == 0 and not hit_t.empty:
                t_day, t_ts = k, hit_t['dt'].iloc[0]
                t_ext = (hit_t['high'].max() - t_level) if side == 'long' \
                    else (t_level - hit_t['low'].min())

        if c_day and not t_day:
            outcome = 'contrarian'
        elif t_day and not c_day:
            outcome = 'trend'
        elif c_day and t_day:
            outcome = 'both' if c_day <= t_day else 'both_trend_first'
        else:
            outcome = 'none'

        recs.append({
            'sess': row['sess'], 'side': side, 'signal': is_sig,
            'growth': float(growth.iloc[i]),
            'net_lc': row['net_lc'], 'net_sc': row['net_sc'],
            'i': i,
            'zone_lo': zl, 'zone_hi': zh, 'atr': atr, 'pen': pen,
            'zone_w': zh - zl, 'w_atr': (zh - zl) / atr if atr else np.nan,
            'regime': row.get('regime', 'n/a'),
            'close': row['close'],
            'contrarian_day': c_day, 'trend_day': t_day,
            'contrarian_ts': c_ts, 'trend_ts': t_ts,
            'contrarian_depth': c_ext, 'trend_depth': t_ext,
            'outcome': outcome,
        })
    return pd.DataFrame(recs)


def summarize(df, label):
    if df.empty:
        return {'group': label, 'n': 0}
    n = len(df)
    c = int((df['contrarian_day'] > 0).sum())
    t = int((df['trend_day'] > 0).sum())
    only_c = int((df['outcome'] == 'contrarian').sum())
    only_t = int((df['outcome'] == 'trend').sum())
    both = int(df['outcome'].str.startswith('both').sum())
    none = int((df['outcome'] == 'none').sum())
    dd = df.loc[df['contrarian_day'] > 0, 'contrarian_depth']
    return {
        'group': label, 'n': n,
        'contrarian_%': round(100 * c / n, 1),
        'trend_%': round(100 * t / n, 1),
        'only_contrarian_%': round(100 * only_c / n, 1),
        'only_trend_%': round(100 * only_t / n, 1),
        'both_%': round(100 * both / n, 1),
        'none_%': round(100 * none / n, 1),
        'med_day_to_contrarian': float(df.loc[df['contrarian_day'] > 0, 'contrarian_day'].median()) if c else np.nan,
        'med_depth_pts': round(float(dd.median()), 1) if len(dd) else np.nan,
        'mean_depth_pts': round(float(dd.mean()), 1) if len(dd) else np.nan,
        # [NEW 2026-12-08 depth] ширина зоны в ATR — контроль осмысленности теста
        'med_zone_w': round(float(df['zone_w'].median()), 1) if 'zone_w' in df else np.nan,
        'med_w_atr': round(float(df['w_atr'].median()), 2) if 'w_atr' in df else np.nan,
    }


def non_overlap(df, fwd):
    """[NEW 2026-12-08 depth] Соседние сигнальные дни делят одни и те же
    форвардные бары. Оставляем сигналы, разнесённые более чем на fwd сессий."""
    keep, last = [], -10 ** 9
    for _, r in df.sort_values('i').iterrows():
        if int(r['i']) > last + fwd:
            keep.append(r)
            last = int(r['i'])
    return pd.DataFrame(keep) if keep else df.iloc[0:0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--start', default=None)
    ap.add_argument('--end', default=None)
    ap.add_argument('--forward', type=int, default=3)
    ap.add_argument('--min-acc', type=float, default=0.0)
    ap.add_argument('--pen-atr', type=float, default=0.0)
    ap.add_argument('--mode', default='net', choices=['net', 'gross'])
    ap.add_argument('--zones', default='day,open,core,awap')
    ap.add_argument('--csv', default='fiz_zone_breach.csv')
    ap.add_argument('--sweep', action='store_true')
    ap.add_argument('--pen-sweep', action='store_true',
                    help='развёртка по глубине пробоя в ATR: 0 / 0.25 / 0.5 / 1.0')
    ap.add_argument('--non-overlap', action='store_true',
                    help='брать только неперекрывающиеся форвардные окна')
    a = ap.parse_args()

    m, cand = load(a.symbol, a.start, a.end)
    print('=' * 92)
    print(f'ТЕСТ: пробой зоны набора счетов физлиц · {a.symbol} · окно {a.forward} сессии')
    print('=' * 92)
    if m.empty:
        print('Нет совместных данных FUTOI(FIZ) + candles_cache(period=5). Тест невозможен.')
        return 1

    if len(cand):
        print(f'свечей в базе: {len(cand)}  '
              f'({cand["begin"].min():%Y-%m-%d} — {cand["begin"].max():%Y-%m-%d})')
    else:
        print('свечей в базе: 0')
    print(f'баров FIZ со свечой: {len(m)}  '
          f'({m["dt"].min():%Y-%m-%d %H:%M} — {m["dt"].max():%Y-%m-%d %H:%M})')

    s, bars = build_sessions(m)
    print(f'торговых сессий: {len(s)}')
    if len(s) < a.forward + 2:
        print('Сессий слишком мало для форвардного окна. Тест невозможен.')
        return 1
    print(f'сессии: {s["sess"].iloc[0]} — {s["sess"].iloc[-1]}')
    print(f'медианный ATR(14): {s["atr"].median():.1f} п.')
    print(f'рост счетов лонг  за сессию: медиана {s["net_la"].median():.0f}, '
          f'макс {s["net_la"].max():.0f}')
    print(f'рост счетов шорт  за сессию: медиана {s["net_sa"].median():.0f}, '
          f'макс {s["net_sa"].max():.0f}')

    all_recs, table = [], []
    for zk in [x.strip() for x in a.zones.split(',') if x.strip()]:
        for side in ('long', 'short'):
            df = evaluate(s, bars, side, zk, a.forward, a.min_acc, a.pen_atr, a.mode)
            if df.empty:
                continue
            df['zone'] = zk
            all_recs.append(df)
            sig = df[df['signal']]
            ctl = df[~df['signal']]
            table.append(summarize(sig, f'{zk:5s} {side:5s} СИГНАЛ'))
            table.append(summarize(ctl, f'{zk:5s} {side:5s} контроль'))

    if not all_recs:
        print('Сигналов не найдено.')
        return 1

    res = pd.concat(all_recs, ignore_index=True)
    print('\n' + '=' * 92)
    print(f'РЕЗУЛЬТАТЫ  (порог роста счетов > {a.min_acc:g}, '
          f'пробой засчитывается при уходе за зону более {a.pen_atr:g}·ATR)')
    print('=' * 92)
    t = pd.DataFrame(table)
    print(t.to_string(index=False))

    if a.sweep:
        print('\n' + '=' * 92)
        print('РАЗВЁРТКА ПО ПОРОГУ РОСТА СЧЕТОВ (зона open)')
        print('=' * 92)
        sweep = []
        for side in ('long', 'short'):
            base = evaluate(s, bars, side, 'open', a.forward, -1e18, a.pen_atr, a.mode)
            if base.empty:
                continue
            key = 'net_la' if side == 'long' else 'net_sa'
            pos = s[key][s[key] > 0]
            if pos.empty:
                continue
            for q in (0, 50, 75, 90):
                thr = float(np.percentile(pos, q)) if q else 0.0
                d = base[base['growth'] > thr]
                r = summarize(d, f'{side:5s} порог p{q} = {thr:.0f}')
                sweep.append(r)
        if sweep:
            print(pd.DataFrame(sweep).to_string(index=False))

    # [NEW 2026-12-08 depth] Пробой должен быть значимым, а не на один тик.
    if a.pen_sweep:
        print('\n' + '=' * 92)
        print('РАЗВЁРТКА ПО ГЛУБИНЕ ПРОБОЯ (зона open, порог роста счетов > 0)')
        print('=' * 92)
        pen_rows = []
        for side in ('long', 'short'):
            for pa in (0.0, 0.25, 0.5, 1.0):
                d = evaluate(s, bars, side, 'open', a.forward, 0.0, pa, a.mode)
                if d.empty:
                    continue
                sig = d[d['signal']]
                ctl = d[~d['signal']]
                if a.non_overlap:
                    sig = non_overlap(sig, a.forward)
                    ctl = non_overlap(ctl, a.forward)
                pen_rows.append(summarize(sig, f'{side:5s} {pa:4.2f}ATR СИГНАЛ'))
                pen_rows.append(summarize(ctl, f'{side:5s} {pa:4.2f}ATR контроль'))
        if pen_rows:
            pt = pd.DataFrame(pen_rows)
            cols = ['group', 'n', 'contrarian_%', 'trend_%', 'only_contrarian_%',
                    'only_trend_%', 'both_%', 'none_%', 'med_zone_w', 'med_w_atr',
                    'med_depth_pts']
            print(pt[[c for c in cols if c in pt.columns]].to_string(index=False))

        print('\n' + '=' * 92)
        print('РАЗБИВКА ПО РЕЖИМУ РЫНКА (зона open, 0.5·ATR, неперекрывающиеся окна)')
        print('=' * 92)
        reg_rows = []
        for side in ('long', 'short'):
            d = evaluate(s, bars, side, 'open', a.forward, 0.0, 0.5, a.mode)
            if d.empty:
                continue
            for reg in ('up', 'down'):
                sub = d[d['regime'] == reg]
                sig = non_overlap(sub[sub['signal']], a.forward)
                ctl = non_overlap(sub[~sub['signal']], a.forward)
                reg_rows.append(summarize(sig, f'{side:5s} {reg:4s} СИГНАЛ'))
                reg_rows.append(summarize(ctl, f'{side:5s} {reg:4s} контроль'))
        if reg_rows:
            rt = pd.DataFrame(reg_rows)
            cols = ['group', 'n', 'only_contrarian_%', 'only_trend_%',
                    'both_%', 'none_%', 'med_depth_pts']
            print(rt[[c for c in cols if c in rt.columns]].to_string(index=False))

    print('\n' + '=' * 92)
    print('ПОСЛЕДНИЕ СИГНАЛЫ (зона open)')
    print('=' * 92)
    show = res[(res['zone'] == 'open') & (res['signal'])].tail(20)
    if show.empty:
        print('нет сигналов при текущем пороге')
    else:
        v = show[['sess', 'side', 'growth', 'zone_lo', 'zone_hi',
                  'contrarian_day', 'trend_day', 'contrarian_depth', 'outcome']].copy()
        for c in ('zone_lo', 'zone_hi', 'contrarian_depth'):
            v[c] = v[c].round(1)
        print(v.to_string(index=False))

    res.to_csv(a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {Path(a.csv).resolve()}')

    n_sig = int(((res['zone'] == 'open') & res['signal']).sum())
    print('\n' + '=' * 92)
    print('ВЫВОД')
    print('=' * 92)
    print('Сравнивайте строки СИГНАЛ и контроль по колонке contrarian_%:')
    print('преимущество есть только если у сигнала доля контрарианских пробоев')
    print('ЗАМЕТНО выше, чем у контроля, и only_contrarian_% заметно выше only_trend_%.')
    print(f'Наблюдений в группе open/сигнал (обе стороны): {n_sig}')
    if n_sig < 30:
        print('ВНИМАНИЕ: выборка мала (<30). Любые проценты неустойчивы,')
        print('вывод о наличии закономерности делать нельзя.')
    print('Соседние сигнальные дни дают перекрывающиеся форвардные окна —')
    print('проценты по ним завышают уверенность; смотрите CSV и разнесённые даты.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
