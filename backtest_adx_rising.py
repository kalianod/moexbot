#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_adx_rising.py  [NEW 2026-12-18]

Идея пользователя: при РОСТЕ ADX входить только по тренду.
Существующие тесты проекта фильтруют по УРОВНЮ (adx >= 20/25), роста нет нигде.

Аддитивно: ничего в проекте не меняется. Существующая calculate_adx берётся
из backtest_adx_filters.py разбором AST (чтобы использовать проектный код
буквально и не запускать чужой тест при импорте). Рядом добавлен классический
Уайлдер — в проекте сглаживание упрощено до rolling sum, значения отличаются.

Логика входа/выхода воспроизводит backtest_real_config.py:
  сигнал с prev_bar, вход на open текущего бара +- SLIPPAGE_POINTS,
  трейлинг-стоп только подтягивается, выход по пробою стопа -+ SLIPPAGE,
  EOD-закрытие, MAX_POSITIONS=1, kill-switch после MAX_DAILY_LOSSES убытков.
Издержки эталона: POINT_COST=1.0, COMMISSION=15.0 RUB, SLIPPAGE_POINTS=2.0.
COMMISSION в проекте расходится (1/10/15) — взят real_config, это выбор.

EOD-условие эталона (hour>=18 and minute>=55) сохранено как есть, хотя
срабатывает только в :55-:59 — это дефект эталона, не исправляю.

Выбор периода/порога — по train, проверка на test, интервалы с поправкой
Бонферрони на число конфигураций.
"""
from __future__ import annotations

import argparse
import ast
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

BASE = Path(__file__).resolve().parent
DB = BASE / 'futoi.db'
SRC_ADX = BASE / 'backtest_adx_filters.py'

# [NEW] константы взяты из backtest_real_config.py, не выдуманы
POINT_COST = 1.0
COMMISSION = 15.0
SLIPPAGE_POINTS = 2.0
MAX_POSITIONS = 1
MAX_DAILY_LOSSES = 2
SL_POINTS = 100.0
TRAIL_POINTS = 150.0
ATR_PERIOD = 14
TRAIL_MULT = 1.0

FILTERS = ('none', 'level', 'rising', 'rising+level',
           'trend_di', 'rising+trend_di', 'trend_sma')


def load_project_adx():
    """[NEW] Берёт calculate_adx из проектного файла через AST, без импорта модуля."""
    tree = ast.parse(SRC_ADX.read_text(encoding='utf-8'))
    node = next((n for n in tree.body
                 if isinstance(n, ast.FunctionDef) and n.name == 'calculate_adx'), None)
    if node is None:
        raise RuntimeError('calculate_adx не найдена в backtest_adx_filters.py')
    ns = {'np': np, 'pd': pd}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SRC_ADX), 'exec'), ns)
    return ns['calculate_adx']


def adx_wilder(df, period=14):
    """[NEW] Классический ADX Уайлдера: рекурсивное сглаживание, не rolling sum."""
    d = df.copy()
    h, l, c = d['high'].to_numpy(float), d['low'].to_numpy(float), d['close'].to_numpy(float)
    n = len(c)
    pc = np.roll(c, 1); pc[0] = c[0]
    ph = np.roll(h, 1); ph[0] = h[0]
    pl = np.roll(l, 1); pl[0] = l[0]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    up, dn = h - ph, pl - l
    pdm = np.where((up > dn) & (up > 0), up, 0.0)
    mdm = np.where((dn > up) & (dn > 0), dn, 0.0)
    tr[0] = pdm[0] = mdm[0] = np.nan
    a = 1.0 / period
    ts = np.full(n, np.nan); ps = np.full(n, np.nan); ms = np.full(n, np.nan)
    if n > period:
        ts[period] = np.nansum(tr[1:period + 1])
        ps[period] = np.nansum(pdm[1:period + 1])
        ms[period] = np.nansum(mdm[1:period + 1])
        for i in range(period + 1, n):
            ts[i] = ts[i - 1] - ts[i - 1] * a + tr[i]
            ps[i] = ps[i - 1] - ps[i - 1] * a + pdm[i]
            ms[i] = ms[i - 1] - ms[i - 1] * a + mdm[i]
    with np.errstate(divide='ignore', invalid='ignore'):
        pdi = 100 * ps / ts
        mdi = 100 * ms / ts
        dx = 100 * np.abs(pdi - mdi) / (pdi + mdi)
    adx = np.full(n, np.nan)
    start = 2 * period
    if n > start:
        adx[start] = np.nanmean(dx[period:start + 1])
        for i in range(start + 1, n):
            adx[i] = (adx[i - 1] * (period - 1) + dx[i]) / period
    d['plus_di'], d['minus_di'], d['adx'] = pdi, mdi, adx
    return d


def load(symbol):
    c = sqlite3.connect(str(DB))
    k = pd.read_sql_query(
        "SELECT begin, open, high, low, close FROM candles_cache "
        "WHERE symbol=? AND period='5min' ORDER BY begin", c, params=[symbol],
        parse_dates=['begin'])
    s = pd.read_sql_query(
        "SELECT bar_ts, direction FROM squeeze_events WHERE symbol=? ORDER BY bar_ts",
        c, params=[symbol], parse_dates=['bar_ts'])
    c.close()
    if k.empty:
        return None, None
    # как в эталоне: сигнал привязан к бару, закончившемуся в bar_ts
    s['begin'] = s['bar_ts'] - pd.Timedelta(minutes=5)
    return k.reset_index(drop=True), s


def arrays(k, s):
    o = k['open'].to_numpy(float); h = k['high'].to_numpy(float)
    l = k['low'].to_numpy(float); c = k['close'].to_numpy(float)
    bt = k['begin']
    day = bt.dt.date.to_numpy()
    eod = ((bt.dt.hour >= 18) & (bt.dt.minute >= 55)).to_numpy()  # условие эталона
    sigL = np.zeros(len(k), bool); sigS = np.zeros(len(k), bool)
    idx = {t: i for i, t in enumerate(bt)}
    for _, r in s.iterrows():
        i = idx.get(r['begin'])
        if i is None:
            continue
        if r['direction'] == 'LONG':
            sigL[i] = True
        else:
            sigS[i] = True
    prev = c[:-1]
    tr = np.maximum(h[1:] - l[1:],
                    np.maximum(np.abs(h[1:] - prev), np.abs(l[1:] - prev)))
    atr = np.concatenate([[np.nan], pd.Series(tr).rolling(ATR_PERIOD).mean().to_numpy()])
    atr = np.nan_to_num(atr, nan=100.0)
    sma = pd.Series(c).rolling(50).mean().to_numpy()
    return o, h, l, c, day, eod, sigL, sigS, atr, sma


def simulate(o, h, l, c, day, eod, sigL, sigS, atr, sma,
             adx, pdi, mdi, flt, thr, sl_mode, sl_mult, lo, hi):
    """Возвращает список pnl закрытых сделок. Логика — из backtest_real_config."""
    trades = []
    pos = None
    daily_losses = 0
    cur_day = None
    stop_today = False
    for i in range(max(1, lo), min(hi, len(c))):
        p = i - 1
        if cur_day != day[i]:
            cur_day = day[i]; daily_losses = 0; stop_today = False
        if stop_today:
            continue
        if pos is None:
            direction = 'LONG' if sigL[p] else ('SHORT' if sigS[p] else None)
            if direction is not None:
                a, ap = adx[p], (adx[p - 1] if p >= 1 else np.nan)
                ok = True
                if flt in ('level', 'rising+level'):
                    ok = ok and np.isfinite(a) and a >= thr
                if flt in ('rising', 'rising+level', 'rising+trend_di'):
                    ok = ok and np.isfinite(a) and np.isfinite(ap) and a > ap
                if flt in ('trend_di', 'rising+trend_di'):
                    ok = ok and np.isfinite(pdi[p]) and np.isfinite(mdi[p]) and (
                        pdi[p] > mdi[p] if direction == 'LONG' else mdi[p] > pdi[p])
                if flt == 'trend_sma':
                    ok = ok and np.isfinite(sma[p]) and (
                        c[p] > sma[p] if direction == 'LONG' else c[p] < sma[p])
                if ok:
                    if sl_mode == 'ATR':
                        sl_d = atr[p] * sl_mult; tr_d = sl_d * TRAIL_MULT
                    else:
                        sl_d = SL_POINTS; tr_d = TRAIL_POINTS
                    ep = o[i] + SLIPPAGE_POINTS if direction == 'LONG' else o[i] - SLIPPAGE_POINTS
                    pos = {'d': direction, 'e': ep, 'tr': tr_d, 'x': ep,
                           'sl': ep - sl_d if direction == 'LONG' else ep + sl_d}
        if pos is not None:
            d = pos['d']; exited = False
            if eod[i]:
                xp = c[i] - SLIPPAGE_POINTS if d == 'LONG' else c[i] + SLIPPAGE_POINTS
                exited = True
            elif d == 'LONG':
                pos['x'] = max(pos['x'], h[i])
                pos['sl'] = max(pos['sl'], pos['x'] - pos['tr'])
                if l[i] <= pos['sl']:
                    xp = pos['sl'] - SLIPPAGE_POINTS; exited = True
            else:
                pos['x'] = min(pos['x'], l[i])
                pos['sl'] = min(pos['sl'], pos['x'] + pos['tr'])
                if h[i] >= pos['sl']:
                    xp = pos['sl'] + SLIPPAGE_POINTS; exited = True
            if exited:
                pnl = ((xp - pos['e']) if d == 'LONG' else (pos['e'] - xp)) * POINT_COST - COMMISSION
                trades.append(pnl)
                if pnl < 0:
                    daily_losses += 1
                    if daily_losses >= MAX_DAILY_LOSSES:
                        stop_today = True
                pos = None
    return np.asarray(trades, float)


def metrics(v):
    if not len(v):
        return dict(n=0, win=0.0, total=0.0, per=0.0, dd=0.0)
    eq = np.cumsum(v)
    dd = float(np.max(np.maximum.accumulate(eq) - eq)) if len(eq) else 0.0
    return dict(n=len(v), win=100 * float((v > 0).mean()), total=float(v.sum()),
                per=float(v.mean()), dd=dd)


def boot_ci(v, alpha, B=2500, seed=7):
    if len(v) < 3:
        return (float('nan'), float('nan'))
    rng = np.random.default_rng(seed)
    bs = rng.choice(v, size=(B, len(v)), replace=True).mean(axis=1)
    return tuple(np.percentile(bs, [100 * alpha / 2, 100 * (1 - alpha / 2)]))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='SiZ6')
    ap.add_argument('--periods', default='7,14,20,28')
    ap.add_argument('--thrs', default='20,25')
    ap.add_argument('--smooth', default='rolling,wilder')
    ap.add_argument('--sl-mode', default='FIXED', choices=['FIXED', 'ATR'])
    ap.add_argument('--sl-mult', type=float, default=5.0)
    ap.add_argument('--train', type=float, default=0.6)
    ap.add_argument('--csv', default='adx_rising_grid.csv')
    a = ap.parse_args()

    k, s = load(a.symbol)
    if k is None:
        print('нет свечей'); return 1
    o, h, l, c, day, eod, sigL, sigS, atr, sma = arrays(k, s)
    cut = int(len(k) * a.train)
    print(f'{a.symbol}: баров {len(k)}, сигналов LONG {int(sigL.sum())} / SHORT {int(sigS.sum())}')
    print(f'издержки эталона: {COMMISSION:g} RUB + {SLIPPAGE_POINTS:g} п. слиппедж, '
          f'sl_mode={a.sl_mode}' + (f' x{a.sl_mult:g}' if a.sl_mode == 'ATR' else
                                    f' sl={SL_POINTS:g}/trail={TRAIL_POINTS:g}'))
    print(f'train/test граница: {k["begin"].iloc[cut]}  (train {cut} баров, test {len(k)-cut})')

    proj_adx = load_project_adx()
    periods = [int(x) for x in a.periods.split(',')]
    thrs = [float(x) for x in a.thrs.split(',')]
    smooths = [x.strip() for x in a.smooth.split(',')]
    base = k[['high', 'low', 'close']].copy()

    cache = {}
    for sm in smooths:
        for per in periods:
            d = proj_adx(base, per) if sm == 'rolling' else adx_wilder(base, per)
            cache[(sm, per)] = (d['adx'].to_numpy(float),
                                d['plus_di'].to_numpy(float),
                                d['minus_di'].to_numpy(float))
    nconf = len(smooths) * len(periods) * len(thrs) * len(FILTERS)
    alpha = 0.05 / max(1, nconf)
    print(f'конфигураций {nconf}, альфа Бонферрони {alpha:.5f}\n')

    rows = []
    for sm in smooths:
        for per in periods:
            adx, pdi, mdi = cache[(sm, per)]
            for thr in thrs:
                for flt in FILTERS:
                    if flt in ('none', 'rising', 'trend_di', 'trend_sma') and thr != thrs[0]:
                        continue  # порог не влияет на эти фильтры — не дублируем
                    v = simulate(o, h, l, c, day, eod, sigL, sigS, atr, sma,
                                 adx, pdi, mdi, flt, thr, a.sl_mode, a.sl_mult, 1, len(c))
                    if not len(v):
                        continue
                    # train/test по времени входа: пересчёт с границами
                    vtr = simulate(o, h, l, c, day, eod, sigL, sigS, atr, sma,
                                   adx, pdi, mdi, flt, thr, a.sl_mode, a.sl_mult, 1, cut)
                    vte = simulate(o, h, l, c, day, eod, sigL, sigS, atr, sma,
                                   adx, pdi, mdi, flt, thr, a.sl_mode, a.sl_mult, cut, len(c))
                    m, mtr, mte = metrics(v), metrics(vtr), metrics(vte)
                    lo, hi = boot_ci(v, alpha)
                    rows.append({'сглаж': sm, 'период': per, 'порог': thr, 'фильтр': flt,
                                 'сделок': m['n'], 'побед_%': round(m['win'], 1),
                                 'итог_руб': round(m['total']), 'на_сделку': round(m['per'], 1),
                                 'maxDD': round(m['dd']),
                                 'train': round(mtr['per'], 1) if mtr['n'] else None,
                                 'test': round(mte['per'], 1) if mte['n'] else None,
                                 'train_n': mtr['n'], 'test_n': mte['n'],
                                 'CI_низ': round(lo, 1), 'CI_верх': round(hi, 1),
                                 'значимо': 'да' if lo > 0 or hi < 0 else 'нет'})
    g = pd.DataFrame(rows)
    if g.empty:
        print('сделок нет ни в одной конфигурации'); return 1

    print('=== БАЗА ДЛЯ СРАВНЕНИЯ С ПРОЕКТОМ: период 14, порог 20 ===')
    b = g[(g['период'] == 14) & (g['порог'] == thrs[0])]
    print(b.to_string(index=False) if not b.empty else 'нет строк при периоде 14')

    print('\n=== ЛУЧШЕЕ ПО TRAIN И ЕГО ПРОВЕРКА НА TEST ===')
    picks = []
    for sm in smooths:
        sub = g[(g['сглаж'] == sm)].dropna(subset=['train'])
        if sub.empty:
            continue
        best = sub.loc[sub['train'].idxmax()]
        picks.append(best)
    if picks:
        print(pd.DataFrame(picks)[['сглаж', 'период', 'порог', 'фильтр', 'сделок',
                                   'train', 'test', 'test_n', 'на_сделку',
                                   'CI_низ', 'CI_верх', 'значимо']].to_string(index=False))

    print(f'\n=== ЗНАЧИМЫХ С ПОПРАВКОЙ: {int((g["значимо"]=="да").sum())} из {len(g)} ===')
    sig = g[g['значимо'] == 'да']
    if not sig.empty:
        print(sig.to_string(index=False))

    print('\n=== РОСТ ПРОТИВ УРОВНЯ (усреднение по периодам и порогам) ===')
    piv = g.groupby(['сглаж', 'фильтр'])[['на_сделку', 'сделок', 'побед_%']].mean().round(1)
    print(piv.to_string())

    g.to_csv(BASE / a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {BASE / a.csv}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
