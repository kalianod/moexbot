#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
build_flow_page.py  [NEW 2026-12-19]

Собирает автономную страницу fiz_trades.html: поток ордеров физиков и юрлиц,
сделки против толпы, оптимизация тейка, варианты по юрлицам с контролем beta.

Аддитивно: существующие генераторы и бэктесты не меняются, функции берутся
из них импортом. Данные только из futoi.db.

Исправлен дефект прежней страницы: итог сессии рисовался на её ПЕРВОМ баре,
из-за чего объём выглядел доступным раньше, чем был известен. Теперь столбец
стоит на ПОСЛЕДНЕМ баре сессии, а внутри сессии показана линия накопления.
"""
from __future__ import annotations
import argparse, json, sqlite3
from pathlib import Path
import numpy as np
import pandas as pd

from backtest_fiz_fade_tp import load, session_table, simulate, simulate_option
from backtest_yur_variants import (session_map, yur_sessions, whale_events,
                                   daily_variants, event_variants, exit_trade_full)
import fiz_tp_sweep as fts
from fiz_tp_sweep import sweep, pick, TPS
from backtest_fiz_net_basis import add_bases, simulate_custom
from backtest_fiz_netpos_veto import run as veto_run
from backtest_fiz_ticks import spec as fetch_spec

BASE = Path(__file__).resolve().parent
DB = BASE / 'futoi.db'


def _clean(d):
    out = []
    for r in d.to_dict('records'):
        o = {}
        for k, v in r.items():
            if v is None: o[k] = None
            elif isinstance(v, (bool, np.bool_)): o[k] = bool(v)
            elif isinstance(v, (int, np.integer)): o[k] = int(v)
            elif isinstance(v, (float, np.floating)):
                f = float(v); o[k] = f if np.isfinite(f) else None
            elif isinstance(v, str): o[k] = v
            else: o[k] = str(v)
        out.append(o)
    return out


def _q(v):
    """[FIX price-precision] Округление цен с адаптивной точностью.

    Прежнее round(float(x)) схлопывало цены до целых: для Si с шагом 1.0 это
    точно, но для CR с шагом 0.001 превращало 12.385 в 12, а 12.99 в 13, из-за
    чего график становился квадратной волной, вход равнялся выходу, а pnl
    сводился к издержкам. Если колонка целиком целая — оставляем 0 знаков
    (поведение для Si не меняется), иначе 4 знака."""
    arr = np.asarray(v, dtype=float)
    nd = 0 if np.allclose(arr, np.round(arr)) else 4
    return [round(float(x), nd) for x in arr]

import backtest_yur_variants as _yv
_yv.WHALE_TABLE = 'trubin_whale_flow_causal'  # [causal] события без заглядывания вперёд

def pack(sym):
    m = load(sym)
    if m.empty: return None
    c = sqlite3.connect(f'file:{DB}?mode=ro', uri=True)
    k = pd.read_sql_query("SELECT begin, open, volume FROM candles_cache "
                          "WHERE symbol=? AND period='5min'", c, params=[sym])
    c.close()
    k['begin'] = pd.to_datetime(k['begin'], errors='coerce')
    m = m.merge(k, on='begin', how='left', suffixes=('', '_k'))
    m['open'] = pd.to_numeric(m['open'], errors='coerce').fillna(m['close'])
    m['volume'] = pd.to_numeric(m['volume'], errors='coerce').fillna(0)
    m = m.sort_values('dt').reset_index(drop=True)
    st = add_bases(m, session_table(m))   # [NEW netpos] добавлены buy_net/sell_net
    pos = {s: (int(g.index[0]), int(g.index[-1])) for s, g in m.groupby('sess', sort=True)}
    try:
        smap = session_map(sym); ys = yur_sessions(sym, smap)
    except Exception:
        ys = pd.DataFrame()
    sess = []
    for _, r in st.iterrows():
        bi, ei = pos[r['sess']]
        row = {'s': r['sess'], 'bi': bi, 'ei': ei,
               'buy': round(float(r['buy_plus']), 1), 'sell': round(float(r['sell_plus']), 1),
               'bn': round(float(r['buy_net']), 1), 'sn': round(float(r['sell_net']), 1)}
        if not ys.empty and r['sess'] in ys.index:
            g = ys.loc[r['sess']]
            row.update(yl=float(g['d_yur_long']), ys=float(g['d_yur_short']),
                       yln=float(g['d_yur_long_num']), ysn=float(g['d_yur_short_num']), clean=1)
        else:
            row.update(yl=None, ys=None, yln=None, ysn=None, clean=0)
        sess.append(row)
    ev = []
    for side in ('yur_short', 'yur_long'):
        try: e = whale_events(sym, side)
        except Exception: continue
        for _, r in e.iterrows():
            i = int(m['dt'].searchsorted(r['bar_ts']))
            if i >= len(m): continue
            ev.append({'i': i, 'side': side,
                       'cnt': float(r['d_cnt']) if pd.notna(r['d_cnt']) else None,
                       'num': float(r['d_num']) if pd.notna(r['d_num']) else None,
                       'ratio': float(r['ratio']) if pd.notna(r['ratio']) else None})
    ev.sort(key=lambda x: x['i'])
    _sv=_yv.WHALE_TABLE; _yv.WHALE_TABLE='trubin_whale_flow'; evl=[]
    for sd in ('yur_short','yur_long'):
        try: e=whale_events(sym,sd)
        except Exception: continue
        for _,r in e.iterrows():
            i=int(m['dt'].searchsorted(r['bar_ts']))
            if i<len(m): evl.append({'i':i,'side':sd,'cnt':float(r['d_cnt']),'num':float(r['d_num']),'ratio':None})
    _yv.WHALE_TABLE=_sv; evl.sort(key=lambda x:x['i'])
    blob = {'t': (m['dt'].astype('int64') // 10**9).tolist(),
            'o': _q(m['open']), 'h': _q(m['high']),
            'l': _q(m['low']), 'c': _q(m['close']),
            'v': [int(x) for x in m['volume']],
            'dla': [0 if not np.isfinite(x) else round(float(x)) for x in m['d_la']],
            'dsa': [0 if not np.isfinite(x) else round(float(x)) for x in m['d_sa']],
            'sessions': sess, 'events': ev, 'events_legacy': evl}
    return blob, m, st



def _schedule(m, st, ev, tp, window, cost, rule, no_overlap, min_ratio=0):
    """[FIX matched] Расписание входов: индексы входа и выхода.

    Жадный режим «одна позиция» освобождает слот в момент выхода, а выходы у
    лонга и шорта разные, поэтому у контроля со своим расписанием получались
    ДРУГИЕ бары входа. Сравнение превращалось в сравнение разных выборок."""
    sess = list(st['sess'])
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    has_open = 'open' in m.columns
    out, busy = [], -1
    for _, r in ev.iterrows():
        if min_ratio > 0 and not (pd.notna(r['ratio']) and r['ratio'] >= min_ratio):
            continue
        pos = int(m['dt'].searchsorted(r['bar_ts']))
        start = pos + 1
        if start >= len(m) - 1:
            continue
        if no_overlap and start <= busy:
            continue
        sname = m.loc[start, 'sess']
        if sname not in idx_last:
            continue
        i = sess.index(sname)
        end = idx_last[sess[min(i + window, len(sess) - 1)]]
        if end <= start:
            continue
        direction = ('short' if r['side'] == 'yur_short' else 'long') if rule == 'follow' else \
                    ('long' if r['side'] == 'yur_short' else 'short')
        entry = float(m.loc[start, 'open'] if has_open else m.loc[start, 'close'])
        pnl, reason, mae, jx = exit_trade_full(m, start, end, entry, direction, tp, cost)
        busy = jx
        out.append({'st': start, 'en': end, 'si': i, 'sess': sname, 'dir': direction,
                    'pnl': pnl, 'reason': reason, 'mae': mae})
    return out


def _forced(m, sched, direction, tp, cost):
    """[FIX matched] Те же входы и то же окно, направление задано принудительно."""
    has_open = 'open' in m.columns
    out = []
    for t in sched:
        entry = float(m.loc[t['st'], 'open'] if has_open else m.loc[t['st'], 'close'])
        pnl, reason, mae, jx = exit_trade_full(m, t['st'], t['en'], entry, direction, tp, cost)
        out.append({'si': t['si'], 'sess': t['sess'], 'dir': direction,
                    'pnl': pnl, 'reason': reason, 'mae': mae})
    return out



def _pool(m, st, ev, tp, window, cost):
    """[FIX null] Предрасчёт по каждому событию: вход, окно, PnL шорта и лонга.

    Прежний «контроль шорт в те же входы» был тавтологией: сигнал и так всегда
    шорт, поэтому строки совпадали до знака и разница 0.0 ничего не доказывала."""
    sess = list(st['sess'])
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    has_open = 'open' in m.columns
    rows = []
    for _, r in ev.iterrows():
        pos = int(m['dt'].searchsorted(r['bar_ts']))
        start = pos + 1
        if start >= len(m) - 1:
            continue
        sname = m.loc[start, 'sess']
        if sname not in idx_last:
            continue
        i = sess.index(sname)
        end = idx_last[sess[min(i + window, len(sess) - 1)]]
        if end <= start:
            continue
        entry = float(m.loc[start, 'open'] if has_open else m.loc[start, 'close'])
        ps, rs, _, jxs = exit_trade_full(m, start, end, entry, 'short', tp, cost)
        pl, rl, _, jxl = exit_trade_full(m, start, end, entry, 'long', tp, cost)
        rows.append({'st': start, 'si': i, 'ps': ps, 'pl': pl, 'jxs': jxs,
                     'jxl': jxl, 'rs': rs, 'rl': rl, 'side': r['side']})
    return rows


def _mean_pool(pool, idxs, direction, no_overlap):
    key, jk, rk = ('ps', 'jxs', 'rs') if direction == 'short' else ('pl', 'jxl', 'rl')
    busy, vals, hits = -1, [], 0
    for k in sorted(idxs):
        t = pool[k]
        if no_overlap and t['st'] <= busy:
            continue
        busy = t[jk]; vals.append(t[key])
        if t[rk] == 'take':
            hits += 1
    if not vals:
        return float('nan'), 0, 0.0
    return float(np.mean(vals)), len(vals), 100.0 * hits / len(vals)


def _rand_null(pool, n_pick, direction, no_overlap, observed, n_perm=400, seed=7):
    """[FIX null] Ноль: столько же входов, но выбранных СЛУЧАЙНО из всех событий.

    Отвечает на вопрос, даёт ли отбор по стороне юрлиц что-то поверх случайного
    момента с тем же направлением. p_value — доля нулевых выборок не хуже
    наблюдённой; меньше 0.05 значит отбор действительно что-то даёт."""
    rng = np.random.default_rng(seed)
    N = len(pool)
    means, counts = [], []
    for _ in range(n_perm):
        idxs = rng.choice(N, size=min(n_pick, N), replace=False)
        mu, c, _h = _mean_pool(pool, idxs, direction, no_overlap)
        if np.isfinite(mu):
            means.append(mu); counts.append(c)
    if not means:
        return {}
    a = np.asarray(means)
    return {'null_среднее': round(float(a.mean()), 1),
            'null_низ': round(float(np.percentile(a, 2.5)), 1),
            'null_верх': round(float(np.percentile(a, 97.5)), 1),
            'p_value': round(float((a >= observed).mean()), 3),
            'null_сделок': int(np.median(counts))}

def _stat(rows, cut):
    if not rows:
        return None
    d = pd.DataFrame(rows)
    v = d['pnl'].to_numpy(float)
    tr = d[d['si'] < cut]['pnl'].to_numpy(float)
    te = d[d['si'] >= cut]['pnl'].to_numpy(float)
    return {'сделок': len(d), 'тейк_%': round(100 * (d['reason'] == 'take').mean(), 1),
            'итог_п': round(v.sum()), 'на_сделку': round(v.mean(), 1),
            'train': round(tr.mean(), 1) if len(tr) else None,
            'test': round(te.mean(), 1) if len(te) else None,
            'худшая': round(v.min())}


def _daily_both(m, st, ys, tp, window, warm, cost, fiz_mult, metric, rule, mult):
    """[FIX both-sides] Суточные правила с независимыми сторонами физиков.

    Проектная daily_variants берёт одну сторону на сессию через elif, поэтому
    таблица расходилась с графиком (veto 23 против 25). Здесь обе стороны."""
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    sess = list(st['sess'])
    col = 'd_yur_short' if metric == 'cnt' else 'd_yur_short_num'
    coll = 'd_yur_long' if metric == 'cnt' else 'd_yur_long_num'
    hs, hl, out = [], [], []
    for i, sname in enumerate(sess):
        sv = float(ys[col].get(sname, np.nan))
        lv = float(ys[coll].get(sname, np.nan))
        if i >= warm and np.isfinite(sv) and np.isfinite(lv):
            thr_s = (np.mean(np.abs(hs)) * mult) if (mult > 0 and hs) else 0.0
            thr_l = (np.mean(np.abs(hl)) * mult) if (mult > 0 and hl) else 0.0
            dirs = []
            if st['buy_plus'].iloc[i] > st['buy_plus'].iloc[:i].mean() * fiz_mult:
                dirs.append('short')
            if st['sell_plus'].iloc[i] > st['sell_plus'].iloc[:i].mean() * fiz_mult:
                dirs.append('long')
            # [FIX standalone] follow/fade — самостоятельный сигнал юрлиц, он не
            # должен требовать сигнала физиков. Прежняя версия крутила их внутри
            # цикла по сторонам FIZ и теряла сессии без сигнала физиков:
            # follow показывал 26 сделок вместо 54.
            if rule in ('follow', 'fade'):
                pairs = [(None, None)]
                if sv > thr_s:
                    pairs = [(None, 'short' if rule == 'follow' else 'long')]
                elif lv > thr_l:
                    pairs = [(None, 'long' if rule == 'follow' else 'short')]
            else:
                pairs = [(d, None) for d in dirs]
            for fiz_dir, fixed in pairs:
                direction = fixed
                if direction is None:
                    if rule == 'confirm_fiz':
                        agree = (sv > thr_s) if fiz_dir == 'short' else (lv > thr_l)
                        direction = fiz_dir if agree else None
                    elif rule == 'veto_fiz':
                        against = (lv > thr_l) if fiz_dir == 'short' else (sv > thr_s)
                        direction = None if against else fiz_dir
                if not direction:
                    continue
                start = idx_last[sname]
                end = idx_last[sess[min(i + window, len(sess) - 1)]]
                entry = float(m.loc[start, 'close'])
                pnl, reason, mae, jx = exit_trade_full(m, start, end, entry, direction, tp, cost)
                out.append({'si': i, 'sess': sname, 'dir': direction,
                            'pnl': pnl, 'reason': reason, 'mae': mae})
        if np.isfinite(sv): hs.append(sv)
        if np.isfinite(lv): hl.append(lv)
    return out

def reference(m, st, ms=1.0, medrange=None, spx=1.0):
    """[FIX scale-all] Тейк и издержки в ШАГАХ, перевод через minstep.
   Прежняя версия брала 300 в единицах цены: для юаня это 300000 шагов,
    цель недостижима, и эталон состоял из одних издержек."""
    r = {}
    tp_px, cost_px = 300.0 * ms, 3.0 * ms
    # [FIX ref-money] итоги переводятся в рубли: у юаня pnl в единицах цены
    # порядка 0.04, и round() схлопывал их в ноль
    k2 = spx / ms
    for col, d, lab in (('buy_plus', 'short', 'buy'), ('sell_plus', 'long', 'sell')):
        f = simulate(m, st, col, d, tp_px, 0, 3, 1.2, 5, False, cost_px)
        r[lab] = {'n': len(f), 'sum': round(float(f['pnl'].sum()) * k2) if len(f) else 0}
    r['total'] = {'n': r['buy']['n'] + r['sell']['n'], 'sum': r['buy']['sum'] + r['sell']['sum']}
    # [NEW netpos] эталон для базы «нетто по открытым»: среднее только по
    # положительным дням, поэтому планка выше и сигналов реже
    stn = add_bases(m, st)
    nb = simulate_custom(m, stn, 'buy_net', 'short', tp_px, 3, 1.2, 5, cost_px, 'positive')
    ns = simulate_custom(m, stn, 'sell_net', 'long', tp_px, 3, 1.2, 5, cost_px, 'positive')
    r['netpos'] = {'n': len(nb) + len(ns),
                   'sum': round((float(nb['pnl'].sum() if len(nb) else 0)
                                 + float(ns['pnl'].sum() if len(ns) else 0)) * k2)}
    # безразмерный тейк 0.3 медианного размаха сессии — переносится между контрактами
    if medrange:
        ftp = 0.3 * medrange
        fb = simulate_custom(m, stn, 'buy_net', 'short', ftp, 3, 1.2, 5, cost_px, 'positive')
        fs = simulate_custom(m, stn, 'sell_net', 'long', ftp, 3, 1.2, 5, cost_px, 'positive')
        n = len(fb) + len(fs)
        tot = float(fb['pnl'].sum() if len(fb) else 0) + float(fs['pnl'].sum() if len(fs) else 0)
        allt = pd.concat([x for x in (fb, fs) if len(x)], ignore_index=True) if n else pd.DataFrame()
        r['frac03'] = {'тейк_шагов': round(ftp / ms, 1), 'n': n,
                       'sum': round(tot * k2),
                       'цель_%': float(round(100 * (allt['reason'] == 'take').mean(), 1)) if n else None}
    return r


def yur_results(m, st, tp, window, warm, cost, fm):
    smap = session_map('SiZ6')
    try: ys = yur_sessions(m['symbol'].iloc[0] if 'symbol' in m.columns else 'SiZ6', smap)
    except Exception: ys = pd.DataFrame()
    return ys


HTML = r'''<!DOCTYPE html>
<html lang="ru"><head><meta charset="utf-8">
<meta http-equiv="Cache-Control" content="no-cache, no-store, must-revalidate">
<meta http-equiv="Pragma" content="no-cache">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>FUTOI · Поток ордеров и сделки против толпы</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js" charset="utf-8"></script>
<style>
:root{
--ink:#06090f;--sf:#0c1420;--ov:#111d2e;--ln:#1e3050;--tx:#e9f1fc;--dim:#8ea6c4;
--bull:#00e6a2;--bear:#ff3d5f;--amber:#ffb524;--cyan:#22d3ee;--mag:#ff4fd8;
--blue:#4f8cff;--vio:#9d7bff;--ok:#00e6a2;--warn:#ffb524;--bad:#ff3d5f;--info:#22d3ee;
--scrim:rgba(6,9,15,.86)}
html[data-theme=light]{
--ink:#eef2f8;--sf:#ffffff;--ov:#f5f8fd;--ln:#c9d6e8;--tx:#0d1726;--dim:#4f6684;
--bull:#00996b;--bear:#d81f42;--amber:#b57500;--cyan:#0b8fa8;--mag:#c026a8;
--blue:#2563d6;--vio:#6b46e0;--scrim:rgba(238,242,248,.88)}
html{background:var(--ink);color-scheme:dark}
html[data-theme=light]{color-scheme:light}
*{box-sizing:border-box}
body{margin:0;background:var(--ink);color:var(--tx);font:14px/1.55 Inter,system-ui,-apple-system,sans-serif;
-webkit-font-smoothing:antialiased;overflow-x:hidden}
body::before{content:'';position:fixed;inset:0;z-index:0;pointer-events:none;
background:
 radial-gradient(900px 520px at 12% -8%,rgba(79,140,255,.16),transparent 62%),
 radial-gradient(760px 460px at 88% 4%,rgba(255,79,216,.11),transparent 60%),
 radial-gradient(1100px 620px at 50% 108%,rgba(0,230,162,.09),transparent 64%);
animation:drift 26s ease-in-out infinite alternate}
@keyframes drift{to{transform:translate3d(0,-16px,0) scale(1.04)}}
body::after{content:'';position:fixed;inset:0;z-index:0;pointer-events:none;opacity:.035;
background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='140' height='140'%3E%3Cfilter id='n'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='.85' numOctaves='3'/%3E%3C/filter%3E%3Crect width='140' height='140' filter='url(%23n)'/%3E%3C/svg%3E")}
nav{position:fixed;top:0;left:0;right:0;height:56px;z-index:60;display:flex;align-items:center;
gap:6px;padding:0 16px;background:var(--scrim);border-bottom:1px solid var(--ln);backdrop-filter:blur(14px)}
.brand{font-weight:900;letter-spacing:-.035em;font-size:15px;margin-right:10px;white-space:nowrap}
.brand i{font-style:normal;color:var(--bull)}
nav a{color:var(--dim);text-decoration:none;font-size:11.5px;font-weight:800;padding:7px 10px;
border-radius:9px;letter-spacing:.02em;transition:.16s}
nav a:hover{color:var(--tx);background:var(--ov)}
nav a.on{color:var(--ink);background:linear-gradient(120deg,var(--bull),var(--cyan))}
html[data-theme=light] nav a.on{color:#fff}
.navr{margin-left:auto;display:flex;align-items:center;gap:10px}
#status{font-size:11px;color:var(--dim);font-variant-numeric:tabular-nums;white-space:nowrap}
.wrap{position:relative;z-index:1;padding:70px 16px 48px;max-width:1780px;margin:0 auto}
section{scroll-margin-top:70px}
.kicker{font-size:10.5px;text-transform:uppercase;letter-spacing:.2em;color:var(--dim);font-weight:900}
h1{font-size:clamp(24px,3.4vw,34px);font-weight:900;letter-spacing:-.045em;margin:8px 0 6px;line-height:1.08}
h1 em{font-style:normal;background:linear-gradient(100deg,var(--bull),var(--cyan) 46%,var(--mag));
-webkit-background-clip:text;background-clip:text;color:transparent}
h2{font-size:18px;font-weight:900;letter-spacing:-.032em;margin:0 0 4px}
.sub{color:var(--dim);font-size:12.5px;max-width:104ch}
.card{background:linear-gradient(178deg,var(--sf),var(--ov));border:1px solid var(--ln);
border-radius:16px;padding:14px;position:relative;overflow:hidden}
.card::before{content:'';position:absolute;top:0;left:0;right:0;height:1px;
background:linear-gradient(90deg,transparent,var(--blue),var(--mag),transparent);opacity:.5}
.rise{opacity:0;transform:translateY(14px);animation:rise .6s cubic-bezier(.2,.7,.3,1) forwards}
@keyframes rise{to{opacity:1;transform:none}}
.grid{display:grid;grid-template-columns:306px minmax(0,1fr);gap:14px;margin-top:14px}
.side{position:sticky;top:70px;align-self:start;max-height:calc(100vh - 88px);overflow-y:auto}
.grp{padding:11px 0;border-bottom:1px dashed var(--ln)}
.grp:first-child{padding-top:2px}.grp:last-child{border:0;padding-bottom:2px}
.row{display:flex;justify-content:space-between;align-items:center;gap:8px;margin:7px 0}
.row label{color:var(--dim);font-size:11.5px;font-weight:800;flex:1}
.row output{font-variant-numeric:tabular-nums;font-weight:900;font-size:11.5px;color:var(--cyan);min-width:38px;text-align:right}
select,input[type=number],input[type=date],input[type=text]{background:var(--ink);color:var(--tx);
border:1px solid var(--ln);border-radius:9px;padding:6px 8px;font:12px Inter,system-ui;width:100%;transition:.15s}
select:focus,input:focus{outline:none;border-color:var(--blue);box-shadow:0 0 0 3px rgba(79,140,255,.18)}
input[type=range]{width:126px;accent-color:var(--blue);height:18px}
button{background:var(--ov);color:var(--tx);border:1px solid var(--ln);border-radius:10px;
padding:7px 11px;font:11.5px Inter,system-ui;font-weight:900;cursor:pointer;transition:.15s;letter-spacing:.01em}
button:hover{border-color:var(--blue);transform:translateY(-1px)}
button:active{transform:none}
button.on{background:linear-gradient(120deg,var(--blue),var(--cyan));border-color:transparent;color:#04101f}
button.pri{background:linear-gradient(120deg,var(--bull),var(--cyan));border-color:transparent;color:#04101f}
button.mag{background:linear-gradient(120deg,var(--mag),var(--vio));border-color:transparent;color:#fff}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin:12px 0 0}
.chip{background:var(--ov);border:1px solid var(--ln);border-radius:12px;padding:8px 12px;min-width:104px}
.chip b{display:block;font-size:18px;font-variant-numeric:tabular-nums;letter-spacing:-.03em;line-height:1.2}
.chip span{font-size:9.5px;text-transform:uppercase;letter-spacing:.14em;color:var(--dim);font-weight:900}
.pos b{color:var(--bull)}.neg b{color:var(--bear)}.neu b{color:var(--cyan)}
table{width:100%;border-collapse:collapse;font-size:11.5px;font-variant-numeric:tabular-nums}
th,td{padding:6px 9px;border-bottom:1px solid var(--ln);text-align:right;white-space:nowrap}
th:first-child,td:first-child,th.l,td.l{text-align:left}
thead th{position:sticky;top:0;background:var(--ov);cursor:pointer;font-size:9.5px;
text-transform:uppercase;letter-spacing:.11em;color:var(--dim);z-index:2;user-select:none}
thead th:hover{color:var(--tx)}
tbody tr{transition:background .12s}
tbody tr:hover{background:rgba(79,140,255,.10)}
tbody tr.sel{background:rgba(79,140,255,.2);box-shadow:inset 2px 0 0 var(--blue)}
.scroll{max-height:400px;overflow:auto;border:1px solid var(--ln);border-radius:12px}
.scroll::-webkit-scrollbar,.side::-webkit-scrollbar{width:11px;height:11px}
.scroll::-webkit-scrollbar-track,.side::-webkit-scrollbar-track{background:var(--ink);border-radius:8px}
.scroll::-webkit-scrollbar-thumb,.side::-webkit-scrollbar-thumb{
background:linear-gradient(180deg,var(--blue),var(--vio));border-radius:8px;border:2px solid var(--ink)}
.scroll::-webkit-scrollbar-thumb:hover,.side::-webkit-scrollbar-thumb:hover{
background:linear-gradient(180deg,var(--cyan),var(--mag))}
.scroll,.side{scrollbar-width:thin;scrollbar-color:var(--blue) var(--ink)}
.note{color:var(--dim);font-size:12px;line-height:1.75}
.note b{color:var(--tx)}.note code{background:var(--ink);border:1px solid var(--ln);
border-radius:5px;padding:1px 5px;font-size:11px;color:var(--cyan)}
.warn,.bad,.good{border-radius:10px;padding:10px 12px;margin:10px 0;font-size:12px;line-height:1.7}
.warn{border-left:3px solid var(--warn);background:rgba(255,181,36,.07)}
.bad{border-left:3px solid var(--bad);background:rgba(255,61,95,.07)}
.good{border-left:3px solid var(--ok);background:rgba(0,230,162,.07)}
.empty{position:absolute;inset:14px;display:none;align-items:center;justify-content:center;
text-align:center;background:var(--scrim);border-radius:12px;backdrop-filter:blur(4px);z-index:5}
.empty b{font-size:17px;font-weight:900;letter-spacing:-.02em}
.empty p{color:var(--dim);font-size:12px;margin:6px 0 12px}
.g{display:inline-block;width:12px;height:12px;vertical-align:-2px;margin-right:7px;border-radius:3px}
.two{display:grid;grid-template-columns:1fr 1fr;gap:14px}
.tag{display:inline-block;font-size:9.5px;font-weight:900;letter-spacing:.12em;text-transform:uppercase;
padding:3px 8px;border-radius:20px;border:1px solid var(--ln);color:var(--dim)}
.tag.live{border-color:var(--bull);color:var(--bull)}
@media(max-width:1080px){.grid{grid-template-columns:1fr}.side{position:static;max-height:none}.two{grid-template-columns:1fr}}

.verdict{display:flex;gap:8px;flex-wrap:wrap;align-items:stretch;margin:10px 0 0}
.vbadge{display:flex;align-items:center;padding:8px 14px;border-radius:10px;font-weight:800;
 letter-spacing:.06em;font-size:12px;color:#04121a;background:linear-gradient(120deg,var(--cyan),var(--mag));
 box-shadow:0 0 18px rgba(34,211,238,.25);animation:vpop .35s ease}
.vbadge.ok{background:linear-gradient(120deg,var(--bull),var(--cyan))}
.vbadge.warn{background:linear-gradient(120deg,#f59e0b,var(--mag));color:#1a0d02}
.vbadge.bad{background:linear-gradient(120deg,var(--bear),#7f1d1d);color:#fff}
.vflag{display:flex;align-items:center;gap:7px;padding:7px 11px;border-radius:9px;font-size:11.5px;
 border:1px solid rgba(148,163,184,.22);background:rgba(15,23,42,.55);color:#cbd5e1;animation:vpop .35s ease}
.vflag i{width:7px;height:7px;border-radius:50%;background:var(--cyan);box-shadow:0 0 8px currentColor;flex:none}
.vflag.ok i{background:var(--bull)} .vflag.warn i{background:#f59e0b} .vflag.bad i{background:var(--bear)}
.vflag.ok{border-color:rgba(34,197,94,.35)} .vflag.warn{border-color:rgba(245,158,11,.4)} .vflag.bad{border-color:rgba(239,68,68,.45)}
.vsum{flex-basis:100%;font-size:11.5px;color:#94a3b8;padding:2px 2px 0}
@keyframes vpop{from{opacity:0;transform:translateY(4px)}to{opacity:1;transform:none}}

.verdict{display:flex;gap:8px;flex-wrap:wrap;align-items:stretch;margin:10px 0 0}
.vbadge{display:flex;align-items:center;padding:8px 14px;border-radius:10px;font-weight:800;
 letter-spacing:.06em;font-size:12px;color:#04121a;background:linear-gradient(120deg,var(--cyan),var(--mag));
 box-shadow:0 0 18px rgba(34,211,238,.25);animation:vpop .35s ease}
.vbadge.ok{background:linear-gradient(120deg,var(--bull),var(--cyan))}
.vbadge.warn{background:linear-gradient(120deg,#f59e0b,var(--mag));color:#1a0d02}
.vbadge.bad{background:linear-gradient(120deg,var(--bear),#7f1d1d);color:#fff}
.vflag{display:flex;align-items:center;gap:7px;padding:7px 11px;border-radius:9px;font-size:11.5px;
 border:1px solid rgba(148,163,184,.22);background:rgba(15,23,42,.55);color:#cbd5e1;animation:vpop .35s ease}
.vflag i{width:7px;height:7px;border-radius:50%;background:var(--cyan);box-shadow:0 0 8px currentColor;flex:none}
.vflag.ok i{background:var(--bull)} .vflag.warn i{background:#f59e0b} .vflag.bad i{background:var(--bear)}
.vflag.ok{border-color:rgba(34,197,94,.35)} .vflag.warn{border-color:rgba(245,158,11,.4)} .vflag.bad{border-color:rgba(239,68,68,.45)}
.vsum{flex-basis:100%;font-size:11.5px;color:#94a3b8;padding:2px 2px 0}
@keyframes vpop{from{opacity:0;transform:translateY(4px)}to{opacity:1;transform:none}}
</style></head><body>
<nav>
<span class="brand">FUTOI<i>·</i>FLOW</span>
<a href="#chart" class="on">График</a><a href="#tpopt">Тейк</a><a href="#yur">Юрлица</a>
<a href="#journal">Журнал</a><a href="#legend">Легенда</a><a href="#method">Метод</a>
<span class="navr"><span id="status"></span>
<button id="theme" title="Тема">◐ Тема</button></span>
</nav>
<div class="wrap">

<section id="chart">
<div class="kicker">MOEX FORTS · futoi.db · clgroup FIZ / YUR · <span id="built"></span></div>
<h1>Поток ордеров и <em>сделки против толпы</em></h1>
<div class="sub">Физики открывают лонги — встаём в шорт. Открывают шорты — в лонг. Вход на закрытии
биржевой сессии, порог по среднему прошлых сессий. Юрлица подключаются как подтверждение, вето
или самостоятельный сигнал. SiZ6: <b>1 пункт = 1 ₽ на контракт</b> (MINSTEP 1.0, STEPPRICE 1.0).</div>
<div class="chips" id="chips"></div>
<div class="verdict" id="verdict"></div>
<div class="verdict" id="verdict"></div>

<div class="grid">
<div class="card side rise">
<div class="grp"><div class="kicker">Инструмент и окно</div>
<div class="row"><label>Символ</label><select id="sym"></select></div>
<div class="row"><label>С</label><input type="date" id="d0"></div>
<div class="row"><label>По</label><input type="date" id="d1"></div>
<div class="row"><button id="all" style="flex:1">Весь срок</button><button id="last7" style="flex:1">7 дней</button></div>
<div class="row"><label>Гранулярность</label><select id="gran">
<option value="1">5 мин</option><option value="3">15 мин</option>
<option value="12">1 час</option><option value="48">4 часа</option></select></div></div>

<div class="grp"><div class="kicker">Сигнал физиков</div>
<div class="row"><label>Порог × среднее</label><input type="range" id="mult" min="0" max="2" step="0.05" value="1.2"><output id="multo">1.20</output></div>
<div class="row"><label>Разогрев, сессий</label><input type="number" id="warm" value="5" min="1" max="40" step="1"></div>
<div class="row"><label>Сторона</label><select id="side">
<option value="both">обе</option><option value="buy">buy+ → шорт</option>
<option value="sell">sell+ → лонг</option></select></div>
<div class="row"><label>База порога</label><select id="base">
<option value="exp">валовое: расширяющееся среднее</option><option value="ema5">валовое: EMA 5</option>
<option value="ema10">валовое: EMA 10</option><option value="roll10">валовое: скользящее 10</option>
<option value="netpos">нетто по открытым</option></select></div></div>

<div class="grp"><div class="kicker">Юрлица</div>
<div class="row"><label>Роль</label><select id="ymode">
<option value="off">не участвуют</option>
<option value="confirm">подтверждение физиков</option>
<option value="veto">вето против физиков</option>
<option value="follow">свой сигнал: за юриками</option>
<option value="fade">свой сигнал: против юриков</option>
<option value="ev_follow">события: за юриками</option>
<option value="ev_fade">события: против юриков</option>
<option value="beta_short">контроль: всегда шорт</option>
<option value="beta_long">контроль: всегда лонг</option></select></div>
<div class="row"><label>Метрика юрлиц</label><select id="ymet">
<option value="cnt">контракты</option><option value="num">счета</option></select></div>
<div class="row"><label>Порог юрлиц ×</label><input type="range" id="ymult" min="0" max="3" step="0.1" value="0"><output id="ymulto">0.0</output></div>
<div class="row"><label>Мин. контрактов/счёт</label><input type="number" id="yratio" value="0" step="100" min="0"></div>
<div class="row"><label>Источник событий</label><select id="evsrc"><option value="causal">причинный</option><option value="legacy">legacy</option></select></div>
<div class="row"><button id="yoverlap" class="on" style="flex:1">Перекрытие позиций</button></div></div>

<div class="grp"><div class="kicker">Выплата и выход</div>
<div class="row"><label>Вариант</label><select id="mode">
<option value="fut">Фьючерс</option><option value="bin">Бинарная эмуляция</option>
<option value="real">Реальный опцион</option></select></div>
<div class="row"><label>Единицы тейка</label><select id="tpunit">
<option value="steps">шаги цены</option><option value="frac">доля размаха сессии</option></select></div>
<div class="row"><label id="tplab">Тейк, шагов</label><input type="range" id="tp" min="50" max="1200" step="25" value="300"><output id="tpo">300</output></div>
<div class="row" id="rsl"><label>Стоп, шагов</label><input type="range" id="sl" min="0" max="1200" step="25" value="0"><output id="slo">0</output></div>
<div class="row"><label>Окно, сессий</label><input type="range" id="win" min="1" max="8" step="1" value="3"><output id="wino">3</output></div>
<div class="row" id="rprem"><label>Премия, ₽</label><input type="number" id="prem" value="400" step="50"></div>
<div class="row" id="rten"><label>Срок опциона, дн.</label><input type="number" id="ten" value="3" step="1" min="1"></div>
<div class="row" id="riv"><label>IV, %</label><input type="number" id="iv" value="13" step="0.5"></div>
<div class="row" id="rspr"><label>Спред опциона, ₽</label><input type="number" id="spr" value="27" step="1"></div>
<div class="row"><label>Издержки, шагов</label><input type="number" id="cost" value="3" step="1" min="0"></div></div>

<div class="grp"><div class="kicker">Панели, %</div>
<div class="row"><label>Цена</label><input type="range" id="h1" min="26" max="70" value="46"><output id="h1o">46</output></div>
<div class="row"><label>Физики</label><input type="range" id="h2" min="8" max="34" value="18"><output id="h2o">18</output></div>
<div class="row"><label>Юрлица</label><input type="range" id="h3" min="8" max="34" value="18"><output id="h3o">18</output></div>
<div class="row"><label>Эквити</label><input type="range" id="h4" min="8" max="34" value="18"><output id="h4o">18</output></div></div>

<div class="grp"><div class="kicker">Сделки на графике</div>
<div class="row"><button id="fit" class="pri" style="width:100%">Показать все сделки</button></div>
<div class="row"><button id="prev">‹</button><span class="note" id="tnav" style="flex:1;text-align:center"></span><button id="›">›</button></div>
<div class="row"><button id="autoy" class="on" style="flex:1">Авто-Y</button><button id="cum" class="on" style="flex:1">Накопление</button></div>
<div class="row"><button id="reset" style="flex:1">Сброс R</button><button id="rnd" style="flex:1">Случайная</button></div></div>

<div class="grp"><div class="kicker">Replay без подглядывания</div>
<div class="row"><button id="replay" style="flex:1">Replay</button><button id="step" style="flex:1">Шаг →</button></div>
<div class="row"><label>Курсор</label><input type="range" id="cur" min="0" max="100" value="100"></div>
<div class="note" id="rp"></div></div>
</div>

<div>
<div class="card rise" style="position:relative;animation-delay:.06s">
<div id="plot" style="height:840px"></div><div id="empty" class="empty"></div></div>
<div class="card rise" style="margin-top:14px;animation-delay:.12s">
<div class="kicker">Сводка режимов · одинаковые пороги и издержки</div>
<div class="scroll" style="max-height:260px"><table id="cmp"></table></div>
<div class="note" id="cmpnote"></div></div>
</div>
</div>
</section>

<section id="tpopt" style="margin-top:24px"><div class="card rise">
<h2>Оптимизация тейка: выбор по train, проверка по test</h2>
<div class="sub">Тейк выбирается только на train, затем проверяется на test. Интервалы — бутстрап
с поправкой Бонферрони на число проверенных значений. Нижняя панель показывает медианный ход
против позиции: он примерно равен цели, поэтому тесный стоп отсекает большинство сделок.</div>
<div class="row" style="justify-content:flex-start;gap:8px;flex-wrap:wrap;margin-top:10px">
<select id="swside" style="width:180px"></select><select id="swvar" style="width:220px"></select>
<button id="swapply" class="pri">Применить лучший по train</button><span class="note" id="swcut"></span></div>
<div id="swplot" style="height:330px;margin-top:8px"></div>
<div id="maeplot" style="height:230px"></div>
<div class="two" style="margin-top:12px">
<div><div class="kicker">Лучший по train и его проверка</div>
<div class="scroll" style="max-height:210px"><table id="swpick"></table></div></div>
<div><div class="kicker">Полная сетка</div>
<div class="row" style="justify-content:flex-start"><input type="text" id="swq" placeholder="поиск" style="width:170px">
<button id="swcsv">CSV</button><span class="note" id="swcnt"></span></div>
<div class="scroll" style="max-height:210px"><table id="swtbl"></table></div></div></div>
<div class="note" id="swnote"></div></div></section>

<section id="yur" style="margin-top:24px"><div class="card rise">
<h2>Юрлица: сигнал или подтверждение</h2>
<div class="sub">Суточный слой <code>trubin_daily</code> — знаковый нетто: <code>d_yur_short &gt; 0</code>
означает рост шортов, то есть юрлица продают. Берутся только чистые сутки. Событийный слой
<code>trubin_whale_flow</code> с <code>flag=1</code> — «явный юрик», флаг ставится по контрактам.
Контроль направления отвечает на вопрос, не является ли прибыль просто шортом в падающем рынке.</div>
<div class="row" style="justify-content:flex-start;gap:8px;margin-top:10px">
<button id="yovl" class="on">С перекрытием</button><button id="yseq">Максимум 1 позиция</button>
<span class="note" id="ycov"></span></div>
<div id="yplot" style="height:320px;margin-top:8px"></div>
<div class="two" style="margin-top:12px">
<div><div class="kicker">Контроль beta · те же моменты входа</div>
<div class="scroll" style="max-height:230px"><table id="ybeta"></table></div></div>
<div><div class="kicker">Суточные правила</div>
<div class="scroll" style="max-height:230px"><table id="ydaily"></table></div></div></div>
<div class="note" id="ynote"></div>
<div class="kicker" style="margin-top:12px">Вето против физиков: контроль подмены</div>
<div class="note">База «нетто по открытым», порог физиков ×1.2. Проверка, не даёт ли выигрыш простое ограничение чистыми сутками юрлиц, и не случайно ли выброшены именно эти сделки.</div>
<div class="scroll" style="max-height:260px;margin-top:8px"><table id="vetoctl"></table></div></div></section>

<section id="journal" style="margin-top:24px"><div class="card rise">
<h2>Журнал сделок</h2>
<div class="row" style="justify-content:flex-start;gap:8px;flex-wrap:wrap">
<input type="text" id="q" placeholder="поиск: дата, исход, сторона" style="width:230px">
<select id="fdir" style="width:140px"><option value="">все стороны</option>
<option value="short">шорт</option><option value="long">лонг</option></select>
<select id="fres" style="width:170px"><option value="">все исходы</option>
<option value="take">тейк</option><option value="stop">стоп</option>
<option value="timeout">по времени</option><option value="win">премия сохранена</option>
<option value="loss">премия сгорела</option></select>
<button id="csv" class="pri">Экспорт CSV</button><button id="clr">Сброс фильтров</button>
<span class="note" id="cnt"></span></div>
<div class="scroll" style="margin-top:10px"><table id="tbl"></table></div>
<div class="note" id="embednote"></div></div></section>

<section id="legend" style="margin-top:24px"><div class="card rise">
<h2>Легенда</h2><div class="scroll" style="max-height:340px"><table id="lg"></table></div></div></section>

<section id="method" style="margin-top:24px"><div class="card rise">
<h2>Методология и ограничения</h2><div class="note" id="mnote"></div></div></section>
</div>

<script>
const DATA=__DATA__, REF=__REF__, SW=__SWEEP__, YB=__YBETA__, YD=__YDAILY__, VT=__VETOCTL__, META=__META__;
const $=id=>document.getElementById(id);
const BASENAME={exp:'валовое, расширяющееся среднее',ema5:'валовое, EMA 5',
 ema10:'валовое, EMA 10',roll10:'валовое, скользящее 10',netpos:'нетто по открытым'};
const CV=k=>getComputedStyle(document.documentElement).getPropertyValue(k).trim();
const nf=(x,d=0)=>(x==null||!isFinite(x))?'—':Number(x).toLocaleString('ru-RU',{minimumFractionDigits:d,maximumFractionDigits:d});
function erf(x){const s=x<0?-1:1;x=Math.abs(x);const t=1/(1+.3275911*x);
const y=1-((((1.061405429*t-1.453152027)*t+1.421413741)*t-.284496736)*t+.254829592)*t*Math.exp(-x*x);return s*y;}
const ncdf=x=>.5*(1+erf(x/Math.SQRT2));
function b76(F,K,T,sig,k){if(T<=0||sig<=0)return Math.max(0,k==='C'?F-K:K-F);
const v=sig*Math.sqrt(T),d1=(Math.log(F/K)+.5*v*v)/v,d2=d1-v;
return k==='C'?F*ncdf(d1)-K*ncdf(d2):K*ncdf(-d2)-F*ncdf(-d1);}
function wilson(k,n){if(!n)return[NaN,NaN];const z=1.96,p=k/n,d=1+z*z/n;
const c=(p+z*z/(2*n))/d,h=z*Math.sqrt(p*(1-p)/n+z*z/(4*n*n))/d;return[Math.max(0,c-h),Math.min(1,c+h)];}
function boot(v,B=2500){if(v.length<3)return[NaN,NaN];const m=[];
for(let b=0;b<B;b++){let s=0;for(let i=0;i<v.length;i++)s+=v[(Math.random()*v.length)|0];m.push(s/v.length);}
m.sort((a,b)=>a-b);return[m[(.025*B)|0],m[(.975*B)|0]];}

let SYM=null,GRAN=1,AG=null,IMAP=null,TR=[],SEL=null,AUTOY=true,CUM=true,
    REPLAY=false,CUR=1,BUSY=false,XR=null,AGC={},SORT={k:'i',d:1},OVERLAP=true,TIDX=0;

// [NEW scale] тейк в шагах или в долях медианного размаха сессии;
// стоп и издержки всегда в шагах и переводятся в цену через minstep.
function tpPrice(){const S=DATA[SYM];
 return $('tpunit').value==='frac'?(+$('tp').value/100)*S.medrange:+$('tp').value*S.minstep;}
function P(){return{mode:$('mode').value,tp:tpPrice(),sl:+$('sl').value*DATA[SYM].minstep,win:+$('win').value,
prem:+$('prem').value,ten:+$('ten').value,iv:+$('iv').value/100,spr:+$('spr').value,
cost:+$('cost').value*DATA[SYM].minstep,mult:+$('mult').value,warm:+$('warm').value,side:$('side').value,
base:$('base').value,ymode:$('ymode').value,ymet:$('ymet').value,ymult:+$('ymult').value,
yratio:+$('yratio').value,overlap:OVERLAP};}

function baseline(v,kind){
 const n=v.length,out=new Array(n).fill(NaN);
 // [NEW netpos] среднее только по прошлым дням с положительным значением:
 // среднее нетто по всем дням около нуля, планка mult x среднее вырождается.
 if(kind==='posmean'){let s=0,c=0;
  for(let i=0;i<n;i++){out[i]=c?s/c:NaN;const x=v[i];if(isFinite(x)&&x>0){s+=x;c++;}}
  return out;}
 if(kind==='exp'){let s=0;for(let i=1;i<n;i++){s+=v[i-1];out[i]=s/i;}return out;}
 if(kind==='roll10'){for(let i=10;i<n;i++){let s=0;for(let j=i-10;j<i;j++)s+=v[j];out[i]=s/10;}return out;}
 const span=kind==='ema5'?5:10,a=2/(span+1);let e=v[0];
 for(let i=1;i<n;i++){out[i]=e;e=a*v[i-1]+(1-a)*e;}return out;}

function walk(S,st,en,entry,dir,tp,sl,mode){
 let hit=false,slhit=false,jx=en,reason='timeout',mae=0,mfe=0,amb=0;
 for(let j=st+1;j<=en;j++){const hi=S.h[j],lo=S.l[j];
  const fav=dir==='short'?entry-lo:hi-entry, adv=dir==='short'?hi-entry:entry-lo;
  if(fav>mfe)mfe=fav; if(adv>mae)mae=adv;
  const th=dir==='short'?lo<=entry-tp:hi>=entry+tp;
  const sh=mode==='fut'&&sl>0&&(dir==='short'?hi>=entry+sl:lo<=entry-sl);
  if(th&&sh){amb++;slhit=true;jx=j;reason='stop';break;}
  if(sh){slhit=true;jx=j;reason='stop';break;}
  if(th){hit=true;jx=j;reason='take';break;}}
 return{hit,slhit,jx,reason,mae,mfe,amb};}

function payoff(S,p,st,jx,entry,dir,w){
 const K=Math.round(entry/500)*500,T0=p.ten/365,half=p.spr/2,kind=dir==='short'?'P':'C';
 if(p.mode==='fut'){
  const px=w.reason==='take'?(dir==='short'?entry-p.tp:entry+p.tp)
   :w.reason==='stop'?(dir==='short'?entry+p.sl:entry-p.sl):S.c[jx];
  const msc=DATA[SYM].minstep,spc=DATA[SYM].stepprice;  // [FIX shadow-S]
  return{pnl:((dir==='short'?entry-px:px-entry)-p.cost)/msc*spc,
         px,reason:w.reason,extra:{}};}
 if(p.mode==='bin'){
  const px=w.hit?(dir==='short'?entry-p.tp:entry+p.tp):S.c[jx];
  return{pnl:(w.hit?p.tp:-p.prem)-p.cost,px,reason:w.hit?'win':'loss',extra:{}};}
 const el=(S.t[jx]-S.t[st])/86400,Tx=Math.max(0,T0-el/365);
 const Fx=w.hit?(dir==='short'?entry-p.tp:entry+p.tp):S.c[jx];
 const ask=b76(entry,K,T0,p.iv,kind)+half, bid=Math.max(0,b76(Fx,K,Tx,p.iv,kind)-half);
 return{pnl:bid-ask,px:Fx,reason:w.hit?'win':'loss',
  extra:{K,ask:Math.round(ask),bid:Math.round(bid),days:+el.toFixed(2)}};}

function mk(S,ss,i,st,en,entry,dir,p,src,val,avg){
 const w=walk(S,st,en,entry,dir,p.tp,p.sl,p.mode);
 const r=payoff(S,p,st,w.jx,entry,dir,w);
 const ms=DATA[SYM].minstep;
 return{sess:ss[i].s,si:i,dir,src,val,avg,entry,exit:r.px,st,en:w.jx,pnl:r.pnl,
  reason:r.reason,mae:w.mae/ms,mfe:w.mfe/ms,amb:w.amb,...r.extra};}

function simFiz(S,p){
 const ss=S.sessions,out=[];
 const np=p.base==='netpos';
 const bv=ss.map(x=>np?(x.bn==null?NaN:x.bn):x.buy),
       sv=ss.map(x=>np?(x.sn==null?NaN:x.sn):x.sell);
 const bk=np?'posmean':p.base;
 const bb=baseline(bv,bk),sb=baseline(sv,bk);
 const yv=ss.map(x=>p.ymet==='cnt'?(x.ys==null?NaN:x.ys):(x.ysn==null?NaN:x.ysn));
 const ylv=ss.map(x=>p.ymet==='cnt'?(x.yl==null?NaN:x.yl):(x.yln==null?NaN:x.yln));
 const yabs=yv.map(Math.abs),ylabs=ylv.map(Math.abs);
 const yb=baseline(yabs.map(x=>isFinite(x)?x:0),'exp'),ylb=baseline(ylabs.map(x=>isFinite(x)?x:0),'exp');
 for(let i=0;i<ss.length;i++){
  if(i<p.warm)continue;
  const ab=bb[i],as=sb[i];
  // [FIX both-sides] стороны независимы: при пробое обоих порогов в одной
  // сессии создаются ДВЕ сделки, как в проектной simulate. Прежний else if
  // терял вторую (лонг 19.08 и 05.10, -594 пункта к итогу).
  const cand=[];
  if(p.side!=='sell'&&isFinite(ab)&&bv[i]>ab*p.mult)cand.push(['short',bv[i],ab]);
  if(p.side!=='buy'&&isFinite(as)&&sv[i]>as*p.mult)cand.push(['long',sv[i],as]);
  for(const [dir,val,avg] of cand){
   if(p.ymode==='confirm'||p.ymode==='veto'){
    if(!ss[i].clean)continue;
    const ythr=(isFinite(yb[i])?yb[i]:0)*p.ymult, ylthr=(isFinite(ylb[i])?ylb[i]:0)*p.ymult;
    const sells=yv[i]>ythr, buys=ylv[i]>ylthr;
    const agrees=dir==='short'?sells:buys;
    // [FIX veto] вето — когда юрлица идут ПРОТИВ моей позиции, а не когда согласны
    const opposes=dir==='short'?buys:sells;
    if(p.ymode==='confirm'&&!agrees)continue;
    if(p.ymode==='veto'&&opposes)continue;}
   const st=ss[i].ei, en=ss[Math.min(i+p.win,ss.length-1)].ei;
   out.push(mk(S,ss,i,st,en,S.c[st],dir,p,'FIZ',val,avg));}}
 return out;}

function simYurDaily(S,p){
 const ss=S.sessions,out=[],follow=p.ymode==='follow';
 const key=p.ymet==='cnt'?'ys':'ysn',keyl=p.ymet==='cnt'?'yl':'yln';
 const sv=ss.map(x=>x[key]==null?0:Math.abs(x[key])),lv=ss.map(x=>x[keyl]==null?0:Math.abs(x[keyl]));
 const sb=baseline(sv,'exp'),lb=baseline(lv,'exp');
 for(let i=0;i<ss.length;i++){
  if(i<p.warm||!ss[i].clean)continue;
  const sthr=(isFinite(sb[i])?sb[i]:0)*p.ymult, lthr=(isFinite(lb[i])?lb[i]:0)*p.ymult;
  const s=ss[i][key],l=ss[i][keyl];
  let dir=null,val=null,avg=null;
  if(s!=null&&s>sthr){dir=follow?'short':'long';val=s;avg=sthr;}
  else if(l!=null&&l>lthr){dir=follow?'long':'short';val=l;avg=lthr;}
  if(!dir)continue;
  if(p.side==='buy'&&dir!=='short')continue;
  if(p.side==='sell'&&dir!=='long')continue;
  const st=ss[i].ei,en=ss[Math.min(i+p.win,ss.length-1)].ei;
  out.push(mk(S,ss,i,st,en,S.c[st],dir,p,'YUR сутки',val,avg));}
 return out;}

function simEvents(S,p,sideFilter){
 const ss=S.sessions,out=[],follow=p.ymode==='ev_follow';
 let busy=-1;
 for(const e of S.events){
  // [FIX events] можно ограничить одной стороной юриков; без фильтра идут обе
  if(sideFilter&&e.side!==sideFilter)continue;
  if(p.yratio>0&&!(e.ratio!=null&&e.ratio>=p.yratio))continue;
  const st=e.i+1; if(st>=S.c.length-1)continue;
  if(!p.overlap&&st<=busy)continue;
  let dir;
  if(p.ymode==='beta_short')dir='short';
  else if(p.ymode==='beta_long')dir='long';
  else dir=(e.side==='yur_short')?(follow?'short':'long'):(follow?'long':'short');
  if(p.side==='buy'&&dir!=='short')continue;
  if(p.side==='sell'&&dir!=='long')continue;
  const sname=idxSess(S,st); if(sname<0)continue;
  const en=ss[Math.min(sname+p.win,ss.length-1)].ei; if(en<=st)continue;
  const t=mk(S,ss,sname,st,en,S.o[st],dir,p,'YUR событие',e.cnt,e.ratio);
  busy=t.en; out.push(t);}
 return out;}

let SESSIDX=null;
function idxSess(S,i){
 if(SESSIDX===null||SESSIDX.sym!==SYM){
  const a=new Int32Array(S.c.length);let k=0;
  for(let j=0;j<S.sessions.length;j++){const s=S.sessions[j];
   for(let x=s.bi;x<=s.ei&&x<a.length;x++)a[x]=j;}
  SESSIDX={sym:SYM,a};}
 return SESSIDX.a[i];}

function allTrades(sym,p){
 const S=DATA[sym];let a;
 if(p.ymode==='off'||p.ymode==='confirm'||p.ymode==='veto')a=simFiz(S,p);
 else if(p.ymode==='follow'||p.ymode==='fade')a=simYurDaily(S,p);
 else a=simEvents(S,p);
 a.sort((x,y)=>x.st-y.st);a.forEach((t,i)=>t.i=i);return a;}

function aggregate(sym,g){
 const S=DATA[sym],n=S.c.length,ag={t:[],o:[],h:[],l:[],c:[],v:[]},imap=new Int32Array(n);
 for(let i=0;i<n;i+=g){const e=Math.min(i+g,n);let hi=-1e18,lo=1e18,v=0;
  for(let j=i;j<e;j++){if(S.h[j]>hi)hi=S.h[j];if(S.l[j]<lo)lo=S.l[j];v+=S.v[j];imap[j]=ag.c.length;}
  ag.t.push(S.t[i]);ag.o.push(S.o[i]);ag.h.push(hi);ag.l.push(lo);ag.c.push(S.c[e-1]);ag.v.push(v);}
 return{ag,imap};}

function range(){const S=DATA[SYM];
 const d0=$('d0').value?Date.parse($('d0').value+'T00:00:00Z')/1000:S.t[0];
 const d1=$('d1').value?Date.parse($('d1').value+'T23:59:59Z')/1000:S.t[S.t.length-1];
 let a=0,b=S.t.length-1;while(a<b&&S.t[a]<d0)a++;while(b>a&&S.t[b]>d1)b--;return[a,b];}

function draw(){
 if(BUSY)return;BUSY=true;
 const S=DATA[SYM],[a,b]=range(),cut=REPLAY?Math.floor(a+(b-a)*CUR):b;
 const step=Math.max(GRAN,Math.ceil((b-a+1)/1100)),key=SYM+':'+step;
 if(!AGC[key])AGC[key]=aggregate(SYM,step);
 AG=AGC[key].ag;IMAP=AGC[key].imap;
 const ia=IMAP[a],ib=IMAP[Math.min(cut,b)];
 const X=[],TXT=[],O=[],H=[],L=[],C=[],V=[];
 for(let i=ia;i<=ib;i++){X.push(i);O.push(AG.o[i]);H.push(AG.h[i]);L.push(AG.l[i]);C.push(AG.c[i]);V.push(AG.v[i]);
  TXT.push(new Date(AG.t[i]*1000).toISOString().slice(0,16).replace('T',' '));}
 const eps=(Math.max(...H)-Math.min(...L))*.002||1,up=[],dn=[];
 for(let i=0;i<X.length;i++){const o=O[i],c=C[i];let lo=Math.min(o,c),hi=Math.max(o,c);
  if(hi-lo<eps){const m=(hi+lo)/2;lo=m-eps/2;hi=m+eps/2;}(c>=o?up:dn).push([X[i],lo,hi]);}
 const T=[];
 const bodies=(arr,col)=>{const x=[],y=[];arr.forEach(([xi,lo,hi])=>{
  x.push(xi-.32,xi+.32,xi+.32,xi-.32,null);y.push(lo,lo,hi,hi,null);});
  T.push({type:'scatter',mode:'lines',x,y,fill:'toself',fillcolor:col,line:{width:0},
   hoverinfo:'skip',showlegend:false,yaxis:'y'});};
 bodies(up,CV('--bull'));bodies(dn,CV('--bear'));
 const wx=[],wy=[];for(let i=0;i<X.length;i++){wx.push(X[i],X[i],null);wy.push(L[i],H[i],null);}
 T.push({type:'scatter',mode:'lines',x:wx,y:wy,line:{color:CV('--dim'),width:1},opacity:.75,
  hoverinfo:'skip',showlegend:false,yaxis:'y'});
 T.push({type:'scatter',mode:'lines',x:X,y:C,line:{color:'rgba(0,0,0,0)',width:16},
  text:TXT.map((t,i)=>`<b>${t}</b><br>O ${nf(O[i])} · H ${nf(H[i])}<br>L ${nf(L[i])} · C ${nf(C[i])}<br>объём ${nf(V[i])}`),
  hovertemplate:'%{text}<extra></extra>',showlegend:false,yaxis:'y'});
 const hh=[+$('h1').value,+$('h2').value,+$('h3').value,+$('h4').value],tot=hh.reduce((x,y)=>x+y,0);
 const f=hh.map(x=>x/tot),G=.012;
 const D4=[1-f[0],1],D3=[1-f[0]-f[1]+G,1-f[0]-G],D2=[f[3]+G,D3[0]-G],D1=[0,f[3]-G];
 const ss=S.sessions,shown=TR.filter(t=>t.st>=a&&t.st<=cut);
 const shapes=[];
 shown.forEach(t=>{const x0=IMAP[t.st],x1=IMAP[t.en];
  shapes.push({type:'rect',xref:'x',yref:'paper',x0:x0-.42,x1:Math.max(x1,x0+.42),
   y0:D4[0],y1:D4[1],fillcolor:t.pnl>=0?'rgba(0,230,162,.11)':'rgba(255,61,95,.11)',line:{width:0},layer:'below'});});
 ss.forEach(s=>{if(s.bi<a||s.bi>cut)return;const xi=IMAP[s.bi];if(xi<ia||xi>ib)return;
  shapes.push({type:'line',x0:xi,x1:xi,yref:'paper',y0:0,y1:1,
   line:{color:'rgba(142,166,196,.15)',width:1,dash:'dot'}});});
 // физики: итог сессии на её ПОСЛЕДНЕМ баре — раньше он неизвестен
 const bx=[],by=[],sx=[],sy=[],bt=[];
 ss.forEach(s=>{if(s.ei<a||s.ei>cut)return;const xi=IMAP[s.ei];
  bx.push(xi);by.push(s.buy);sx.push(xi);sy.push(-s.sell);bt.push(s.s);});
 T.push({type:'bar',x:bx,y:by,marker:{color:CV('--bull')},name:'FIZ buy+',text:bt,
  hovertemplate:'<b>%{text}</b><br>открыто лонг-счетов за сессию: %{y}<extra></extra>',yaxis:'y2'});
 T.push({type:'bar',x:sx,y:sy,marker:{color:CV('--bear')},name:'FIZ sell+',text:bt,
  customdata:sy.map(v=>-v),
  hovertemplate:'<b>%{text}</b><br>открыто шорт-счетов за сессию: %{customdata}<extra></extra>',yaxis:'y2'});
 if(CUM){const cx=[],cy=[],cz=[],ct=[];
  ss.forEach(s=>{if(s.ei<a||s.bi>cut)return;let acc=0,acc2=0;
   for(let j=s.bi;j<=s.ei;j+=Math.max(1,Math.floor((s.ei-s.bi)/60))){
    acc=0;acc2=0;for(let q=s.bi;q<=j;q++){acc+=Math.max(0,S.dla[q]);acc2+=Math.max(0,S.dsa[q]);}
    cx.push(IMAP[j]);cy.push(acc);cz.push(-acc2);ct.push(s.s);}});
  T.push({type:'scatter',mode:'lines',x:cx,y:cy,line:{color:CV('--bull'),width:1.2},opacity:.55,
   name:'накопление buy+',hoverinfo:'skip',showlegend:false,yaxis:'y2'});
  T.push({type:'scatter',mode:'lines',x:cz.map((_,i)=>cx[i]),y:cz,line:{color:CV('--bear'),width:1.2},
   opacity:.55,name:'накопление sell+',hoverinfo:'skip',showlegend:false,yaxis:'y2'});}
 // юрлица: знаковый нетто за сутки, агрегированный в сессию
 const yx=[],ysv=[],ylv=[],yt=[],yc=[];
 ss.forEach(s=>{if(!s.clean||s.ei<a||s.ei>cut)return;const xi=IMAP[s.ei];
  yx.push(xi);ysv.push(s.ys);ylv.push(s.yl);yt.push(s.s);});
 T.push({type:'bar',x:yx,y:ysv,marker:{color:CV('--mag')},name:'YUR шорты',text:yt,
  hovertemplate:'<b>%{text}</b><br>Δ шортов юрлиц: %{y}<br>больше нуля — юрлица продают<extra></extra>',yaxis:'y3'});
 T.push({type:'bar',x:yx,y:ylv,marker:{color:CV('--vio')},name:'YUR лонги',text:yt,
  hovertemplate:'<b>%{text}</b><br>Δ лонгов юрлиц: %{y}<extra></extra>',yaxis:'y3'});
 const ex=[],ey=[],el=[],et=[],nx=[],ny=[],nc=[],nt=[],lx=[],ly=[];
 const few=shown.length<=26;
 shown.forEach(t=>{const xi=IMAP[t.st],xj=IMAP[t.en],col=t.pnl>=0?CV('--bull'):CV('--bear');
  ex.push(xi);ey.push(t.entry);el.push(nf(t.pnl,0));
  et.push(`<b>${t.sess}</b> · ${t.dir==='short'?'ШОРТ':'ЛОНГ'} · ${t.src}<br>значение ${nf(t.val,1)} при пороге ${nf(t.avg,1)}<br>вход ${nf(t.entry)} → выход ${nf(t.exit)}<br><b>итог ${nf(t.pnl,1)}</b> · ${t.reason}<br>MAE ${nf(t.mae)} · MFE ${nf(t.mfe)}`);
  nx.push(xj);ny.push(t.exit);nc.push(col);nt.push(`выход ${t.sess}<br>${t.reason} · ${nf(t.pnl,1)}`);
  lx.push(xi,xj,null);ly.push(t.entry,t.exit,null);});
 T.push({type:'scatter',mode:'lines',x:lx,y:ly,line:{color:CV('--blue'),width:1.4},opacity:.7,
  hoverinfo:'skip',showlegend:false,yaxis:'y'});
 T.push({type:'scatter',mode:few?'markers+text':'markers',x:ex,y:ey,
  marker:{symbol:'diamond',size:few?13:10,color:CV('--amber'),line:{color:CV('--tx'),width:1.8}},
  text:el,textposition:'top center',textfont:{size:10,color:CV('--amber')},
  hovertext:et,hovertemplate:'%{hovertext}<extra></extra>',name:'вход',yaxis:'y'});
 T.push({type:'scatter',mode:'markers',x:nx,y:ny,
  marker:{symbol:'circle',size:few?11:8,color:nc,line:{color:CV('--ink'),width:1.4}},
  text:nt,hovertemplate:'%{text}<extra></extra>',name:'выход',yaxis:'y'});
 let cum=0;const qx=[],qy=[],qt=[];
 shown.slice().sort((p,q)=>p.en-q.en).forEach(t=>{cum+=t.pnl;qx.push(IMAP[t.en]);qy.push(cum);
  qt.push(`${t.sess}<br>накоплено ${nf(cum,1)}`);});
 T.push({type:'scattergl',mode:'lines+markers',x:qx,y:qy,line:{color:CV('--cyan'),width:2.4},
  marker:{size:5,color:CV('--cyan')},text:qt,hovertemplate:'%{text}<extra></extra>',name:'эквити',yaxis:'y4'});
 const evx=[],evy=[],evt=[];
 if(p_yurEvents()){DATA[SYM].events.forEach(e=>{if(e.i<a||e.i>cut)return;
  evx.push(IMAP[e.i]);evy.push(S.l[e.i]);
  evt.push(`${e.side==='yur_short'?'явный юрик SHORT':'явный юрик LONG'}<br>контрактов ${nf(e.cnt)} · счетов ${nf(e.num)}<br>контрактов/счёт ${nf(e.ratio,0)}`);});}
 if(evx.length)T.push({type:'scatter',mode:'markers',x:evx,y:evy,
  marker:{symbol:'square',size:7,color:CV('--mag'),line:{color:CV('--tx'),width:1}},
  text:evt,hovertemplate:'%{text}<extra></extra>',name:'событие юрика',yaxis:'y'});
 if(!XR)XR=[ia-.5,ib+.5];
 const tv=X.filter((_,i)=>i%Math.max(1,Math.floor(X.length/9))===0);
 const ax=(dom,title)=>({domain:dom,title:{text:title,font:{size:10}},
  gridcolor:'rgba(30,48,80,.55)',zeroline:true,zerolinecolor:'rgba(142,166,196,.35)',zerolinewidth:1});
 const lay={paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:'rgba(0,0,0,0)',
  font:{color:CV('--tx'),family:'Inter,system-ui',size:11},
  margin:{l:66,r:66,t:14,b:34},showlegend:false,hovermode:'closest',dragmode:'pan',bargap:.24,
  xaxis:{domain:[0,1],anchor:'y4',rangeslider:{visible:false},gridcolor:'rgba(30,48,80,.55)',
   range:XR,tickvals:tv,ticktext:tv.map(i=>TXT[i].slice(5,16))},
  yaxis:{...ax(D4,'цена'),fixedrange:!AUTOY,autorange:AUTOY},
  yaxis2:ax(D3,'физики · счета'),yaxis3:ax(D2,'юрлица · контракты'),yaxis4:ax(D1,'эквити'),
  shapes};
 Plotly.react('plot',T,lay,{displayModeBar:false,responsive:true,scrollZoom:true,doubleClick:'reset'})
  .then(()=>{BUSY=false;});
 $('status').textContent=`${SYM} · баров ${nf(cut-a+1)} · сделок ${shown.length}/${TR.length}`;
 $('rp').textContent=REPLAY?`Replay ${Math.round(CUR*100)}% · видно ${shown.length} из ${TR.length}`:'Replay выключен';
 const em=$('empty');
 if(!shown.length){em.style.display='flex';
  em.innerHTML=`<div><b>В этом окне сделок нет</b><p>${TR.length?'Они вне видимого диапазона дат.':'Сигналов не найдено — ослабьте порог или разогрев.'}</p><button class="pri" id="emfit">${TR.length?'Показать все сделки':'Ослабить порог'}</button></div>`;
  $('emfit').onclick=()=>{if(TR.length)fitTrades();else{$('mult').value=0;$('mult').dispatchEvent(new Event('input'));}};
 }else em.style.display='none';
 $('tnav').textContent=(SEL!=null&&TR[SEL])?`${SEL+1}/${TR.length} · ${TR[SEL].sess}`:(TR.length?`${TR.length} сделок`:'нет сделок');
 renderTable(shown);renderChips(shown);
}
function p_yurEvents(){const m=$('ymode').value;return m.startsWith('ev_')||m.startsWith('beta_');}
function fitTrades(){if(!TR.length)return;XR=[IMAP[TR[0].st]-10,IMAP[TR[TR.length-1].en]+10];draw();}
function goTrade(d){if(!TR.length)return;
 TIDX=SEL==null?(d>0?0:TR.length-1):(SEL+d+TR.length)%TR.length;SEL=TR[TIDX].i;
 const t=TR[TIDX],S=DATA[SYM],iso=i=>new Date(S.t[i]*1000).toISOString().slice(0,10);
 if($('d0').value>iso(t.st))$('d0').value=iso(t.st);
 if($('d1').value<iso(t.en))$('d1').value=iso(t.en);
 XR=[IMAP[t.st]-16,IMAP[t.en]+16];draw();}

function renderVerdict(sh,lo,hi,n,k,p){
 var el=$('verdict'); if(!el)return;
 var S=DATA[SYM],cut=Math.floor(S.sessions.length*0.6);
 var tr=sh.filter(function(t){return t.si<cut;}),te=sh.filter(function(t){return t.si>=cut;});
 var mt=tr.length?tr.reduce(function(a,t){return a+t.pnl;},0)/tr.length:NaN;
 var me=te.length?te.reduce(function(a,t){return a+t.pnl;},0)/te.length:NaN;
 var agree=tr.length>0&&te.length>0&&isFinite(mt)&&isFinite(me)&&((mt>=0)===(me>=0));
 var sig=n>=3&&isFinite(lo)&&isFinite(hi)&&(lo>0||hi<0);
 var seq=!p.overlap,stop=p.sl>0,ts=n?k/n:0;
 var badge,bc;
 if(!seq){badge='НЕ ОЦЕНКА';bc='bad';}
 else if(!sig){badge='НУЛЬ НЕ ИСКЛЮЧЁН';bc='warn';}
 else if(!agree){badge='ПОЛОВИНЫ РАСХОДЯТСЯ';bc='warn';}
 else if(!stop){badge='ХВОСТ ОТКРЫТ';bc='warn';}
 else{badge='КАНДИДАТ';bc='ok';}
 function fl(t,c){return '<span class="vflag '+c+'"><i></i>'+t+'</span>';}
 var h='<span class="vbadge '+bc+'">'+badge+'</span>';
 h+=fl(seq?'последовательно · интервал честный':'перекрытие · интервал занижен',seq?'ok':'bad');
 h+=fl(sig?('интервал целиком '+(lo>0?'выше':'ниже')+' нуля'):'интервал включает 0',sig?'ok':'warn');
 h+=fl(stop?('стоп '+p.sl+' шагов'):'стопа нет · хвост не ограничен',stop?'ok':'warn');
 h+=fl('цель '+nf(100*ts,1)+'%'+(ts<0.3?' · прибыль = таймаут-дрейф':''),ts>=0.3?'ok':'warn');
 var stx,scl;
 if(tr.length&&te.length){stx=agree?'train/test согласны':'train/test расходятся по знаку';scl=agree?'ok':'warn';}
 else{stx='мало сделок для разбивки';scl='';}
 h+=fl(stx,scl);
 h+=fl('n='+n+(n<30?' · мало сделок':''),n>=30?'ok':'warn');
 var mean=n?sh.reduce(function(a,t){return a+t.pnl;},0)/n:0;
 h+='<span class="vsum">'+nf(n)+' сделок, '+nf(mean,1)+' ₽/сд; '+
  (seq?(sig?'ноль исключён':'ноль не исключён'):'перекрытие: оценка невалидна')+'; '+
  (stop?'хвост ограничен':'хвост открыт')+'; '+(ts<0.3?'прибыль из таймаутов':'цель берётся часто')+'; '+stx+'.</span>';
 el.innerHTML=h;}
function renderChips(sh){
 const n=sh.length,s=sh.reduce((a,t)=>a+t.pnl,0),v=sh.map(t=>t.pnl),[lo,hi]=boot(v);
 const k=sh.filter(t=>t.reason==='take'||t.reason==='win').length,[wl,wh]=wilson(k,n);
 const p=P(),cur='₽';
 const it=[['сделок в окне',`${nf(n)} / ${TR.length}`,'neu'],
  ['итог',`${nf(s,1)} ${cur}`,s>=0?'pos':'neg'],
  ['на сделку',n?nf(s/n,1):'—',s>=0?'pos':'neg'],
  ['интервал',n?`${nf(lo,1)} … ${nf(hi,1)}`:'—','neu'],
  ['цель взята',n?`${nf(100*k/n,1)}%`:'—','neu'],
  ['доля · интервал',n?`${nf(100*wl,1)}–${nf(100*wh,1)}%`:'—','neu'],
  ['худшая',n?nf(Math.min(...v),1):'—','neg'],
  ['медиана MAE',n?nf(v.length?sh.map(t=>t.mae).sort((a,b)=>a-b)[(n/2)|0]:0):'—','neu']];
 $('chips').innerHTML=it.map(([l,val,c])=>`<div class="chip ${c}"><b>${val}</b><span>${l}</span></div>`).join('');
 renderVerdict(sh,lo,hi,n,k,p);
}

const COLS=[['i','#','l'],['sess','сессия','l'],['dir','сторона','l'],['src','источник','l'],
 ['val','значение',''],['avg','порог',''],['entry','вход',''],['exit','выход',''],
 ['pnl','итог, ₽',''],['reason','исход','l'],['mae','MAE, шаг',''],['mfe','MFE, шаг',''],['amb','неоднозн.','']];
function renderTable(sh){
 const q=$('q').value.toLowerCase(),fd=$('fdir').value,fr=$('fres').value;
 let r=sh.filter(t=>(!fd||t.dir===fd)&&(!fr||t.reason===fr)&&
  (!q||(`${t.sess} ${t.reason} ${t.dir} ${t.src}`).toLowerCase().includes(q)));
 r=r.slice().sort((a,b)=>{const x=a[SORT.k],y=b[SORT.k];
  if(x==null)return 1;if(y==null)return -1;
  return (typeof x==='string'?x.localeCompare(y):x-y)*SORT.d;});
 $('tbl').innerHTML='<thead><tr>'+COLS.map(([k,l,c])=>
  `<th class="${c}" data-k="${k}">${l}${SORT.k===k?(SORT.d>0?' ▲':' ▼'):''}</th>`).join('')+'</tr></thead><tbody>'+
  r.map(t=>`<tr data-i="${t.i}" class="${SEL===t.i?'sel':''}">`+COLS.map(([k,,c])=>{
   let v=t[k];
   if(k==='dir')return `<td class="l" style="color:${t.dir==='short'?CV('--bear'):CV('--bull')}">${t.dir==='short'?'шорт':'лонг'}</td>`;
   if(k==='pnl')return `<td style="color:${t.pnl>=0?CV('--bull'):CV('--bear')};font-weight:800">${nf(t.pnl,1)}</td>`;
   if(typeof v==='number')v=nf(v,k==='avg'||k==='val'?1:0);
   return `<td class="${c}">${v==null?'—':v}</td>`;}).join('')+'</tr>').join('')+'</tbody>';
 $('cnt').textContent=`показано ${r.length} из ${sh.length}`;
 $('tbl').querySelectorAll('thead th').forEach(th=>th.onclick=()=>{
  const k=th.dataset.k;SORT.d=SORT.k===k?-SORT.d:1;SORT.k=k;draw();});
 $('tbl').querySelectorAll('tbody tr').forEach(tr=>tr.onclick=()=>{
  SEL=+tr.dataset.i;TIDX=SEL;const t=TR[SEL];XR=[IMAP[t.st]-16,IMAP[t.en]+16];draw();});
}

function comparison(){
 const p=P(),rows=[];
 const plans=[['Физики, без стопа',{ymode:'off',mode:'fut',sl:0}],
  ['Физики, стоп 400',{ymode:'off',mode:'fut',sl:400}],
  ['Юрлица подтверждают',{ymode:'confirm',mode:'fut',sl:0}],
  ['Юрлица veto',{ymode:'veto',mode:'fut',sl:0}],
  ['За юриками (сутки)',{ymode:'follow',mode:'fut',sl:0}],
  ['Против юриков (сутки)',{ymode:'fade',mode:'fut',sl:0}],
  ['События: обе стороны, за каждым',{ymode:'ev_follow',mode:'fut',sl:0},null],
  ['События: продают → шорт',{ymode:'ev_follow',mode:'fut',sl:0},'yur_short'],
  ['События: покупают → шорт',{ymode:'ev_fade',mode:'fut',sl:0},'yur_long'],
  ['Контроль: всегда шорт',{ymode:'beta_short',mode:'fut',sl:0},null],
  ['Бинарная эмуляция',{ymode:'off',mode:'bin'}],
  ['Реальный опцион',{ymode:'off',mode:'real'}]];
 plans.forEach(([lab,ov,side])=>{
  const q={...p,...ov};
  const t=side?simEvents(DATA[SYM],q,side):allTrades(SYM,q);
  const n=t.length,s=t.reduce((a,x)=>a+x.pnl,0);
  const [lo,hi]=boot(t.map(x=>x.pnl));
  rows.push({lab,n,s,per:n?s/n:NaN,lo,hi,unit:'₽',
   hit:n?100*t.filter(x=>x.reason==='take'||x.reason==='win').length/n:NaN});});
 $('cmp').innerHTML='<thead><tr><th class="l">режим</th><th>сделок</th><th>цель %</th><th>итог</th>'+
  '<th>на сделку</th><th>интервал</th><th>значимо</th></tr></thead><tbody>'+
  rows.map(r=>`<tr><td class="l">${r.lab}</td><td>${nf(r.n)}</td><td>${nf(r.hit,1)}</td>
   <td style="color:${r.s>=0?CV('--bull'):CV('--bear')}">${nf(r.s,1)} ${r.unit}</td>
   <td>${nf(r.per,1)}</td><td>${nf(r.lo,1)} … ${nf(r.hi,1)}</td>
   <td style="color:${(r.lo>0||r.hi<0)?CV('--bull'):CV('--dim')}">${(r.lo>0||r.hi<0)?'да':'нет'}</td></tr>`).join('')+'</tbody>';
 $('cmpnote').innerHTML='Интервалы — бутстрап 2500 пересэмплирований по сделкам. При перекрытии позиций '+
  'сделки не независимы, поэтому интервалы занижены — режим «максимум 1 позиция» даёт честную оценку.';
}

const SWK=['сторона','вариант','тейк','сделок','попаданий_%','train_на_сделку','test_на_сделку',
 'всё_на_сделку','CI_низ','CI_верх','худшая','медиана_MAE','единица'];
let SWS={k:'тейк',d:1};
function renderSweep(){
 const s=SW[SYM];
 if(!s||!s.grid.length){$('swnote').innerHTML='<div class="warn">Для '+SYM+' сетка пуста: сессий слишком мало для разделения train/test.</div>';
  ['swplot','maeplot'].forEach(i=>{try{Plotly.purge(i)}catch(e){}});$('swpick').innerHTML='';$('swtbl').innerHTML='';return;}
 const sides=[...new Set(s.grid.map(r=>r['сторона']))],vars=[...new Set(s.grid.map(r=>r['вариант']))];
 if(!$('swside').options.length){$('swside').innerHTML=sides.map(x=>`<option>${x}</option>`).join('');
  $('swvar').innerHTML=vars.map(x=>`<option>${x}</option>`).join('');}
 const side=$('swside').value||sides[0],va=$('swvar').value||vars[0];
 const g=s.grid.filter(r=>r['сторона']===side&&r['вариант']===va).sort((a,b)=>a['тейк']-b['тейк']);
 const X=g.map(r=>r['тейк']),unit=g.length?g[0]['единица']:'п';
 const base={paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:'rgba(0,0,0,0)',
  font:{color:CV('--tx'),family:'Inter,system-ui',size:11},hovermode:'x unified',dragmode:'pan',
  legend:{orientation:'h',y:1.16}};
 Plotly.react('swplot',[
  {x:X,y:g.map(r=>r['CI_верх']).concat(X.slice().reverse()),showlegend:false,hoverinfo:'skip',
   type:'scatter',mode:'lines',line:{width:0}},
  {x:X.slice().reverse(),y:g.map(r=>r['CI_низ']).reverse(),fill:'tonexty',
   fillcolor:'rgba(34,211,238,.13)',line:{width:0},name:'интервал с поправкой',hoverinfo:'skip'},
  {x:X,y:g.map(r=>r['всё_на_сделку']),mode:'lines+markers',name:'всё',line:{color:CV('--cyan'),width:2.6}},
  {x:X,y:g.map(r=>r['train_на_сделку']),mode:'lines+markers',name:'train',line:{color:CV('--blue'),width:2,dash:'dash'}},
  {x:X,y:g.map(r=>r['test_на_сделку']),mode:'lines+markers',name:'test',line:{color:CV('--amber'),width:2,dash:'dot'}}],
  {...base,margin:{l:64,r:20,t:26,b:38},title:{text:'Среднее на сделку против тейка, '+unit,font:{size:12}},
   xaxis:{title:'тейк, пунктов',gridcolor:'rgba(30,48,80,.55)'},
   yaxis:{title:unit,gridcolor:'rgba(30,48,80,.55)',zeroline:true,zerolinecolor:CV('--dim')}},
  {displayModeBar:false,responsive:true,scrollZoom:true});
 const mg=g.filter(r=>r['медиана_MAE']!=null);
 Plotly.react('maeplot',[
  {x:mg.map(r=>r['тейк']),y:mg.map(r=>r['медиана_MAE']),mode:'lines+markers',name:'медиана MAE',
   line:{color:CV('--mag'),width:2.6}},
  {x:mg.map(r=>r['тейк']),y:mg.map(r=>r['тейк']),mode:'lines',name:'тейк = MAE',
   line:{color:CV('--dim'),width:1,dash:'dot'}}],
  {...base,margin:{l:64,r:20,t:26,b:38},title:{text:'Ход против позиции до выхода',font:{size:12}},
   xaxis:{title:'тейк, пунктов',gridcolor:'rgba(30,48,80,.55)'},
   yaxis:{title:'пунктов',gridcolor:'rgba(30,48,80,.55)'}},{displayModeBar:false,responsive:true});
 const pk=s.pick;
 $('swpick').innerHTML='<thead><tr>'+Object.keys(pk[0]||{}).map(k=>
  `<th class="${typeof pk[0][k]==='number'?'':'l'}">${k.replace(/_/g,' ')}</th>`).join('')+'</tr></thead><tbody>'+
  pk.map(r=>'<tr>'+Object.entries(r).map(([k,v])=>{
   const col=k==='значимо_с_поправкой'?(v==='да'?CV('--bull'):CV('--bear')):(typeof v==='number'&&v<0?CV('--bear'):'inherit');
   return `<td class="${typeof v==='number'?'':'l'}" style="color:${col}">${typeof v==='number'?nf(v,1):v}</td>`;}).join('')+'</tr>').join('')+'</tbody>';
 const q=$('swq').value.toLowerCase();
 let rows=s.grid.filter(r=>!q||JSON.stringify(r).toLowerCase().includes(q));
 rows=rows.slice().sort((a,b)=>{const x=a[SWS.k],y=b[SWS.k];if(x==null)return 1;if(y==null)return -1;
  return (typeof x==='string'?x.localeCompare(y):x-y)*SWS.d;});
 $('swtbl').innerHTML='<thead><tr>'+SWK.map(k=>
  `<th class="${['сторона','вариант','единица'].includes(k)?'l':''}" data-k="${k}">${k.replace(/_/g,' ')}${SWS.k===k?(SWS.d>0?' ▲':' ▼'):''}</th>`).join('')+
  '</tr></thead><tbody>'+rows.map(r=>'<tr>'+SWK.map(k=>{const v=r[k],num=typeof v==='number';
   const col=num&&v<0?CV('--bear'):(num&&v>0&&k.includes('на_сделку')?CV('--bull'):'inherit');
   return `<td class="${num?'':'l'}" style="color:${col}">${v==null?'—':(num?nf(v,1):v)}</td>`;}).join('')+'</tr>').join('')+'</tbody>';
 $('swcnt').textContent=`${rows.length} / ${s.grid.length}`;
 $('swtbl').querySelectorAll('thead th').forEach(th=>th.onclick=()=>{
  const k=th.dataset.k;SWS.d=SWS.k===k?-SWS.d:1;SWS.k=k;renderSweep();});
 $('swcut').textContent=`граница train/test ${s.cut} · тейков ${s.tps.length} · α ${(0.05/s.tps.length).toFixed(4)}`;
 const sig=s.pick.filter(r=>r['значимо_с_поправкой']==='да').length;
 const dv=s.grid.filter(r=>r['вариант']==='фьючерс без стопа'&&r['train_n']>0&&r['test_n']>0)
  .map(r=>({t:r['тейк'],tr:r['train_на_сделку'],te:r['test_на_сделку'],sd:r['сторона'],
            d:Math.abs(r['test_на_сделку']-r['train_на_сделку'])})).sort((a,b)=>b.d-a.d)[0];
 const mm=t=>{const r=s.grid.find(x=>x['вариант']==='фьючерс без стопа'&&x['тейк']===t);return r?r['медиана_MAE']:null;};
 const t1=s.tps[Math.min(2,s.tps.length-1)],t2=s.tps[Math.min(5,s.tps.length-1)];
 const optw=DATA[SYM].minstep<1?'<div class="warn"><b>Опционные строки неприменимы.</b> Страйк-сетка 500 пунктов рассчитана на Si; при шаге цены меньше 1 опционные варианты сетки — артефакт модели, а не оценка.</div>':'';
 $('swnote').innerHTML=`<div class="${sig?'good':'bad'}"><b>Значимых с поправкой: ${sig} из ${s.pick.length}.</b>
  ${dv?`Максимальное расхождение половин: ${dv.sd}, тейк ${nf(dv.t)} шагов — train ${nf(dv.tr,1)}, test ${nf(dv.te,1)}. Систематическое расхождение по знаку — признак шума, а не устойчивого оптимума.`:''}</div>
  <div class="warn"><b>Практический вывод.</b> Медианный ход против позиции: при тейке ${nf(t1)} шагов — ${nf(mm(t1))} шагов, при ${nf(t2)} — ${nf(mm(t2))} шагов.
  Стоп ближе медианного хода против позиции отсекает большинство сделок, поэтому «стоп = 2×тейк» почти везде отрицателен.</div>${optw}`;
}

function tblFrom(el,rows,cols){
 if(!rows.length){$(el).innerHTML='<tbody><tr><td class="l note">нет строк</td></tr></tbody>';return;}
 $(el).innerHTML='<thead><tr>'+cols.map(c=>`<th class="${c.l?'l':''}">${c.t}</th>`).join('')+'</tr></thead><tbody>'+
  rows.map(r=>'<tr>'+cols.map(c=>{const v=r[c.k],num=typeof v==='number';
   let col='inherit';
   if(c.signed&&num)col=v>=0?CV('--bull'):CV('--bear');
   if(c.k==='значимо')col=v==='да'?CV('--bull'):CV('--dim');
   return `<td class="${num?'':'l'}" style="color:${col}">${v==null?'—':(num?nf(v,1):v)}</td>`;}).join('')+'</tr>').join('')+'</tbody>';
}
function renderYur(){
 const S=DATA[SYM],ss=S.sessions,clean=ss.filter(x=>x.clean).length;
 $('ycov').textContent=`сессий ${ss.length}, с чистыми данными юрлиц ${clean}, событий ${nf(S.events.length)}`;
 const beta=YB[SYM]||[],daily=YD[SYM]||[];
 const pickSet=OVERLAP?beta.filter(r=>r.режим==='overlap'):beta.filter(r=>r.режим==='seq');
 tblFrom('ybeta',pickSet,[{k:'вариант',t:'вариант · нулевая модель',l:1},
  {k:'сделок',t:'сделок'},{k:'тейк_%',t:'цель %'},
  {k:'на_сделку',t:'на сделку',signed:1},
  {k:'null_низ',t:'нуль 2.5%',signed:1},{k:'null_верх',t:'нуль 97.5%',signed:1},
  {k:'p_value',t:'p-value'}]);
 tblFrom('ydaily',daily,[{k:'метрика',t:'метрика',l:1},{k:'правило',t:'правило',l:1},
  {k:'порог',t:'порог'},{k:'сделок',t:'сделок'},{k:'на_сделку',t:'на сделку',signed:1},
  {k:'train',t:'train',signed:1},{k:'test',t:'test',signed:1},{k:'значимо',t:'значимо'}]);
 const xs=ss.map(x=>x.s),ysv=ss.map(x=>x.clean?x.ys:null),ylv=ss.map(x=>x.clean?x.yl:null);
 Plotly.react('yplot',[
  {x:xs,y:ysv,type:'bar',name:'Δ шортов юрлиц',marker:{color:CV('--mag')},
   hovertemplate:'<b>%{x}</b><br>Δ шортов: %{y}<br>больше нуля — юрлица продают<extra></extra>'},
  {x:xs,y:ylv,type:'bar',name:'Δ лонгов юрлиц',marker:{color:CV('--vio')},
   hovertemplate:'<b>%{x}</b><br>Δ лонгов: %{y}<extra></extra>'}],
  {paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:'rgba(0,0,0,0)',barmode:'group',bargap:.3,
   font:{color:CV('--tx'),family:'Inter,system-ui',size:11},margin:{l:70,r:20,t:26,b:60},
   title:{text:'Юрлица по биржевым сессиям · знаковый нетто за сутки',font:{size:12}},
   xaxis:{tickangle:-45,nticks:22,gridcolor:'rgba(30,48,80,.4)'},
   yaxis:{title:'контрактов',gridcolor:'rgba(30,48,80,.55)',zeroline:true,zerolinecolor:CV('--dim')},
   legend:{orientation:'h',y:1.14}},{displayModeBar:false,responsive:true});
 // [FIX null] сравнение с перестановочным нулём вместо тавтологии
 const pairs=[];
 pickSet.filter(r=>r['тип']==='сигнал').forEach(sg=>{
  const g=t=>pickSet.find(r=>r['план']===sg['план']&&r['тип']===t)||{};
  const rnd=g('random'), bt=g('beta'), inv=g('инверсия');
  pairs.push({name:sg['вариант'],sig:sg['на_сделку'],beta:bt['на_сделку'],
   nullm:rnd['на_сделку'],lo:rnd['null_низ'],hi:rnd['null_верх'],p:rnd['p_value'],
   inv:inv['на_сделку']});});
 const verdict=pairs.map(p=>{
  const good=(p.p!=null&&p.p<0.05);
  return `<tr><td class="l">${p.name}</td>
   <td style="color:${p.sig>=0?CV('--bull'):CV('--bear')};font-weight:800">${nf(p.sig,1)}</td>
   <td>${nf(p.beta,1)}</td><td>${nf(p.nullm,1)}</td>
   <td>${nf(p.lo,1)} … ${nf(p.hi,1)}</td>
   <td style="font-weight:800">${p.p==null?'—':nf(p.p,3)}</td>
   <td style="color:${p.inv>=0?CV('--bull'):CV('--bear')}">${nf(p.inv,1)}</td>
   <td class="l" style="color:${good?CV('--bull'):CV('--bear')};font-weight:800">${good?'отбор лучше случайного':'отбор не лучше случайного'}</td></tr>`;}).join('');
 const _S=DATA[SYM],_ch=100*(_S.c[_S.c.length-1]/_S.c[0]-1);
 $('ynote').innerHTML=`<div class="bad"><b>Главная ловушка.</b> Прибыльное событийное правило может оказаться
  просто шортом, а не отбором по стороне юрлиц: сравнивайте его с контролем направлением на тех же входах.
  ${SYM} за период ${_ch<0?'падал':'рос'} на ${nf(Math.abs(_ch),1)}%, поэтому прибыль может быть направлением рынка, а не сигналом.
  Контроль теперь входит в те же самые моменты, что и сигнал: раньше у него было своё
  расписание, и при «максимум 1 позиция» сравнивались разные выборки — отсюда противоречие,
  когда всегда-лонг выглядел лучше всегда-шорта в падающем рынке.</div>
  <div class="scroll" style="max-height:200px;margin:10px 0"><table>
  <thead><tr><th class="l">правило</th><th>сигнал</th><th>beta: все события</th>
  <th>случайные N</th><th>нуль 95%</th><th>p-value</th><th>инверсия</th>
  <th class="l">вывод</th></tr></thead><tbody>${verdict}</tbody></table></div>
  <div class="warn"><b>Как читать.</b> «Случайные N» — столько же входов, но выбранных случайно
  из всех событий, направление шорт, 400 перестановок. p-value — доля случайных выборок,
  оказавшихся не хуже сигнала; меньше 0.05 значит отбор по стороне юрлиц действительно что-то
  даёт. «Beta» — просто шортить на каждом событии. Прежний «контроль шорт в те же входы»
  был тавтологией: сигнал и так всегда шорт, поэтому разница была ровно 0.0.</div>
  <div class="warn"><b>Перекрытие.</b> ${nf(S.events.length)} событий на ${ss.length} сессий при
  удержании ${P().win} сессии — позиции массово пересекаются, бутстрап считает их независимыми
  и занижает интервалы. Кнопка «Максимум 1 позиция» даёт последовательную честную оценку.</div>
  <div class="warn"><b>Событийный слой причинный.</b> События берутся из <code>trubin_whale_flow_causal</code>: порог объёма — расширяющийся перцентиль только по прошлым барам (разогрев 60), без заглядывания вперёд. Legacy-таблица <code>trubin_whale_flow</code> считала перцентиль по всей выборке и завышала эффект: против юриков на CRZ6 +68.7 против +32.4 ₽/сделку, на SiU6 знак менялся с плюса на минус.</div>
  <div class="warn"><b>Дыры в данных.</b> В <code>trubin_daily</code> для SiZ6 17 суток из 145 пустые
  (<code>is_clean=0</code>), последние четыре дня целиком. <code>tradedate</code> не равен биржевой
  сессии: 12.12 и 13.12 относятся к сессии 14.12, поэтому суточные значения агрегированы по сессии.</div>`;
}

function renderVetoCtl(){
 const rows=VT[SYM]||[];
 if(!rows.length){$('vetoctl').innerHTML='<tbody><tr><td class="l note">нет данных</td></tr></tbody>';return;}
 $('vetoctl').innerHTML='<thead><tr><th>тейк</th><th>порог юрлиц</th><th>сделок</th>'+
  '<th>на сделку</th><th>все без вето</th><th>чистые без вето</th><th>случайное выбрасывание</th>'+
  '<th>нуль 95%</th><th>p-value</th><th>худшая</th><th class="l">вывод</th></tr></thead><tbody>'+
  rows.map(r=>{const good=r['p_value']!==null&&r['p_value']<0.05;
   return `<tr><td>${nf(r['тейк'])}</td><td>×${nf(r['порог_ю'],1)}</td><td>${r['сделок']}</td>
   <td style="color:${r['на_сделку']>=0?CV('--bull'):CV('--bear')};font-weight:800">${nf(r['на_сделку'],1)}</td>
   <td>${nf(r['все_без_вето'],1)}</td><td>${nf(r['чистые_без_вето'],1)}</td>
   <td>${nf(r['случайное'],1)}</td><td>${nf(r['нуль_низ'],1)} … ${nf(r['нуль_верх'],1)}</td>
   <td style="font-weight:800">${nf(r['p_value'],4)}</td>
   <td style="color:${CV('--bear')}">${nf(r['худшая'])}</td>
   <td class="l" style="color:${good?CV('--bull'):CV('--dim')};font-weight:800">${r['вывод']}</td></tr>`;}).join('')+
  '</tbody>';
}

function legend(){
 const L=[['Свеча вверх',`<span class="g" style="background:${CV('--bull')}"></span>`,'закрытие ≥ открытия; 5 мин или агрегат'],
 ['Свеча вниз',`<span class="g" style="background:${CV('--bear')}"></span>`,'закрытие ниже открытия'],
 ['Фитиль',`<span class="g" style="background:${CV('--dim')}"></span>`,'диапазон high–low'],
 ['FIZ buy+',`<span class="g" style="background:${CV('--bull')}"></span>`,'валовые открывания лонг-счетов за сессию, вверх'],
 ['FIZ sell+',`<span class="g" style="background:${CV('--bear')}"></span>`,'валовые открывания шорт-счетов, вниз от нуля'],
 ['Накопление','тонкая линия того же цвета','как объём набирался внутри сессии; итог известен только на её закрытии'],
 ['YUR шорты',`<span class="g" style="background:${CV('--mag')}"></span>`,'Δ шортов юрлиц за сутки; больше нуля — юрлица продают'],
 ['YUR лонги',`<span class="g" style="background:${CV('--vio')}"></span>`,'Δ лонгов юрлиц за сутки'],
 ['Событие юрика',`<span class="g" style="background:${CV('--mag')};border-radius:2px"></span>`,'квадрат: явный юрик, flag=1 в trubin_whale_flow'],
 ['Вход','◆ жёлтый с обводкой','закрытие сигнальной сессии; для событий — open следующего бара'],
 ['Выход','● цвет по знаку','тейк, стоп или истечение окна'],
 ['Связь','— синяя линия','вход → выход одной сделки'],
 ['Удержание','▭ полоса по знаку','фон от входа до выхода'],
 ['Подпись у ромба','число','итог сделки; видна при ≤26 сделках в окне'],
 ['Эквити',`<span class="g" style="background:${CV('--cyan')}"></span>`,'накопленный итог по порядку выходов'],
 ['Граница сессии','┊ пунктир','начало биржевой сессии, счётчики сброшены'],
 ['Неоднозначный бар','счётчик в таблице','бар задел и тейк, и стоп; порядок неизвестен, взят стоп']];
 $('lg').innerHTML='<thead><tr><th class="l">элемент</th><th class="l">вид</th><th class="l">смысл</th></tr></thead><tbody>'+
  L.map(([a,b,c])=>`<tr><td class="l">${a}</td><td class="l">${b}</td><td class="l">${c}</td></tr>`).join('')+'</tbody>';
}

function method(){
 const p=P(),S=DATA[SYM];
 $('mnote').innerHTML=`
 <p><b>Сигнал физиков.</b> Валовые открывания счетов за сессию: сумма положительных приростов
 <code>pos_long_num</code> (buy+) и <code>|pos_short_num|</code> (sell+). Приросты и накопление
 считаются внутри сессии, как в <code>fiz_cumulative.py</code>, где <code>diff()</code> и
 <code>cumsum()</code> сгруппированы по <code>session_id</code>. Первый бар сессии не наследует вчера.</p>
 <p><b>Порог.</b> База «${BASENAME[p.base]||p.base}» только по прошлым сессиям, разогрев ${p.warm}.
 Заглядывания вперёд нет. Итог сессии известен на её закрытии, поэтому столбец стоит на последнем
 баре, а не на первом.</p>
 <p><b>Валовое против нетто.</b> Валовое — сумма только положительных приростов счетов за сессию.
 Нетто — число счетов на закрытии минус на открытии. Среднее нетто по всем дням около нуля
 (−32 по лонгам, −9.6 по шортам, отрицательных 52 и 55 из 107), поэтому планка «× среднее»
 вырождается и пропускает почти всё. В базе «нетто по открытым» среднее берётся только по дням
 с положительным нетто: планка положительная и выше, сигналов реже. На пороге ×1.2 это
 36 сделок вместо 46, 136.8 пункта на сделку против 133.8, и половины выборки согласны лучше:
 train 150.0 / test 120.2 против 97.5 / 180.9 у валового. Убыточная сделка 05.08, ради которой
 проверялась идея, в этой базе исчезает. Худшая сделка та же −2025, значимых 0 из 30.</p>
 <p><b>Юрлица.</b> <code>trubin_daily.d_yur_short</code> — знаковый нетто: больше нуля означает рост
 шортов. Баланс <code>d_fiz_long+d_yur_long = d_fiz_short+d_yur_short = d_oi</code> проверен,
 расхождение больше 1 только на 2 сутках из 145. Сырой <code>pos_short</code> в
 <code>futoi_data</code> отрицательный (139 600 строк), а <code>pos_short_num</code> положительный —
 это разные конвенции, не противоречие.</p>
 <p><b>Безразмерный тейк.</b> Медианный размах сессии: SiZ6 1010 шагов (1.22% цены),
 SiU6 1171 (1.39%), CRZ6 145 (1.17%). Тейк <b>0.3 размаха</b> даёт на SiZ6 303 шага — почти
 те 300, что найдены подбором; на SiU6 351 шаг и 135.6 ₽ на сделку вместо 94.6 при 300 шагах;
 на CRZ6 43.5 шага и 83.9% целей вместо 9.7%. Один коэффициент вместо трёх наборов чисел.
 В долях номинала на сделку: SiZ6 0.168%, SiU6 ~0.16%, CRZ6 0.112% — один порядок.</p>
 <p><b>Текущий масштаб.</b> ${SYM}: шаг ${DATA[SYM].minstep}, стоимость шага
 ${DATA[SYM].stepprice} ₽, медианный размах сессии
 ${nf(DATA[SYM].medrange/DATA[SYM].minstep)} шагов, ГО ${nf(DATA[SYM].go)} ₽,
 сбор ${DATA[SYM].fee} ₽, спецификация по ${DATA[SYM].specsrc}. Тейк, стоп и издержки
 задаются в шагах и переводятся в цену через шаг; итоги в рублях на один контракт.</p>
 <p><b>Единицы и издержки.</b> SiZ6: MINSTEP 1.0, STEPPRICE 1.0 → 1 пункт = 1 ₽ на контракт,
 ГО 12 558,50 ₽, биржевой сбор 3,88 ₽. В расчёте издержки ${p.cost} пунктов — <b>оценка</b>,
 не измерена по сделкам. Спред опциона ${p.spr} ₽ наблюдён в цепочке 16.12.2026.</p>
 <div class="bad"><b>Бинарная эмуляция — не биржевой инструмент.</b> Выплата «теряю максимум премию,
 а при тейке получаю цель и сохраняю премию» на MOEX не существует. Реальный опцион на тех же
 сигналах давал −27 ₽ на сделку: дельта около 0.5, ход базового актива на 200 пунктов приносит
 опциону ~100 ₽ грязными и ~55 ₽ после спреда и тетры, а премия не возвращается.</div>
 <div class="warn"><b>Не смоделировано.</b> Динамика IV: при падении рынка волатильность обычно растёт,
 и пут дорожает сильнее, чем на одну дельту — единственный механизм, способный улучшить результат
 PUT. Исторических котировок опционов в проекте нет, IV взята константой. Проскальзывание на входе
 по цене закрытия и плата за перенос маржи через ночь не учтены.</div>
 <div class="warn"><b>Выборка и режим.</b> ${S.sessions.length} сессий, один направленный режим —
 снижение SiZ6. Второй период систематически легче: test лучше train почти в каждой строке сетки,
 включая заведомо плохие конфигурации, поэтому совпадение знаков не является подтверждением.
 При перекрытии позиций сделки не независимы и интервалы занижены.</div>
 <p><b>Длина сессий.</b> От 72 до 420 баров (медиана 201): выходные торги биржи относятся к следующей
 сессии, например 17.10 и 18.12 входят в сессию 19.10. Среднее по сессиям смешивает однодневные и
 трёхдневные — неучтённый перекос.</p>
 <p><b>Экспирация.</b> SiZ6 истёк 17.12.2026. Живой перенос возможен только на SiH7; опционы в цепочке
 висят на серии Si-3.27.</p>
 <p><b>Эталон Python для сверки:</b> <code>${JSON.stringify(REF[SYM]||{})}</code> — тейк 300,
 порог ×1.2, окно 3, разогрев 5, издержки 3. Страница на этих настройках обязана дать те же числа.</p>`;
}

function refresh(){TR=allTrades(SYM,P());SEL=null;XR=null;AGC={};SESSIDX=null;
 comparison();method();renderSweep();renderYur();renderVetoCtl();draw();}
for(const _s in DATA){DATA[_s].events_causal=DATA[_s].events;}
var _es=$('evsrc'); if(_es){_es.addEventListener('change',function(){var S=DATA[SYM];
 S.events=_es.value==='legacy'?S.events_legacy:S.events_causal;refresh();});}
function setSym(s){SYM=s;const S=DATA[s],d=t=>new Date(t*1000).toISOString().slice(0,10);
 $('d1').value=d(S.t[S.t.length-1]);$('d0').value=d(S.t[0]);
 localStorage.setItem('flowsym',s);refresh();}
function sync(){
 const fr=$('tpunit').value==='frac';
 $('tplab').textContent=fr?'Тейк, % размаха':'Тейк, шагов';
 $('tpo').textContent=fr?(+$('tp').value/100).toFixed(2):$('tp').value;
 $('slo').textContent=$('sl').value;
 $('wino').textContent=$('win').value;$('multo').textContent=(+$('mult').value).toFixed(2);
 $('ymulto').textContent=(+$('ymult').value).toFixed(1);
 ['h1','h2','h3','h4'].forEach(i=>$(i+'o').textContent=$(i).value);
 const m=$('mode').value;
 $('rsl').style.display=m==='fut'?'':'none';
 $('rprem').style.display=m==='bin'?'':'none';
 ['rten','riv','rspr'].forEach(i=>$(i).style.display=m==='real'?'':'none');
}
function csvDownload(name,rows,cols){
 const body=[cols.join(',')].concat(rows.map(r=>cols.map(c=>{
  const v=r[c];return v==null?'':String(v).replace(/,/g,'.');}).join(','))).join('\n');
 const a=document.createElement('a');
 a.href=URL.createObjectURL(new Blob(['\ufeff'+body],{type:'text/csv;charset=utf-8'}));
 a.download=name;a.click();URL.revokeObjectURL(a.href);
}
function init(){
 const B=document.getElementById('built');
 if(B)B.textContent='сборка '+META.built;
 const syms=Object.keys(DATA);
 $('sym').innerHTML=syms.map(s=>`<option>${s}</option>`).join('');
 SYM=localStorage.getItem('flowsym')||syms[0];if(!DATA[SYM])SYM=syms[0];$('sym').value=SYM;
 const S=DATA[SYM],d=t=>new Date(t*1000).toISOString().slice(0,10);
 $('d1').value=d(S.t[S.t.length-1]);$('d0').value=d(S.t[0]);
 const th=localStorage.getItem('flowtheme')||'dark';
 document.documentElement.setAttribute('data-theme',th);
 $('theme').onclick=()=>{const cur=document.documentElement.getAttribute('data-theme')==='light'?'dark':'light';
  document.documentElement.setAttribute('data-theme',cur);localStorage.setItem('flowtheme',cur);
  AGC={};refresh();};
 ['tp','sl','win','mult','ymult','h1','h2','h3','h4'].forEach(i=>$(i).oninput=()=>{sync();refresh();});
 ['mode','side','base','ymode','ymet','gran','prem','ten','iv','spr','cost','warm','yratio','d0','d1','tpunit']
  .forEach(i=>$(i).onchange=()=>{sync();GRAN=+$('gran').value;refresh();});
 $('sym').onchange=()=>setSym($('sym').value);
 $('tpunit').onchange=()=>{const fr=$('tpunit').value==='frac',t=$('tp');
  if(fr){t.min=5;t.max=150;t.step=5;t.value=30;}else{t.min=50;t.max=1200;t.step=25;t.value=300;}
  sync();refresh();};
 $('all').onclick=()=>{const T=DATA[SYM].t;
  $('d0').value=new Date(T[0]*1000).toISOString().slice(0,10);
  $('d1').value=new Date(T[T.length-1]*1000).toISOString().slice(0,10);refresh();};
 $('last7').onclick=()=>{const T=DATA[SYM].t;
  $('d1').value=new Date(T[T.length-1]*1000).toISOString().slice(0,10);
  $('d0').value=new Date(Math.max(T[0],T[T.length-1]-7*86400)*1000).toISOString().slice(0,10);refresh();};
 $('reset').onclick=()=>{XR=null;SEL=null;draw();};
 $('autoy').onclick=()=>{AUTOY=!AUTOY;$('autoy').classList.toggle('on',AUTOY);draw();};
 $('cum').onclick=()=>{CUM=!CUM;$('cum').classList.toggle('on',CUM);draw();};
 $('fit').onclick=fitTrades;
 $('prev').onclick=()=>goTrade(-1);$('›').onclick=()=>goTrade(1);
 $('rnd').onclick=()=>{if(!TR.length)return;SEL=(Math.random()*TR.length)|0;TIDX=SEL;
  const t=TR[SEL];XR=[IMAP[t.st]-16,IMAP[t.en]+16];draw();};
 $('yoverlap').onclick=()=>{OVERLAP=!OVERLAP;$('yoverlap').classList.toggle('on',OVERLAP);
  $('yoverlap').textContent=OVERLAP?'Перекрытие позиций':'Максимум 1 позиция';refresh();};
 $('yovl').onclick=()=>{OVERLAP=true;$('yovl').classList.add('on');$('yseq').classList.remove('on');
  $('yoverlap').classList.add('on');$('yoverlap').textContent='Перекрытие позиций';refresh();};
 $('yseq').onclick=()=>{OVERLAP=false;$('yseq').classList.add('on');$('yovl').classList.remove('on');
  $('yoverlap').classList.remove('on');$('yoverlap').textContent='Максимум 1 позиция';refresh();};
 $('replay').onclick=()=>{REPLAY=!REPLAY;$('replay').classList.toggle('on',REPLAY);
  CUR=REPLAY?0:1;$('cur').value=CUR*100;localStorage.setItem('flowreplay',REPLAY?'1':'0');draw();};
 $('step').onclick=()=>{CUR=Math.min(1,CUR+.02);$('cur').value=CUR*100;
  if(!REPLAY){REPLAY=true;$('replay').classList.add('on');}draw();};
 $('cur').oninput=()=>{CUR=+$('cur').value/100;
  if(!REPLAY){REPLAY=true;$('replay').classList.add('on');}draw();};
 ['q','fdir','fres'].forEach(i=>$(i).oninput=()=>draw());
 $('clr').onclick=()=>{$('q').value='';$('fdir').value='';$('fres').value='';draw();};
 $('csv').onclick=()=>csvDownload('flow_trades_'+SYM+'.csv',TR,COLS.map(c=>c[0]));
 $('swcsv').onclick=()=>{const s=SW[SYM];if(s&&s.grid.length)csvDownload('tp_sweep_'+SYM+'.csv',s.grid,SWK);};
 $('swside').onchange=renderSweep;$('swvar').onchange=renderSweep;$('swq').oninput=renderSweep;
 $('swapply').onclick=()=>{const s=SW[SYM];if(!s||!s.pick.length)return;
  const r=s.pick.find(x=>x['сторона']===$('swside').value&&x['вариант']===$('swvar').value);
  if(!r)return;$('tpunit').value='steps';
  const t=$('tp');t.min=50;t.max=1200;t.step=25;t.value=r['тейк_по_train'];
  $('sl').value=String(r['вариант']).indexOf('стоп=2')>=0?2*r['тейк_по_train']:0;
  $('mode').value=String(r['вариант']).indexOf('опцион')>=0?'real':'fut';
  $('side').value=String(r['сторона']).indexOf('лонг')>=0?'buy':'sell';
  $('ymode').value='off';sync();refresh();};
 document.onkeydown=e=>{
  if(['INPUT','SELECT','TEXTAREA'].includes(e.target.tagName))return;
  const k=e.key.toLowerCase();
  if(k==='r')$('reset').click(); else if(k==='y')$('autoy').click();
  else if(k==='e')$('csv').click(); else if(k==='a')fitTrades();
  else if(k==='n')goTrade(1); else if(k==='p')goTrade(-1);
  else if(k==='t')$('theme').click();
  else if(k===' '){e.preventDefault();$('step').click();}
  else if(k==='arrowright')$('step').click();
  else if(k==='arrowleft'){CUR=Math.max(0,CUR-.02);$('cur').value=CUR*100;draw();}};
 const secs=[...document.querySelectorAll('section')],links=[...document.querySelectorAll('nav a')];
 const io=new IntersectionObserver(es=>{es.forEach(en=>{if(en.isIntersecting){
  links.forEach(l=>l.classList.toggle('on',l.getAttribute('href')==='#'+en.target.id));}});},
  {rootMargin:'-70px 0px -70% 0px'});
 secs.forEach(s=>io.observe(s));
 $('plot').on('plotly_relayout',ev=>{
  if(ev['xaxis.range[0]']!==undefined){XR=[ev['xaxis.range[0]'],ev['xaxis.range[1]']];return;}
  if(ev['xaxis.range']){XR=ev['xaxis.range'].slice();return;}
  if(ev['xaxis.autorange']){XR=null;setTimeout(()=>{if(!BUSY)draw();},120);}});
 REPLAY=localStorage.getItem('flowreplay')==='1';
 $('replay').classList.toggle('on',REPLAY);CUR=REPLAY?0:1;$('cur').value=CUR*100;
 sync();legend();refresh();
 $('embednote').innerHTML='Встроены все бары, сессии и события. '+
  Object.keys(DATA).map(s=>{const n=DATA[s].sessions.length,c=DATA[s].sessions.filter(x=>x.clean).length;
   return `${s}: ${nf(DATA[s].c.length)} баров, ${n} сессий (чистых юрлиц ${c}), ${nf(DATA[s].events.length)} событий`;}).join(' · ');
}
init();
</script></body></html>
'''


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbols', default='SiZ6,SiH7')
    ap.add_argument('--out', default='fiz_trades.html')
    ap.add_argument('--tp', type=float, default=300.0)
    ap.add_argument('--window', type=int, default=3)
    ap.add_argument('--warm', type=int, default=5)
    ap.add_argument('--cost', type=float, default=3.0)
    ap.add_argument('--fiz-mult', type=float, default=1.2)
    ap.add_argument('--no-sweep', action='store_true')
    a = ap.parse_args()

    from datetime import datetime as _dt
    data, ref, sw, yb, yd, vt, meta = {}, {}, {}, {}, {}, {}, {'unit': {}, 'built': _dt.now().strftime('%Y-%m-%d %H:%M:%S')}
    for sym in [x.strip() for x in a.symbols.split(',') if x.strip()]:
        packed = pack(sym)
        if packed is None:
            print(f'{sym}: нет данных, пропуск'); continue
        blob, m, st = packed
        # [NEW scale] масштаб инструмента: шаг, стоимость шага и медианный
        # размах сессии. Без них тейк/стоп/издержки в единицах цены означают
        # на юане в 1000 раз больше, чем на долларе.
        sp = fetch_spec(sym)
        blob['minstep'] = sp['minstep'] if sp else 1.0
        blob['stepprice'] = sp['stepprice'] if sp else 1.0
        blob['specsrc'] = (sp['src'] + ' (' + sp['tag'] + ')') if sp else 'недоступна'
        blob['go'] = sp['go'] if sp else None
        blob['fee'] = sp['fee'] if sp else None
        srange = m.groupby('sess', sort=True).apply(
            lambda g: float(g['high'].max() - g['low'].min()), include_groups=False)
        blob['medrange'] = float(srange.median())
        data[sym] = blob; meta['unit'][sym] = blob['stepprice']
        print(f'   масштаб: шаг {blob["minstep"]}, стоимость шага {blob["stepprice"]} ₽, '
              f'размах сессии {blob["medrange"]/blob["minstep"]:.0f} шагов, '
              f'0.3 размаха = {0.3*blob["medrange"]/blob["minstep"]:.1f} шагов, '
              f'спецификация {blob["specsrc"]}')
        ms, spx = blob['minstep'], blob['stepprice']
        tp_px, cost_px = a.tp * ms, a.cost * ms
        ref[sym] = reference(m, st, ms, blob['medrange'], spx)
        print(f'{sym}: баров {len(blob["c"])}, сессий {len(blob["sessions"])}, '
              f'чистых юрлиц {sum(1 for x in blob["sessions"] if x["clean"])}, '
              f'событий {len(blob["events"])}')
        print(f'   эталон {ref[sym]}')
        if not a.no_sweep:
            # [FIX scale-all] сетка тейка задаётся в шагах: подменяем TPS на
            # время вызова и возвращаем обратно, чтобы другие символы не пострадали
            orig = list(fts.TPS)
            fts.TPS = [t * ms for t in orig]
            try:
                g, cut = sweep(m, st, a.window, cost_px)
            finally:
                fts.TPS = orig
            if not g.empty:
                g = g.copy()
                pk = pick(g).copy()
                for cc in ('тейк', 'медиана_MAE'):
                    if cc in g.columns: g[cc] = g[cc] / ms
                    if cc in pk.columns: pk[cc] = pk[cc] / ms
                for cc in ('всё_на_сделку', 'train_на_сделку', 'test_на_сделку',
                           'CI_низ', 'CI_верх', 'худшая'):
                    if cc in g.columns: g[cc] = g[cc] / ms * spx
                    if cc in pk.columns: pk[cc] = pk[cc] / ms * spx
                if 'тейк_по_train' in pk.columns: pk['тейк_по_train'] = pk['тейк_по_train'] / ms
                sw[sym] = {'grid': _clean(g), 'pick': _clean(pk), 'cut': cut,
                           'tps': [int(x) for x in orig]}
                print(f'   сетка тейка {len(g)} строк, граница {cut}')
            else:
                sw[sym] = {'grid': [], 'pick': [], 'cut': None, 'tps': [int(x) for x in TPS]}
        else:
            sw[sym] = {'grid': [], 'pick': [], 'cut': None, 'tps': [int(x) for x in TPS]}
        try:
            ys = yur_sessions(sym, session_map(sym))
            cut = int(len(st) * 0.6)
            rows = []
            for met in ('cnt', 'num'):
                for rule in ('follow', 'fade', 'confirm_fiz', 'veto_fiz'):
                    for mult in (0.0, 1.0):
                        stt = _stat(_daily_both(m, st, ys, tp_px, a.window, a.warm, cost_px,
                                                a.fiz_mult, met, rule, mult), cut)
                        if not stt: continue
                        rows.append({'метрика': met, 'правило': rule, 'порог': mult,
                                     'сделок': stt['сделок'], 'на_сделку': stt['на_сделку'],
                                     'train': stt['train'], 'test': stt['test'],
                                     'значимо': 'нет'})
            yd[sym] = rows
            # [NEW vetoctl] контроль подмены для вето: чистые сутки без вето и
            # перестановочный тест на случайное выбрасывание того же числа сделок
            vc = []
            rng = np.random.default_rng(7)
            for tp_t in (300.0, 400.0, 500.0):
                tp = tp_t * ms
                base = veto_run(m, st, ys, tp, a.window, a.warm, cost_px, 'none', 0.0, 'cnt')
                if base.empty:
                    continue
                bc = base[base['sess'].isin(set(ys.index))]
                if len(bc) < 6:
                    continue
                pool = bc['pnl'].to_numpy(float)
                for ym in (1.0, 1.5, 2.0, 2.5):
                    vet = veto_run(m, st, ys, tp, a.window, a.warm, cost_px, 'veto', ym, 'cnt')
                    k = len(bc) - len(vet)
                    if vet.empty:
                        continue
                    if k <= 0:
                        # [FIX inert-veto] вето не сработало ни разу: показываем
                        # это явно, иначе таблица пуста и причина не видна
                        q = spx / ms
                        vc.append({'тейк': tp_t, 'порог_ю': ym, 'сделок': len(vet),
                                   'на_сделку': round(float(vet['pnl'].mean()) * q, 1),
                                   'все_без_вето': round(float(base['pnl'].mean()) * q, 1),
                                   'чистые_без_вето': round(float(bc['pnl'].mean()) * q, 1),
                                   'случайное': None, 'нуль_низ': None, 'нуль_верх': None,
                                   'p_value': None,
                                   'худшая': round(float(vet['pnl'].min()) * q),
                                   'вывод': 'вето не убирает сделок'})
                        continue
                    obs = float(vet['pnl'].mean())
                    null = np.array([float(pool[rng.choice(len(pool), size=len(pool)-k,
                                                           replace=False)].mean())
                                     for _ in range(2000)])
                    pv = float((null >= obs).mean())
                    k2 = spx / ms
                    vc.append({'тейк': tp_t, 'порог_ю': ym, 'сделок': len(vet),
                             'на_сделку': round(obs * k2, 1),
                             'все_без_вето': round(float(base['pnl'].mean()) * k2, 1),
                             'чистые_без_вето': round(float(bc['pnl'].mean()) * k2, 1),
                             'случайное': round(float(null.mean()) * k2, 1),
                             'нуль_низ': round(float(np.percentile(null, 2.5)) * k2, 1),
                             'нуль_верх': round(float(np.percentile(null, 97.5)) * k2, 1),
                             'p_value': round(pv, 4),
                             'худшая': round(float(vet['pnl'].min()) * k2),
                             'вывод': 'выделяется' if pv < 0.05 else 'не выделяется'})
            vt[sym] = vc
            print(f'   вето-контроль: {len(vc)} строк, '
                  f'выделяется {sum(1 for r in vc if r["p_value"] is not None and r["p_value"] < 0.05)}')
            evs = {s: whale_events(sym, s) for s in ('yur_short', 'yur_long')}
            ev_all = pd.concat([evs['yur_short'], evs['yur_long']],
                               ignore_index=True).sort_values('bar_ts')
            pool_all = _pool(m, st, ev_all, tp_px, a.window, cost_px)
            plans = [('За юриками: продают → шорт', 'yur_short'),
                     ('Против юриков: покупают → шорт', 'yur_long')]
            br = []
            for mode_name, no_ov in (('overlap', False), ('seq', True)):
                bmu, bn, bh = _mean_pool(pool_all, list(range(len(pool_all))), 'short', no_ov)
                for pi, (lab, want) in enumerate(plans):
                    sel = [k for k, t in enumerate(pool_all) if t['side'] == want]
                    smu, sn, sh = _mean_pool(pool_all, sel, 'short', no_ov)
                    lmu, ln, lh = _mean_pool(pool_all, sel, 'long', no_ov)
                    if not np.isfinite(smu):
                        continue
                    br.append({'режим': mode_name, 'план': pi, 'тип': 'сигнал',
                               'вариант': lab, 'сделок': sn, 'тейк_%': round(sh, 1),
                               'на_сделку': round(smu, 1)})
                    br.append({'режим': mode_name, 'план': pi, 'тип': 'beta',
                               'вариант': '　↳ beta: шорт на каждом событии',
                               'сделок': bn, 'тейк_%': round(bh, 1),
                               'на_сделку': round(bmu, 1)})
                    nl = _rand_null(pool_all, len(sel), 'short', no_ov, smu)
                    if nl:
                        br.append({'режим': mode_name, 'план': pi, 'тип': 'random',
                                   'вариант': f'　↳ случайные {len(sel)} событий, шорт',
                                   'сделок': nl['null_сделок'], 'тейк_%': None,
                                   'на_сделку': nl['null_среднее'],
                                   'null_низ': nl['null_низ'], 'null_верх': nl['null_верх'],
                                   'p_value': nl['p_value']})
                    br.append({'режим': mode_name, 'план': pi, 'тип': 'инверсия',
                               'вариант': '　↳ инверсия: лонг в те же входы',
                               'сделок': ln, 'тейк_%': round(lh, 1),
                               'на_сделку': round(lmu, 1)})
            yb[sym] = br
            print(f'   юрлица: суточных правил {len(rows)}, строк контроля {len(br)}')
            for r in br:
                pv = r.get('p_value')
                print(f"      {r['режим']:7s} план{r['план']} {r['тип']:9s} "
                      f"{r['сделок']:5d} сделок {r['на_сделку']:8.1f} п/сделку"
                      + (f"  p={pv}" if pv is not None else ''))
        except Exception as e:
            print(f'   юрлица: {type(e).__name__}: {str(e)[:140]}')
            import traceback as _tb; _tb.print_exc()
            yd[sym] = []; yb[sym] = []; vt[sym] = []

    if not data:
        print('нечего встраивать'); return 1
    html = (HTML.replace('__DATA__', json.dumps(data, separators=(',', ':'), allow_nan=False))
                .replace('__REF__', json.dumps(ref, separators=(',', ':'), allow_nan=False))
                .replace('__SWEEP__', json.dumps(sw, separators=(',', ':'), allow_nan=False))
                .replace('__YBETA__', json.dumps(yb, separators=(',', ':'), allow_nan=False))
                .replace('__YDAILY__', json.dumps(yd, separators=(',', ':'), allow_nan=False))
                .replace('__VETOCTL__', json.dumps(vt, separators=(',', ':'), allow_nan=False))
                .replace('__META__', json.dumps(meta, separators=(',', ':'), allow_nan=False)))
    out = BASE / a.out
    out.write_text(html, encoding='utf-8')
    print(f'\nфайл {out}  {out.stat().st_size/1e6:.2f} МБ')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
