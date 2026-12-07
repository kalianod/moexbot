#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
fiz_cumulative.py — накопительные гистограммы потоков физических лиц (FIZ).

Панель 1 (ЛОНГИ / buy):
    show_fiz_buy_plus  -> зелёная гистограмма, накопление ОТКРЫТЫХ лонгов с начала дня/сессии
    show_fiz_buy_minus -> красная гистограмма, накопление ЗАКРЫТЫХ лонгов

Панель 2 (ШОРТЫ / sell), отдельно ниже:
    show_fiz_sell_plus  -> зелёная гистограмма, накопление ОТКРЫТЫХ шортов
    show_fiz_sell_minus -> красная гистограмма, накопление ЗАКРЫТЫХ шортов

Источник: futoi.db / futoi_data (clgroup='FIZ'), поля pos_long, pos_short.
Модуль аддитивный: ничего в существующем коде не меняет и не удаляет.
"""

from __future__ import annotations

import argparse
import inspect
import sqlite3
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / 'futoi.db'

# ---------------------------------------------------------------- палитра
BG        = '#0A0E14'
PANEL     = '#111925'
PLOT      = '#0C121B'
GRID      = '#1C2836'
AXIS      = '#2A3A4D'
ZERO      = '#33465C'
TEXT      = '#E8F0F7'
MUTED     = '#7E93A8'
OPEN_C    = '#00E58C'
CLOSE_C   = '#FF2E63'
NET_C     = '#FFC24B'
BUY_ACC   = '#39A0FF'
SELL_ACC  = '#B06CFF'
SESSION_C = '#4C6B8A'

GREEN_SCALE = [[0.0, '#0A3A28'], [0.45, '#0FA36B'], [1.0, '#00E58C']]
RED_SCALE   = [[0.0, '#3A0715'], [0.45, '#B31237'], [1.0, '#FF2E63']]

HOUR_NAMES = {-1: 'пре', 7: 'утро', 10: 'день', 19: 'вечер'}


# ---------------------------------------------------------------- утилиты
def _num(v, sign=False):
    if v is None or (isinstance(v, float) and not np.isfinite(v)):
        return '—'
    s = f'{v:+,.0f}' if sign else f'{v:,.0f}'
    return s.replace(',', ' ')


def list_clgroups(db_path=DB_PATH, symbol=None):
    conn = sqlite3.connect(str(db_path))
    try:
        if symbol:
            df = pd.read_sql_query(
                "SELECT DISTINCT clgroup FROM futoi_data WHERE symbol=? ORDER BY clgroup",
                conn, params=[symbol])
        else:
            df = pd.read_sql_query(
                "SELECT DISTINCT clgroup FROM futoi_data ORDER BY clgroup", conn)
        return df['clgroup'].dropna().tolist()
    except Exception:
        return []
    finally:
        conn.close()


def list_symbols(db_path=DB_PATH):
    conn = sqlite3.connect(str(db_path))
    try:
        df = pd.read_sql_query(
            "SELECT DISTINCT symbol FROM futoi_data ORDER BY symbol", conn)
        return df['symbol'].dropna().tolist()
    except Exception:
        return []
    finally:
        conn.close()


def date_bounds(db_path, symbol):
    conn = sqlite3.connect(str(db_path))
    try:
        r = conn.execute(
            "SELECT MIN(tradedate), MAX(tradedate) FROM futoi_data WHERE symbol=?",
            (symbol,)).fetchone()
        if r and r[0] and r[1]:
            return pd.to_datetime(r[0]).date(), pd.to_datetime(r[1]).date()
    except Exception:
        pass
    finally:
        conn.close()
    today = date.today()
    return today, today


def _load_fiz(db_path, symbol, start_date, end_date, clgroup):
    conn = sqlite3.connect(str(db_path))
    try:
        # [NEW 2026-12-07f] sess_id / trade_session_date — только если есть в схеме
        cols = {r[1] for r in conn.execute("PRAGMA table_info(futoi_data)")}
        extra = [c for c in ('sess_id', 'trade_session_date') if c in cols]
        sel = ', '.join(['tradedate', 'tradetime', 'pos_long', 'pos_short',
                         'pos_long_num', 'pos_short_num'] + extra)
        return pd.read_sql_query(
            f"""SELECT {sel}
                 FROM futoi_data
                WHERE symbol=? AND clgroup=? AND tradedate BETWEEN ? AND ?
                ORDER BY tradedate, tradetime""",
            conn, params=[symbol, clgroup, str(start_date), str(end_date)])
    finally:
        conn.close()


_LOAD_CACHED = None


def load_fiz(db_path, symbol, start_date, end_date, clgroup='FIZ'):
    """Чтение с кэшем Streamlit (ttl=60), вне Streamlit — прямой запрос."""
    global _LOAD_CACHED
    if _LOAD_CACHED is None:
        try:
            import streamlit as st
            _LOAD_CACHED = st.cache_data(ttl=60, show_spinner=False)(_load_fiz)
        except Exception:
            _LOAD_CACHED = _load_fiz
    return _LOAD_CACHED(str(db_path), symbol, str(start_date), str(end_date), clgroup)


# ---------------------------------------------------------------- сессии
def assign_sessions(dt, mode='day', session_starts=(7, 10, 19), gap_minutes=45):
    """Ключ группы, внутри которой копится накопление."""
    day = dt.dt.normalize().dt.strftime('%Y-%m-%d')

    if mode == 'day':
        return day.values

    if mode == 'gap':
        gap = dt.diff().dt.total_seconds().div(60).fillna(1e9)
        idx = (gap > float(gap_minutes)).cumsum().astype(int)
        return (day + '#N' + pd.Series(idx.values).astype(str)).values

    starts = sorted({int(h) for h in session_starts})
    hours = (dt.dt.hour + dt.dt.minute / 60.0).values
    seg_h = np.full(len(dt), -1, dtype=int)
    for h in starts:
        seg_h = np.where(hours >= h, h, seg_h)
    return (day + '#H' + pd.Series(seg_h).astype(str)).values


def session_label(sid):
    sid = str(sid)
    # [NEW 2026-12-07f] Ключ реальной сессии MOEX
    if '#M' in sid:
        _d, _s = sid.split('#M')
        return f'{_d[5:]} · сессия {_s}'
    if '#H' in sid:
        d, h = sid.split('#H')
        h = int(h)
        return f"{d[5:]} · {HOUR_NAMES.get(h, f'{h:02d}:00')}"
    if '#N' in sid:
        d, n = sid.split('#N')
        return f'{d[5:]} · с{n}'
    return sid[5:]


def session_span(g):
    a, b = g['dt'].iloc[0], g['dt'].iloc[-1]
    # [FIX 2026-12-07i] Многодневная сессия MOEX: даты обязательны,
    # иначе окно '10:00–19:05' выдаёт трое суток за одни.
    if a.date() != b.date():
        return f"{a:%d.%m %H:%M}→{b:%d.%m %H:%M}"
    return f"{a:%H:%M}–{b:%H:%M}"


# ---------------------------------------------------------------- расчёт
def compute_flows(df, reset_mode='day', session_starts=(7, 10, 19), gap_minutes=45):
    """
    d_long  > 0 -> открытие лонга   | d_long  < 0 -> закрытие лонга
    d_short > 0 -> открытие шорта   | d_short < 0 -> закрытие шорта
    pos_short берётся по модулю: рост модуля = набор шортов (работает при
    любом знаке хранения pos_short в базе).
    """
    if df is None or df.empty:
        return pd.DataFrame()

    d = df.copy()
    d['dt'] = pd.to_datetime(
        d['tradedate'].astype(str) + ' ' + d['tradetime'].astype(str),
        errors='coerce')
    d = d.dropna(subset=['dt']).sort_values('dt')
    d = d.drop_duplicates('dt', keep='last').reset_index(drop=True)

    d['pos_long'] = pd.to_numeric(d['pos_long'], errors='coerce')
    d['pos_short'] = pd.to_numeric(d['pos_short'], errors='coerce')
    d['short_mag'] = d['pos_short'].abs()

    # [NEW 2026-12-07 OI] Счета. pos_short_num в базе положительный (2656),
    # pos_short отрицательный (-187637); abs() корректен для обоих знаков.
    for _c in ('pos_long_num', 'pos_short_num'):
        if _c not in d.columns:
            d[_c] = np.nan
    d['long_acc'] = pd.to_numeric(d['pos_long_num'], errors='coerce')
    d['short_acc'] = pd.to_numeric(d['pos_short_num'], errors='coerce').abs()
    # [NEW 2026-12-07 OI] Суммарный OI группы в контрактах
    d['oi_total'] = d['pos_long'] + d['short_mag']

    # [NEW 2026-12-07f] Режим 'moex': сброс по trade_session_date + sess_id.
    # Проверено: бары 12-05 и 12-06 относятся к сессии 12-07 (sess_id 7706).
    if reset_mode == 'moex' and 'sess_id' in d.columns \
            and 'trade_session_date' in d.columns \
            and d['sess_id'].notna().any() and d['trade_session_date'].notna().any():
        _tsd = d['trade_session_date'].astype(str).str.slice(0, 10)
        d['session_id'] = _tsd + '#M' + d['sess_id'].astype(str)
    else:
        d['session_id'] = assign_sessions(
            d['dt'], 'day' if reset_mode == 'moex' else reset_mode,
            session_starts, gap_minutes)
    g = d.groupby('session_id', sort=False)

    d['d_long'] = g['pos_long'].diff().fillna(0.0)
    d['d_short'] = g['short_mag'].diff().fillna(0.0)
    # [NEW 2026-12-07 OI] Дельты по счетам и по суммарному OI
    d['d_long_acc'] = g['long_acc'].diff().fillna(0.0)
    d['d_short_acc'] = g['short_acc'].diff().fillna(0.0)
    d['d_oi_total'] = g['oi_total'].diff().fillna(0.0)

    for src, kind in (('d_long', 'buy'), ('d_short', 'sell')):
        d[f'{kind}_open'] = d[src].clip(lower=0)
        d[f'{kind}_close'] = d[src].clip(upper=0)
        gg = d.groupby('session_id', sort=False)
        d[f'{kind}_open_cum'] = gg[f'{kind}_open'].cumsum()
        d[f'{kind}_close_cum'] = gg[f'{kind}_close'].cumsum()
        d[f'{kind}_net_cum'] = d[f'{kind}_open_cum'] + d[f'{kind}_close_cum']

    # [NEW 2026-12-07 OI] Тот же расчёт по счетам; контракты выше не изменены
    for src, kind in (('d_long_acc', 'buy'), ('d_short_acc', 'sell')):
        d[f'{kind}_open_acc'] = d[src].clip(lower=0)
        d[f'{kind}_close_acc'] = d[src].clip(upper=0)
        gg = d.groupby('session_id', sort=False)
        d[f'{kind}_open_acc_cum'] = gg[f'{kind}_open_acc'].cumsum()
        d[f'{kind}_close_acc_cum'] = gg[f'{kind}_close_acc'].cumsum()
        d[f'{kind}_net_acc_cum'] = d[f'{kind}_open_acc_cum'] + d[f'{kind}_close_acc_cum']

    d['oi_total_cum'] = d.groupby('session_id', sort=False)['d_oi_total'].cumsum()
    d['session_label'] = d['session_id'].map(session_label)
    return d


def session_summary(d):
    rows = []
    for sid, g in d.groupby('session_id', sort=False):
        rows.append({
            'session': session_label(sid),
            'span': session_span(g),
            'bars': len(g),
            'buy_open': g['buy_open'].sum(),
            'buy_close': g['buy_close'].sum(),
            'buy_net': g['buy_net_cum'].iloc[-1],
            'sell_open': g['sell_open'].sum(),
            'sell_close': g['sell_close'].sum(),
            'sell_net': g['sell_net_cum'].iloc[-1],
        })
    return pd.DataFrame(rows)


def check_invariants(d, tol=1.0):
    """Нетто накопления должно совпадать с изменением позиции внутри сессии."""
    res = []
    # [NEW 2026-12-07 OI] Проверяем и контракты, и счета
    for label, col, netcol in (('buy', 'pos_long', 'buy_net_cum'),
                               ('sell', 'short_mag', 'sell_net_cum'),
                               ('buy_acc', 'long_acc', 'buy_net_acc_cum'),
                               ('sell_acc', 'short_acc', 'sell_net_acc_cum')):
        base = d.groupby('session_id', sort=False)[col].transform('first')
        expect = d[col] - base
        diff = (d[netcol] - expect).abs().max()
        res.append((label, float(diff) if pd.notna(diff) else 0.0,
                    bool(pd.isna(diff) or diff <= tol)))
    return res


# ---------------------------------------------------------------- график
def build_panel(d, kind, show_plus, show_minus, symbol='', height=320,
                hide_gaps=True, show_net=True, cumulative=True, reset_word='сессии',
                unit='acc', daily=False):
    accent = BUY_ACC if kind == 'buy' else SELL_ACC
    name = 'ЛОНГИ · buy' if kind == 'buy' else 'ШОРТЫ · sell'

    # [NEW 2026-12-07 OI] unit='acc' -> счета (pos_*_num), 'ctr' -> контракты (pos_*)
    sfx = '_acc' if unit == 'acc' else ''
    unit_word = 'счетов' if unit == 'acc' else 'контрактов'
    if unit == 'acc':
        dsrc = 'd_long_acc' if kind == 'buy' else 'd_short_acc'
    else:
        dsrc = 'd_long' if kind == 'buy' else 'd_short'

    plus_col = f'{kind}_open{sfx}_cum' if cumulative else f'{kind}_open{sfx}'
    minus_col = f'{kind}_close{sfx}_cum' if cumulative else f'{kind}_close{sfx}'
    net_col = f'{kind}_net{sfx}_cum' if cumulative else dsrc
    bar_plus = f'{kind}_open{sfx}'
    bar_minus = f'{kind}_close{sfx}'

    x = d['dt']
    steps = x.diff().dt.total_seconds().dropna()
    step = float(steps.median()) if len(steps) else 300.0
    # [FIX 2026-12-07c] Дневная агрегация: шаг сутки, кламп часового бара
    # превращал дневные столбцы в линии толщиной 2 px.
    if daily:
        step = min(max(step, 3600.0), 86400.0)
        bw = step * 1000 * 0.62
    else:
        step = min(max(step, 60.0), 3600.0)
        bw = step * 1000 * 0.72

    fig = go.Figure()

    if show_plus:
        y = d[plus_col]
        fig.add_trace(go.Bar(
            x=x, y=y, name='Открыто',
            marker=dict(color=y.abs().values, colorscale=GREEN_SCALE, cmin=0,
                        cmax=max(float(y.abs().max() or 1.0), 1.0),
                        showscale=False, line=dict(width=0)),
            width=bw, customdata=d[bar_plus].values,
            hovertemplate='%{y:,.0f} · бар %{customdata:+,.0f}<extra></extra>'))

    if show_minus:
        y = d[minus_col]
        fig.add_trace(go.Bar(
            x=x, y=y, name='Закрыто',
            marker=dict(color=y.abs().values, colorscale=RED_SCALE, cmin=0,
                        cmax=max(float(y.abs().max() or 1.0), 1.0),
                        showscale=False, line=dict(width=0)),
            width=bw, customdata=d[bar_minus].values,
            hovertemplate='%{y:,.0f} · бар %{customdata:+,.0f}<extra></extra>'))

    if show_net and (show_plus or show_minus):
        yn = d[net_col]
        fig.add_trace(go.Scatter(
            x=x, y=yn, mode='lines', name='Нетто glow', showlegend=False,
            line=dict(color='rgba(255,194,75,0.10)', width=9), hoverinfo='skip'))
        # [FIX 2026-12-07c] Узлы на нетто-линии для дневной агрегации
        fig.add_trace(go.Scatter(
            x=x, y=yn, mode=('lines+markers' if daily else 'lines'), name='Нетто',
            line=dict(color=NET_C, width=2.2),
            marker=dict(size=6, color=NET_C, line=dict(color=PLOT, width=1.5)),
            hovertemplate='%{y:+,.0f}<extra></extra>'))
        last = float(yn.iloc[-1])
        if np.isfinite(last):
            fig.add_annotation(
                x=x.iloc[-1], y=last, text=_num(last, True), showarrow=False,
                xanchor='left', xshift=10, bgcolor=NET_C, borderpad=3,
                font=dict(color=BG, size=10, family='Inter, system-ui, sans-serif'))

    for i, (sid, g) in enumerate(d.groupby('session_id', sort=False)):
        x0, x1 = g['dt'].iloc[0], g['dt'].iloc[-1]
        # [FIX 2026-12-07b] При Σ день разделитель на границе суток, иначе
        # линия рассекала столбец дня пополам.
        xsep = x0.normalize() if daily else x0
        # [FIX 2026-12-07c] Дневная сессия: полоса и метка на границах суток
        if daily:
            x0 = x0.normalize()
            x1 = x0 + pd.Timedelta(days=1)
            xsep = x0
        if i % 2 == 1:
            fig.add_vrect(x0=x0, x1=x1, fillcolor='rgba(57,160,255,0.035)',
                          line_width=0, layer='below')
        if i > 0:
            fig.add_vline(x=xsep, line=dict(color=SESSION_C, width=1, dash='dot'),
                          opacity=0.75)
        fig.add_annotation(x=x0, y=1.025, yref='paper', xanchor='left',
                           text=session_label(sid), showarrow=False,
                           font=dict(size=9, color=MUTED))

    xa = dict(showgrid=True, gridcolor=GRID, showline=True, linecolor=AXIS,
              ticks='outside', tickcolor=AXIS, zeroline=False,
              tickfont=dict(size=10, color=MUTED), tickformat='%d.%m %H:%M')
    if hide_gaps:
        # [FIX 2026-12-07] Ночь скрываем всегда; выходные — только если в выборке
        # нет реальных субботних/воскресных баров (MOEX торгует в выходные).
        # [FIX 2026-12-07b] При Σ день ночной разрыв не нужен: столбец
        # центрирован на полдень и иначе обрезался бы скрытым интервалом.
        _rb = [] if daily else [dict(bounds=[23.9, 7], pattern='hour')]
        if not bool((d['dt'].dt.dayofweek >= 5).any()):
            _rb.append(dict(bounds=['sat', 'mon']))
        if _rb:
            xa['rangebreaks'] = _rb

    mode_word = 'накопительно' if cumulative else 'по барам'
    fig.update_layout(
        height=height, barmode='relative',
        paper_bgcolor=PANEL, plot_bgcolor=PLOT,
        font=dict(family='Inter, Segoe UI, system-ui, sans-serif', color=TEXT, size=11),
        margin=dict(l=66, r=78, t=98, b=40),
        separators=', ',
        hovermode='x unified',
        hoverlabel=dict(bgcolor='#0E1622', bordercolor=AXIS,
                        font=dict(color=TEXT, size=11)),
        title=dict(
            text=(f'<span style="color:{accent}">●</span> <b>Физлица — {name}</b>'),
            x=0.012, y=0.978, xanchor='left', yanchor='top',
            font=dict(size=15, color=TEXT)),
        legend=dict(orientation='h', y=1.13, x=1, xanchor='right',
                    bgcolor='rgba(0,0,0,0)', font=dict(size=10, color=MUTED)),
        xaxis=xa,
        yaxis=dict(showgrid=True, gridcolor=GRID, showline=False,
                   zeroline=True, zerolinecolor=ZERO, zerolinewidth=1.4,
                   tickfont=dict(size=10, color=MUTED), tickformat=',.0f',
                   title=dict(text=unit_word, font=dict(size=10, color=MUTED))),
        dragmode='zoom')

    # [FIX 2026-12-07b] Подзаголовок отдельной аннотацией: <br><sup> в title
    # накладывался на основную строку заголовка.
    fig.add_annotation(xref='paper', yref='paper', x=0, y=1.13, xanchor='left',
                       showarrow=False, align='left',
                       text=(f'{symbol} · {mode_word} с начала {reset_word} · {unit_word}'
                             f' · зелёный = открытие, красный = закрытие'),
                       font=dict(size=10, color=MUTED))
    # [FIX 2026-12-07d] Водяной знак вынесен в нижнее поле: на широких
    # дневных столбцах он терялся поверх яркой заливки.
    fig.add_annotation(xref='paper', yref='paper', x=1, y=-0.13, xanchor='right',
                       text='FIZ FLOW', showarrow=False,
                       font=dict(size=10, color='rgba(126,147,168,0.35)'))
    return fig


PLOTLY_CONFIG = {
    'displaylogo': False, 'scrollZoom': True,
    'modeBarButtonsToRemove': ['lasso2d', 'select2d', 'autoScale2d'],
    'toImageButtonOptions': {'format': 'png', 'scale': 2},
}


# ---------------------------------------------------------------- HTML/CSS
CSS = """
<style>
::-webkit-scrollbar{width:10px;height:10px}
::-webkit-scrollbar-track{background:#0A0E14}
::-webkit-scrollbar-thumb{background:linear-gradient(180deg,#00E58C,#39A0FF);
  border-radius:8px;border:2px solid #0A0E14}
::-webkit-scrollbar-thumb:hover{background:linear-gradient(180deg,#FFC24B,#FF2E63)}
.fiz-card{background:linear-gradient(160deg,#111925 0%,#0C121B 100%);
  border:1px solid #1C2836;border-radius:12px;padding:12px 14px;
  transition:transform .18s ease, box-shadow .18s ease, border-color .18s ease}
.fiz-card:hover{transform:translateY(-2px);box-shadow:0 10px 26px rgba(0,0,0,.5);
  border-color:#2A3A4D}
.fiz-k{font-size:10.5px;letter-spacing:.09em;text-transform:uppercase;color:#7E93A8}
.fiz-v{font-size:23px;font-weight:700;line-height:1.25;margin-top:3px;
  font-variant-numeric:tabular-nums}
.fiz-s{font-size:10.5px;color:#5F7near}
</style>
"""
CSS = CSS.replace('#5F7near', '#5F7387')
# [NEW 2026-12-07e] Карточки панелей в палитре HTML-отчёта. Скоуп по key,
# чужие контейнеры app.py не затрагиваются.
CSS += """
<style>
.st-key-fiz_card_buy, .st-key-fiz_card_sell{
  background:linear-gradient(160deg,#111925 0%,#0C121B 100%);
  border:1px solid #1C2836 !important;border-radius:14px !important;
  padding:4px 6px;transition:border-color .18s ease, box-shadow .18s ease}
.st-key-fiz_card_buy:hover, .st-key-fiz_card_sell:hover{
  border-color:#2A3A4D !important;box-shadow:0 10px 28px rgba(0,0,0,.45)}
</style>
"""


def kpi_html(d, symbol, meta=None):
    last_sid = d['session_id'].iloc[-1]
    g = d[d['session_id'] == last_sid]
    cards = [
        ('Лонги · открыто', g['buy_open'].sum(), OPEN_C, 'buy'),
        ('Лонги · закрыто', g['buy_close'].sum(), CLOSE_C, 'buy'),
        ('Лонги · нетто', g['buy_net_cum'].iloc[-1], NET_C, 'buy'),
        ('Шорты · открыто', g['sell_open'].sum(), OPEN_C, 'sell'),
        ('Шорты · закрыто', g['sell_close'].sum(), CLOSE_C, 'sell'),
        ('Шорты · нетто', g['sell_net_cum'].iloc[-1], NET_C, 'sell'),
    ]
    html = [
        '<div style="margin:0;padding:9px 13px 10px;border-radius:12px 12px 0 0;'
        'background:#111925;border:1px solid #1C2836;border-bottom:none">',
        '<div style="height:3px;border-radius:2px;background:linear-gradient('
        '90deg,#00E58C 0%,#39A0FF 42%,#B06CFF 70%,#FF2E63 100%)"></div>',
        '<div style="display:flex;justify-content:space-between;align-items:baseline;'
        'margin-top:10px;flex-wrap:wrap;gap:8px">',
        '<div style="font-size:16px;font-weight:700;color:#E8F0F7;'
        'letter-spacing:.04em">НАКОПИТЕЛЬНЫЙ ПОТОК ФИЗЛИЦ</div>',
        f'<div style="font-size:11.5px;color:#9FB0C2;text-align:right">{symbol} · '
        f'{session_label(last_sid)} · {session_span(g)} · {len(g)} баров'
        + (f'<br>{meta}' if meta else '') + '</div>',
        '</div></div>',
        '<div style="display:grid;gap:10px;margin-bottom:10px;'
        'padding:0 13px 12px;background:#111925;border:1px solid #1C2836;'
        'border-top:none;border-radius:0 0 12px 12px;'
        'grid-template-columns:repeat(auto-fit,minmax(158px,1fr))">']
    for label, val, color, _k in cards:
        # [NEW 2026-12-07g] Полностью инлайновые стили: не зависим от того,
        # применился ли внедрённый <style>, и читаемы на любой теме app.py.
        html.append(
            '<div style="background:#0C121B;border:1px solid #1C2836;'
            f'border-left:3px solid {color};border-radius:10px;padding:9px 11px">'
            '<div style="font-size:10.5px;letter-spacing:.09em;text-transform:'
            f'uppercase;color:#8FA3B8">{label}</div>'
            f'<div style="font-size:22px;font-weight:700;line-height:1.25;'
            f'margin-top:3px;font-variant-numeric:tabular-nums;color:{color}">'
            f'{_num(val, True)}</div>'
            '<div style="font-size:10.5px;color:#6B7F94">контрактов за сессию</div>'
            '</div>')
    html.append('</div>')
    return ''.join(html)


def build_html_report(d, figs, symbol, start, end, clgroup, reset_word, headers=None):
    parts = [
        '<!doctype html><html lang="ru"><head><meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width,initial-scale=1">',
        f'<title>FIZ FLOW · {symbol}</title>',
        '<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>',
        '<style>body{margin:0;background:#0A0E14;color:#E8F0F7;'
        'font-family:Inter,Segoe UI,system-ui,sans-serif;padding:22px}'
        '.wrap{max-width:1320px;margin:0 auto}'
        'h1{font-size:19px;margin:0 0 4px}p{color:#7E93A8;font-size:12.5px;margin:0 0 18px}'
        '.rule{height:3px;border-radius:2px;margin-bottom:16px;background:linear-gradient('
        '90deg,#00E58C 0%,#39A0FF 42%,#B06CFF 70%,#FF2E63 100%)}'
        '.card{background:#111925;border:1px solid #1C2836;border-radius:14px;'
        'padding:6px;margin-bottom:16px}'
        '::-webkit-scrollbar{width:10px;height:10px}'
        '::-webkit-scrollbar-track{background:#0A0E14}'
        '::-webkit-scrollbar-thumb{background:linear-gradient(180deg,#00E58C,#39A0FF);'
        'border-radius:8px;border:2px solid #0A0E14}'
        '::-webkit-scrollbar-thumb:hover{background:linear-gradient(180deg,#FFC24B,#FF2E63)}'
        '</style></head><body><div class="wrap">',
        '<div class="rule"></div>',
        f'<h1>Физлица · накопительный поток · {symbol}</h1>',
        f'<p>{start} — {end} · clgroup={clgroup} · сброс с начала {reset_word} · '
        f'{len(d)} баров · сформировано {datetime.now():%d.%m.%Y %H:%M}</p>',
        kpi_html(d, symbol)]
    for _i, f in enumerate(figs):
        # [FIX 2026-12-07b] Плашки терминального стиля и в HTML-экспорте
        if headers and _i < len(headers):
            parts.append(headers[_i])
        parts.append('<div class="card">')
        parts.append(f.to_html(full_html=False, include_plotlyjs=False,
                               config=PLOTLY_CONFIG))
        parts.append('</div>')
    parts.append('</div></body></html>')
    return ''.join(parts)


# ------------------------------------------------- вывод ΔOI под панелью
def oi_readout_html(d, kind, symbol):
    """[NEW 2026-12-07 OI] Вывод ПОД гистограммой: ΔOI в КОНТРАКТАХ."""
    g = d[d['session_id'] == d['session_id'].iloc[-1]]
    bar_net = 'd_long' if kind == 'buy' else 'd_short'
    acc_net = f'{kind}_net_acc_cum'
    ctr = float(g[f'{kind}_net_cum'].iloc[-1])
    acc = float(g[acc_net].iloc[-1])
    ratio = (ctr / acc) if acc else float('nan')
    ratio_txt = f'{ratio:.2f}' if np.isfinite(ratio) else '—'
    title = 'ΔOI лонгов' if kind == 'buy' else 'ΔOI шортов'
    acc_c = BUY_ACC if kind == 'buy' else SELL_ACC
    cards = [(f'{title} · накопл.', _num(ctr, True), NET_C),
             ('Открыто', _num(float(g[f'{kind}_open'].sum()), True), OPEN_C),
             ('Закрыто', _num(float(g[f'{kind}_close'].sum()), True), CLOSE_C),
             ('Последний бар', _num(float(g[bar_net].iloc[-1]), True), TEXT),
             ('Контракт./счёт', ratio_txt, acc_c)]
    h = ['<div style="margin:-6px 0 16px 0;padding:10px 12px;border-radius:12px;'
         'background:linear-gradient(160deg,#0E1622 0%,#0A0E14 100%);'
         'border:1px solid #1C2836;border-left:3px solid ' + acc_c + '">',
         '<div style="font-size:10.5px;letter-spacing:.09em;text-transform:uppercase;'
         'color:#7E93A8;margin-bottom:8px">ΔOI · контракты · '
         + session_label(g['session_id'].iloc[-1]) + ' · ' + session_span(g) + '</div>',
         '<div style="display:grid;gap:10px;'
         'grid-template-columns:repeat(auto-fit,minmax(140px,1fr))">']
    for lab, val, col in cards:
        h.append('<div><div style="font-size:10px;color:#7E93A8">' + lab + '</div>'
                 '<div style="font-size:19px;font-weight:700;color:' + col +
                 ';font-variant-numeric:tabular-nums">' + str(val) + '</div>'
                 '<div style="font-size:9.5px;color:#5F7387">контр.</div></div>')
    h.append('</div><div style="margin-top:9px;font-size:11px;color:#7E93A8">'
             'Итого ΔOI группы Ф (лонг + |шорт|): <b style="color:' + NET_C + '">'
             + _num(float(g['oi_total_cum'].iloc[-1]), True) + '</b> контр. · '
             'последний бар <b>' + _num(float(g['d_oi_total'].iloc[-1]), True) + '</b>'
             '</div></div>')
    return ''.join(h)


def oi_session_table(d):
    """[NEW 2026-12-07 OI] Таблица сессий: счета и контракты рядом."""
    rows = []
    for sid, g in d.groupby('session_id', sort=False):
        rows.append({
            'сессия': session_label(sid), 'окно': session_span(g), 'баров': len(g),
            'Л счета Δ': g['buy_net_acc_cum'].iloc[-1],
            'Л контр. Δ': g['buy_net_cum'].iloc[-1],
            'Ш счета Δ': g['sell_net_acc_cum'].iloc[-1],
            'Ш контр. Δ': g['sell_net_cum'].iloc[-1],
            'OI всего Δ': g['oi_total_cum'].iloc[-1],
        })
    t = pd.DataFrame(rows)
    for c in t.columns[3:]:
        t[c] = t[c].round(0).astype('int64')
    return t


# ------------------------------------------------ [NEW 2026-12-07 TERMINAL]
# Стиль «Терминал»: узкие полосы, ось справа, симметричный диапазон,
# ценник последнего значения. Цвета совпадают с Ф-маркерами в app.py.
T_GREEN = '#26A69A'
T_RED   = '#EF5350'
T_BG    = '#0F1420'
T_HDR   = '#161C2C'
T_GRID  = '#161D2C'
T_LINE  = '#1B2233'
T_ZERO  = '#3A4256'
T_TXT   = '#C7D0DE'
T_MUT   = '#6B7688'


def _nice_ceil(x):
    import math
    x = float(abs(x))
    if not np.isfinite(x) or x <= 0:
        return 1.0
    base = 10.0 ** math.floor(math.log10(x))
    for m in (1, 2, 2.5, 5, 10):
        if x <= m * base:
            return m * base
    return 10 * base


def aggregate_daily(d, period_cum=False):
    """Σ день: одна колонка на календарный день (как режим 'Σ день' в терминале)."""
    rows = []
    for day, g in d.groupby(d['dt'].dt.normalize(), sort=False):
        # [FIX 2026-12-07b] Дневной столбец центрируем на полдень суток
        r = {'dt': day + pd.Timedelta(hours=12), 'session_id': str(day.date()),
             'session_label': str(day.date())}
        for kind in ('buy', 'sell'):
            for sfx in ('', '_acc'):
                r[f'{kind}_open{sfx}'] = g[f'{kind}_open{sfx}'].sum()
                r[f'{kind}_close{sfx}'] = g[f'{kind}_close{sfx}'].sum()
        for c in ('d_long', 'd_short', 'd_long_acc', 'd_short_acc', 'd_oi_total'):
            r[c] = g[c].sum()
        rows.append(r)
    t = pd.DataFrame(rows)
    for kind in ('buy', 'sell'):
        for sfx in ('', '_acc'):
            t[f'{kind}_net{sfx}'] = t[f'{kind}_open{sfx}'] + t[f'{kind}_close{sfx}']
            for base in ('open', 'close', 'net'):
                # [FIX 2026-12-07d] Строка агрегата = сумма за сутки, поэтому
                # по умолчанию сброс на каждый день. Сквозное накопление
                # через дни — только по явному флагу period_cum.
                t[f'{kind}_{base}{sfx}_cum'] = (
                    t[f'{kind}_{base}{sfx}'].cumsum() if period_cum
                    else t[f'{kind}_{base}{sfx}'])
    t['oi_total_cum'] = (t['d_oi_total'].cumsum() if period_cum
                         else t['d_oi_total'])
    return t


def terminal_header_html(kind, unit, agg, hide_gaps, period_cum=False):
    col = T_GREEN if kind == 'buy' else T_RED
    side = 'лонг' if kind == 'buy' else 'шорт'
    uw = 'Счета' if unit == 'acc' else 'Контракты'
    aw = 'Σ день' if agg == 'day' else 'бар'
    gw = 'сжато' if hide_gaps else 'пробелы'
    return ('<div style="display:flex;justify-content:space-between;align-items:center;'
            'background:' + T_HDR + ';border:1px solid ' + T_LINE + ';border-bottom:none;'
            'border-radius:6px 6px 0 0;padding:5px 10px;margin:10px 0 0 0">'
            '<div style="display:flex;align-items:center;gap:7px">'
            '<span style="font-size:9px;color:' + T_MUT + '">▼</span>'
            '<span style="width:9px;height:9px;background:' + col + ';'
            'display:inline-block;border-radius:2px"></span>'
            '<span style="font-size:11.5px;color:' + T_TXT + '">'
            + uw + ' · Физики · ' + side + '</span></div>'
            '<div style="font-size:10.5px;color:' + T_MUT + '">'
            + aw + ' · ' + gw + (' · период' if period_cum else '')
            + '</div></div>')


def build_panel_terminal(d, kind, show_plus, show_minus, unit='acc',
                         cumulative=False, height=170, hide_gaps=True, daily=False):
    sfx = '_acc' if unit == 'acc' else ''
    if unit == 'acc':
        dsrc = 'd_long_acc' if kind == 'buy' else 'd_short_acc'
    else:
        dsrc = 'd_long' if kind == 'buy' else 'd_short'
    plus_col = f'{kind}_open{sfx}_cum' if cumulative else f'{kind}_open{sfx}'
    minus_col = f'{kind}_close{sfx}_cum' if cumulative else f'{kind}_close{sfx}'
    net_col = f'{kind}_net{sfx}_cum' if cumulative else dsrc

    x = d['dt']
    yp, ym, yn = d[plus_col], d[minus_col], d[net_col]
    m = max(float(yp.abs().max() or 0), float(ym.abs().max() or 0),
            float(yn.abs().max() or 0))
    lim = _nice_ceil(m * 1.12)

    steps = x.diff().dt.total_seconds().dropna()
    step = float(steps.median()) if len(steps) else 300.0
    bw = min(step * 0.62, 16.9 * 3600) * 1000

    fig = go.Figure()
    if show_plus:
        fig.add_trace(go.Bar(x=x, y=yp, name='открытие', width=bw,
                             marker=dict(color=T_GREEN, line=dict(width=0)),
                             hovertemplate='%{y:+,.0f}<extra></extra>'))
    if show_minus:
        fig.add_trace(go.Bar(x=x, y=ym, name='закрытие', width=bw,
                             marker=dict(color=T_RED, line=dict(width=0)),
                             hovertemplate='%{y:+,.0f}<extra></extra>'))

    for i, (_day, gg) in enumerate(d.groupby(d['dt'].dt.normalize(), sort=False)):
        if i > 0:
            # [FIX 2026-12-07b] Граница суток, а не время первого бара
            xsep = _day if daily else gg['dt'].iloc[0]
            fig.add_vline(x=xsep, line=dict(color=T_LINE, width=1))

    last = float(yn.iloc[-1]) if len(yn) else 0.0
    tag_c = T_RED if last < 0 else T_GREEN
    fig.add_hline(y=last, line=dict(color=tag_c, width=1, dash='dot'), opacity=0.45)
    fig.add_annotation(xref='paper', x=1.0, xanchor='left', xshift=4, y=last,
                       text=_num(last, True), showarrow=False, bgcolor=tag_c,
                       borderpad=2, font=dict(color='#FFFFFF', size=10))

    xa = dict(showgrid=True, gridcolor=T_GRID, showticklabels=False,
              showline=False, zeroline=False, ticks='')
    if hide_gaps:
        rb = [] if daily else [dict(bounds=[23.9, 7], pattern='hour')]
        if not bool((d['dt'].dt.dayofweek >= 5).any()):
            rb.append(dict(bounds=['sat', 'mon']))
        if rb:
            xa['rangebreaks'] = rb

    fig.update_layout(
        height=height, barmode='relative', bargap=0.25,
        paper_bgcolor=T_BG, plot_bgcolor=T_BG,
        font=dict(family='Inter, Segoe UI, system-ui, sans-serif', color=T_TXT, size=10),
        margin=dict(l=8, r=66, t=6, b=6), separators=', ',
        showlegend=False, hovermode='x unified',
        hoverlabel=dict(bgcolor=T_HDR, bordercolor=T_LINE,
                        font=dict(color=T_TXT, size=10)),
        xaxis=xa,
        yaxis=dict(side='right', range=[-lim, lim], tickvals=[-lim, 0, lim],
                   tickformat=',.0f', showgrid=True, gridcolor=T_GRID,
                   zeroline=True, zerolinecolor=T_ZERO, zerolinewidth=1,
                   tickfont=dict(size=10, color=T_MUT), showline=False))
    return fig


# ------------------------------------------------ [NEW 2026-12-07e] дашборд
_SUP_CACHE = {}


def _width_kw(func_name):
    """width='stretch' вместо устаревшего use_container_width; проверка
    сигнатуры один раз, чтобы не ловить исключение после отрисовки."""
    if func_name not in _SUP_CACHE:
        import inspect
        import streamlit as st
        fn = getattr(st, func_name)
        try:
            _SUP_CACHE[func_name] = 'width' in inspect.signature(fn).parameters
        except Exception:
            _SUP_CACHE[func_name] = False
    return ({'width': 'stretch'} if _SUP_CACHE[func_name]
            else {'use_container_width': True})


def _st_chart(fig, key):
    import streamlit as st
    st.plotly_chart(fig, config=PLOTLY_CONFIG, key=key, **_width_kw('plotly_chart'))


def _st_frame(df):
    import streamlit as st
    st.dataframe(df, hide_index=True, **_width_kw('dataframe'))


def _st_card(key):
    import streamlit as st
    try:
        return st.container(border=True, key=key)
    except TypeError:
        try:
            return st.container(border=True)
        except TypeError:
            return st.container()


def page_header_html(symbol, start, end, clgroup, reset_word, bars):
    """Шапка страницы — точно как в fiz_preview.html."""
    return (
        '<div style="margin:0 0 6px;padding:10px 13px;border-radius:12px;'
        'background:linear-gradient(160deg,#111925 0%,#0C121B 100%);'
        'border:1px solid #1C2836">'
        '<div style="height:3px;border-radius:2px;background:linear-gradient('
        '90deg,#00E58C 0%,#39A0FF 42%,#B06CFF 70%,#FF2E63 100%)"></div>'
        '<div style="font-size:17px;font-weight:700;color:#E8F0F7;'
        'letter-spacing:.01em;margin-top:9px">Физлица · накопительный поток · '
        + str(symbol) + '</div>'
        '<div style="font-size:12px;color:#9FB0C2;margin-top:3px">'
        + f'{start} — {end} · clgroup={clgroup} · сброс с начала {reset_word} · '
        + f'{bars} баров · сформировано {datetime.now():%d.%m.%Y %H:%M}'
        + '</div></div>')


# ---------------------------------------------------------------- интеграция
def _scope():
    sc = {}
    f = inspect.currentframe()
    try:
        b = f.f_back.f_back if f and f.f_back else None
        if b is not None:
            sc.update(b.f_globals)
            sc.update(b.f_locals)
    except Exception:
        pass
    return sc


def _pick(explicit, sc, ss, names, cast=None):
    if explicit is not None:
        return cast(explicit) if cast else explicit
    for src in (sc, ss):
        for n in names:
            try:
                v = src.get(n) if hasattr(src, 'get') else None
            except Exception:
                v = None
            if v is not None and v != '':
                try:
                    return cast(v) if cast else v
                except Exception:
                    continue
    return None


def _as_date(v):
    return pd.to_datetime(v).date()


def _reset_cb():
    import streamlit as st
    for k in list(st.session_state.keys()):
        if str(k).startswith('fiz_ctl_'):
            del st.session_state[k]


def render_fiz_cumulative(symbol=None, start_date=None, end_date=None,
                          show_buy_plus=None, show_buy_minus=None,
                          show_sell_plus=None, show_sell_minus=None,
                          db_path=None, clgroup=None):
    """Единая точка входа. Аргументы необязательны: незаданные значения
    берутся из переменных вызывающего app.py, затем из st.session_state,
    затем из элементов управления самого модуля."""
    import streamlit as st

    db_path = Path(db_path) if db_path else DB_PATH
    sc = _scope()
    ss = st.session_state

    if not ss.get('_fiz_css'):
        st.markdown(CSS, unsafe_allow_html=True)
        ss['_fiz_css'] = True

    st.markdown(
        '<div style="height:2px;border-radius:2px;margin:0 0 6px;'
        'background:linear-gradient(90deg,#00E58C,#39A0FF,#B06CFF,#FF2E63)"></div>',
        unsafe_allow_html=True)

    symbols = list_symbols(db_path)
    sym = _pick(symbol, sc, ss,
                ['symbol', 'selected_symbol', 'sym', 'ticker',
                 'selected_ticker', 'instrument', 'secid'], str)
    groups = list_clgroups(db_path, sym) or list_clgroups(db_path)
    grp = _pick(clgroup, sc, ss, ['fiz_clgroup'], str) or ('FIZ' if 'FIZ' in groups else (groups[0] if groups else 'FIZ'))

    if not symbols:
        st.info('В futoi_data пока нет данных — гистограммы FIZ появятся после сбора.')
        return

    # [NEW 2026-12-07g] Настройки убраны в hide-панель (свёрнута по умолчанию)
    box = st.expander('⚙️ Настройки гистограмм физлиц', expanded=False)

    with box:
        r1 = st.columns([1.15, 1.15, 1.0, 1.0, 0.85])
        with r1[0]:
            if sym and sym in symbols:
                st.markdown(
                    f'<div style="padding:6px 0"><span style="color:#7E93A8;'
                    f'font-size:11px">ИНСТРУМЕНТ</span><br><b style="color:#E8F0F7;'
                    f'font-size:15px">{sym}</b></div>', unsafe_allow_html=True)
                sym_val = sym
            else:
                sym_val = st.selectbox('Инструмент', symbols,
                                       index=symbols.index('SiZ6') if 'SiZ6' in symbols else 0,
                                       key='fiz_ctl_symbol')
        with r1[1]:
            reset_label = st.selectbox('Сброс накопления',
                                       ['День', 'Сессия', 'Разрыв', 'Сессия MOEX'],
                                       key='fiz_ctl_reset')
        with r1[2]:
            flow_label = st.selectbox('Режим', ['Накопительно', 'По барам'],
                                      key='fiz_ctl_flow')
        with r1[3]:
            grp_val = st.selectbox('Группа (clgroup)', groups or ['FIZ'],
                                   index=(groups.index(grp) if grp in groups else 0),
                                   key='fiz_ctl_group')
        with r1[4]:
            st.markdown('<div style="height:6px"></div>', unsafe_allow_html=True)
            if st.button('Сброс вида', key='fiz_ctl_reset_btn', on_click=_reset_cb):
                pass

        reset_mode = {'День': 'day', 'Сессия': 'session', 'Разрыв': 'gap',
                      'Сессия MOEX': 'moex'}[reset_label]
        cumulative = flow_label == 'Накопительно'
        reset_word = {'day': 'дня', 'session': 'сессии', 'gap': 'сессии',
                      'moex': 'сессии'}[reset_mode]

        r2 = st.columns([1.5, 1.1, 0.8, 0.8, 0.8, 0.9])
        session_starts, gap_minutes = (7, 10, 19), 45
        with r2[0]:
            if reset_mode == 'session':
                session_starts = tuple(st.multiselect(
                    'Начала сессий (час)', [0, 7, 10, 14, 19],
                    default=[7, 10, 19], key='fiz_ctl_hours')) or (10,)
            elif reset_mode == 'gap':
                gap_minutes = st.slider('Разрыв, мин', 10, 180, 45, 5,
                                        key='fiz_ctl_gap')
            elif reset_mode == 'moex':
                st.markdown(
                    '<div style="font-size:11px;color:#7E93A8;padding-top:18px">'
                    'Границы из MOEX: trade_session_date + sess_id. Выходные '
                    'относятся к ближайшей торговой сессии.</div>',
                    unsafe_allow_html=True)
            else:
                st.markdown(
                    '<div style="font-size:11px;color:#7E93A8;padding-top:18px">'
                    'Накопление обнуляется в 00:00 каждого торгового дня</div>',
                    unsafe_allow_html=True)
        with r2[1]:
            height = st.slider('Высота панели', 240, 460, 320, 10, key='fiz_ctl_h')
        with r2[2]:
            show_net = st.toggle('Нетто', True, key='fiz_ctl_net')
        with r2[3]:
            hide_gaps = st.toggle('Без пауз', True, key='fiz_ctl_gaps')
        with r2[4]:
            show_kpi = st.toggle('Сводка', True, key='fiz_ctl_kpi')
        with r2[5]:
            if st.button('Обновить', key='fiz_ctl_refresh'):
                st.cache_data.clear()

        # [NEW 2026-12-07 OI] Единицы гистограмм + вывод ΔOI снизу
        r3 = st.columns([1.3, 1.0, 1.0, 2.7])
        with r3[0]:
            unit_label = st.selectbox('Единицы гистограмм', ['Счета', 'Контракты'],
                                      key='fiz_ctl_unit')
        with r3[1]:
            show_oi = st.toggle('ΔOI под панелью', True, key='fiz_ctl_oi')
        with r3[2]:
            show_tbl = st.toggle('Таблица сессий', True, key='fiz_ctl_tbl')
        with r3[3]:
            st.markdown('<div style="font-size:11px;color:#7E93A8;padding-top:26px">'
                        'Гистограммы — счета (pos_*_num), как маркеры «Ф buy +». '
                        'Под панелями — ΔOI в контрактах (pos_*).</div>',
                        unsafe_allow_html=True)

        # [NEW 2026-12-07 TERMINAL] Второй стиль панелей + агрегация
        r4 = st.columns([1.25, 1.1, 1.05, 1.15, 1.9])
        with r4[0]:
            style_label = st.selectbox('Стиль панелей', ['Студия', 'Терминал'],
                                       key='fiz_ctl_style')
        with r4[1]:
            agg_label = st.selectbox('Агрегация', ['Бар', 'Σ день'], key='fiz_ctl_agg')
        with r4[2]:
            term_h = st.slider('Высота (терминал)', 120, 260, 170, 10,
                               key='fiz_ctl_th')
        with r4[3]:
            # [FIX 2026-12-07d] Сквозное накопление через дни — отдельный флаг
            period_cum = st.toggle('Через дни', False, key='fiz_ctl_period',
                                   help='Только для Σ день: копить сумму от начала '
                                        'периода, а не сбрасывать каждые сутки')
        with r4[4]:
            st.markdown('<div style="font-size:11px;color:#7E93A8;padding-top:26px">'
                        '«Терминал» + «Σ день» — вид как в торговом приводе. '
                        '«Через дни» меняет сброс с суток на весь период.</div>',
                        unsafe_allow_html=True)
    unit = 'acc' if unit_label == 'Счета' else 'ctr'
    style = 'studio' if style_label == 'Студия' else 'terminal'
    agg = 'bar' if agg_label == 'Бар' else 'day'
    period_cum = bool(period_cum) and agg == 'day'
    reset_word_eff = 'периода' if period_cum else reset_word

    dmin, dmax = date_bounds(db_path, sym_val)
    s = _pick(start_date, sc, ss, ['start_date', 'date_from', 'dfrom', 'start'], _as_date)
    e = _pick(end_date, sc, ss, ['end_date', 'date_to', 'dto', 'end'], _as_date)
    if s is None or e is None:
        default_s = max(dmin, dmax - pd.Timedelta(days=6).to_pytimedelta())
        rng = st.date_input('Период', value=(default_s, dmax),
                            min_value=dmin, max_value=dmax, key='fiz_ctl_dates')
        if isinstance(rng, (list, tuple)) and len(rng) == 2:
            s, e = rng
        else:
            s, e = default_s, dmax
    if s > e:
        s, e = e, s

    flags = {
        'buy_plus': _pick(show_buy_plus, sc, ss, ['show_fiz_buy_plus'], bool),
        'buy_minus': _pick(show_buy_minus, sc, ss, ['show_fiz_buy_minus'], bool),
        'sell_plus': _pick(show_sell_plus, sc, ss, ['show_fiz_sell_plus'], bool),
        'sell_minus': _pick(show_sell_minus, sc, ss, ['show_fiz_sell_minus'], bool),
    }
    if any(v is None for v in flags.values()):
        st.caption('Переключатели show_fiz_* не найдены в контексте app.py — '
                   'используются собственные.')
        t = st.columns(4)
        labels = [('buy_plus', 'buy + (открытие лонгов)'),
                  ('buy_minus', 'buy − (закрытие лонгов)'),
                  ('sell_plus', 'sell + (открытие шортов)'),
                  ('sell_minus', 'sell − (закрытие шортов)')]
        for col, (k, lab) in zip(t, labels):
            with col:
                flags[k] = st.toggle(lab, True if flags[k] is None else flags[k],
                                     key=f'fiz_ctl_{k}')

    raw = load_fiz(db_path, sym_val, s, e, grp_val)
    if raw is None or raw.empty:
        st.info(f'Нет строк futoi_data для {sym_val} · clgroup={grp_val} · {s}—{e}. '
                f'Доступные группы: {", ".join(groups) or "—"}.')
        return

    d = compute_flows(raw, reset_mode, session_starts, gap_minutes)
    if d.empty:
        st.info('Данные не удалось разобрать по времени (tradedate/tradetime).')
        return

    # [NEW 2026-12-07f] Одна шапка вместо двух: период и режим уходят в KPI-строку
    if show_kpi:
        st.markdown(kpi_html(d, sym_val,
                             meta=f'{s} — {e} · clgroup={grp_val} · '
                                  f'сброс с начала {reset_word_eff}'),
                    unsafe_allow_html=True)
    else:
        st.markdown(page_header_html(sym_val, s, e, grp_val, reset_word_eff, len(d)),
                    unsafe_allow_html=True)

    figs = []
    panels = [('buy', flags['buy_plus'], flags['buy_minus'], 'ЛОНГИ'),
              ('sell', flags['sell_plus'], flags['sell_minus'], 'ШОРТЫ')]
    for kind, sp, sm, title in panels:
        if not sp and not sm:
            st.caption(f'Панель «{title}» скрыта: обе серии выключены.')
            continue
        # [NEW 2026-12-07 TERMINAL] Ветвление стилей; студийный вид не изменён
        dd = aggregate_daily(d, period_cum) if agg == 'day' else d
        if style == 'terminal':
            fig = build_panel_terminal(dd, kind, sp, sm, unit=unit,
                                       cumulative=cumulative, height=term_h,
                                       hide_gaps=hide_gaps, daily=(agg == 'day'))
        else:
            fig = build_panel(dd, kind, sp, sm, symbol=sym_val, height=height,
                              hide_gaps=hide_gaps, show_net=show_net,
                              cumulative=cumulative, reset_word=reset_word_eff,
                              unit=unit, daily=(agg == 'day'))
        figs.append(fig)
        # [NEW 2026-12-07e] Терминал — своя плашка-заголовок; студия — карточка
        if style == 'terminal':
            st.markdown(terminal_header_html(kind, unit, agg, hide_gaps, period_cum),
                        unsafe_allow_html=True)
            _st_chart(fig, f'fiz_chart_{kind}')
            if show_oi:
                st.markdown(oi_readout_html(d, kind, sym_val), unsafe_allow_html=True)
        else:
            with _st_card(f'fiz_card_{kind}'):
                _st_chart(fig, f'fiz_chart_{kind}')
                if show_oi:
                    st.markdown(oi_readout_html(d, kind, sym_val),
                                unsafe_allow_html=True)

    if not figs:
        st.caption('Все серии отключены — включите хотя бы одну.')
        return

    # [NEW 2026-12-07 OI] Сводная таблица сессий: счета vs контракты
    if show_tbl:
        _st_frame(oi_session_table(d))

    ex = st.columns([1, 1, 3])
    with ex[0]:
        st.download_button(
            'CSV потоков',
            d[['dt', 'session_id', 'pos_long', 'pos_short', 'd_long', 'd_short',
               'buy_open', 'buy_close', 'buy_open_cum', 'buy_close_cum', 'buy_net_cum',
               'sell_open', 'sell_close', 'sell_open_cum', 'sell_close_cum',
               'sell_net_cum',
               'pos_long_num', 'pos_short_num', 'd_long_acc', 'd_short_acc',
               'buy_net_acc_cum', 'sell_net_acc_cum',
               'oi_total', 'd_oi_total', 'oi_total_cum']].to_csv(index=False).encode('utf-8-sig'),
            file_name=f'fiz_flow_{sym_val}_{s}_{e}.csv', mime='text/csv',
            key='fiz_dl_csv')
    with ex[1]:
        st.download_button(
            'HTML отчёт',
            build_html_report(d, figs, sym_val, s, e, grp_val, reset_word,
                              ([terminal_header_html('buy', unit, agg, hide_gaps),
                                terminal_header_html('sell', unit, agg, hide_gaps)]
                               if style == 'terminal' else None)).encode('utf-8'),
            file_name=f'fiz_flow_{sym_val}.html', mime='text/html',
            key='fiz_dl_html')
    with ex[2]:
        st.caption('Шорты считаются по модулю pos_short: рост модуля = открытие шорта, '
                   'падение = закрытие. Первая свеча сессии — база отсчёта (поток 0).')


# ---------------------------------------------------------------- CLI
def main():
    ap = argparse.ArgumentParser(description='FIZ cumulative flows')
    ap.add_argument('--symbol', default=None)
    ap.add_argument('--start', default=None)
    ap.add_argument('--end', default=None)
    ap.add_argument('--clgroup', default='FIZ')
    ap.add_argument('--mode', default='day',
                    choices=['day', 'session', 'gap', 'moex'])
    ap.add_argument('--html', default='fiz_preview.html')
    ap.add_argument('--style', default='studio', choices=['studio', 'terminal'])
    ap.add_argument('--agg', default='bar', choices=['bar', 'day'])
    ap.add_argument('--period-cum', action='store_true',
                    help='Σ день: копить через дни, а не сбрасывать каждые сутки')
    ap.add_argument('--self-test', action='store_true')
    a = ap.parse_args()

    print('=' * 78)
    print('FIZ CUMULATIVE · диагностика')
    print('=' * 78)
    print('clgroup в базе :', ', '.join(list_clgroups()) or '—')
    syms = list_symbols()
    print('символы        :', ', '.join(syms) or '—')
    if not syms:
        print('Нет данных в futoi_data.')
        return 1

    sym = a.symbol or ('SiZ6' if 'SiZ6' in syms else syms[0])
    dmin, dmax = date_bounds(DB_PATH, sym)
    end = pd.to_datetime(a.end).date() if a.end else dmax
    start = pd.to_datetime(a.start).date() if a.start else max(dmin, end - pd.Timedelta(days=6).to_pytimedelta())
    print(f'символ={sym}  период={start}—{end}  clgroup={a.clgroup}')

    raw = _load_fiz(DB_PATH, sym, start, end, a.clgroup)
    print(f'строк загружено: {len(raw)}')
    if raw.empty:
        print('Пусто. Проверьте clgroup/период.')
        return 1

    ok_all = True
    for mode in (['day', 'session', 'gap', 'moex'] if a.self_test else [a.mode]):
        d = compute_flows(raw, mode)
        s = session_summary(d)
        print('\n' + '-' * 78)
        print(f'РЕЖИМ СБРОСА: {mode}   сессий: {len(s)}   баров: {len(d)}')
        print('-' * 78)
        print(f"{'сессия':<24}{'окно':<24}{'бар':>5}"
              f"{'L+':>10}{'L-':>10}{'L净额':>10}"
              f"{'S+':>10}{'S-':>10}{'S净额':>10}".replace('净额', 'нетто'))
        for _, r in s.iterrows():
            print(f"{r['session']:<24}{r['span']:<24}{int(r['bars']):>5}"
                  f"{_num(r['buy_open'], True):>10}{_num(r['buy_close'], True):>10}"
                  f"{_num(r['buy_net'], True):>10}"
                  f"{_num(r['sell_open'], True):>10}{_num(r['sell_close'], True):>10}"
                  f"{_num(r['sell_net'], True):>10}")
        for kind, diff, ok in check_invariants(d):
            ok_all &= ok
            print(f"  инвариант {kind}: max|net - Δpos| = {diff:.4f} -> "
                  f"{'PASS' if ok else 'FAIL'}")

    d = compute_flows(raw, a.mode)
    # [FIX 2026-12-07b] Русское слово вместо сырого 'day'/'session'/'gap'
    rw = {'day': 'дня', 'session': 'сессии', 'gap': 'сессии', 'moex': 'сессии'}[a.mode]
    headers = None
    pc = bool(a.period_cum) and a.agg == 'day'
    if pc:
        rw = 'периода'
    dd = aggregate_daily(d, pc) if a.agg == 'day' else d
    if a.style == 'terminal':
        figs = [build_panel_terminal(dd, 'buy', True, True, daily=(a.agg == 'day')),
                build_panel_terminal(dd, 'sell', True, True, daily=(a.agg == 'day'))]
        headers = [terminal_header_html('buy', 'acc', a.agg, True, pc),
                   terminal_header_html('sell', 'acc', a.agg, True, pc)]
    else:
        figs = [build_panel(dd, 'buy', True, True, sym, reset_word=rw, unit='acc',
                            daily=(a.agg == 'day')),
                build_panel(dd, 'sell', True, True, sym, reset_word=rw, unit='acc',
                            daily=(a.agg == 'day'))]
    Path(a.html).write_text(
        build_html_report(d, figs, sym, start, end, a.clgroup, rw, headers),
        encoding='utf-8')
    print(f'\nHTML-превью: {Path(a.html).resolve()}')
    print('ИТОГ:', 'PASS' if ok_all else 'FAIL')
    return 0 if ok_all else 2


if __name__ == '__main__':
    raise SystemExit(main())
