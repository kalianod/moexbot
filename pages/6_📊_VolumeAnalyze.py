# pages/6_📊_VolumeAnalyze.py - страница дашборда сигналов VolumeAnalyze.
# Создан: 2026-11-21. Не трогает app.py и существующие страницы.
# Читает ТОЛЬКО volume_analyze_signals (read-only).
# [UPDATE v4] ДОПОЛНЕНИЯ к исходному UI (он сохранён целиком):
#   1) колонка «Динамика цены» + подсветка её ЯЧЕЙКИ по размеру движения
#   2) подсветка СТРОКИ только при высоком объёме 2+ дня подряд
#   3) графики OHLC + оборот за 21 сессию у подсвеченных бумаг
#   4) LEFT JOIN к volume_analyze_futoi_signals — чинит Net YUR % (был всегда «—»)

import sqlite3
import pandas as pd
import streamlit as st
import plotly.graph_objects as go
from plotly.subplots import make_subplots

DB = '/home/kalian/moexbot/futoi.db'

st.set_page_config(page_title='VolumeAnalyze', layout='wide')
st.title('📊 VolumeAnalyze — сигналы объёма (TQBR)')
st.caption('Сигнал = дневной оборот ≥ 1.7 × среднего за 60 сессий (при сумме за 60 сессий > 60 млн ₽)')


@st.cache_data(ttl=60)
def load_signals():
    con = sqlite3.connect(DB)
    df = pd.read_sql_query(
        "SELECT s.secid, COALESCE(n.shortname, s.secid) AS name, "
        "s.tradedate, s.sessions, s.sum_60d_rub, s.avg_60d_rub, "
        "s.last_day_rub, s.ratio, s.is_signal, "
        "s.consecutive_high_volume_days, s.last_day_change_pct, "
        "s.avg_60d_abs_change_pct, fs.net_yur_pct, "
        "otc.otc_bars, otc.otc_strict_bars, otc.otc_volume, otc.otc_delta_oi, "
        "otc.otc_open_bars, otc.otc_close_bars, otc.status AS otc_status "
        "FROM volume_analyze_signals s "
        "LEFT JOIN volume_analyze_names n ON n.secid = s.secid "
        "LEFT JOIN volume_analyze_futoi_signals fs "
        "       ON fs.secid = s.secid AND fs.tradedate = s.tradedate "
        "LEFT JOIN volume_analyze_otc_signals otc "
        "       ON otc.secid = s.secid AND otc.tradedate = s.tradedate "
        "ORDER BY s.is_signal DESC, s.ratio DESC",
        con)
    con.close()
    return df


df = load_signals()
if df.empty:
    st.info('Нет данных. Дождитесь первого прогона volume-analyze.service.')
else:
    last = df['tradedate'].max()
    view_df = df[df['tradedate'] == last].copy()
    sig = view_df[view_df['is_signal'] == 1]
    st.caption(f'Последняя сессия: {last} | бумаг в расчёте: {len(view_df)} | сигналов: {len(sig)}')

    # [UPDATE 2026-11-21] UI переработан: показываем все бумаги, сигнальные подсвечиваем.
    # Убраны столбцы «Сессий» и «Сумма 60д, млн ₽» — служебные, в дашборде не нужны.
    # Столбец «Ratio» переименован в «Рост к среднему» (×N.NN) — понятнее.
    # [UPDATE 2026-11-21-v3] Уточнения:
    #  - чекбокс «Только сигналы» убран — всегда показываем только сигналы (view = sig)
    #  - млн ₽ форматируются явно: f'{x:.1f}' (52.7 вместо 52.700000)
    #  - Net YUR % только для сигнальных строк (left join из SQL load_signals)
    #  - подсветка зелёным ТОЛЬКО для 1.7 <= ratio <= 7
    # [UPDATE v4] к условию подсветки строки добавлено: объём держится 2+ дня подряд
    view = sig

    if view.empty:
        st.info('Сигналов нет на последней сессии.')
    else:
        table = view.copy()
        table['avg_60d_str'] = (table['avg_60d_rub'] / 1e6).apply(lambda x: f'{x:.1f}')
        table['last_day_str'] = (table['last_day_rub'] / 1e6).apply(lambda x: f'{x:.1f}')
        table['ratio_x'] = table['ratio'].apply(lambda x: f'×{x:.2f}')
        table['signal_icon'] = table['is_signal'].apply(lambda x: '🔥' if x == 1 else '—')

        # [UPDATE v4] Движение свечи последней сессии: (close-open)/open*100
        def _fmt_price_change(row):
            if int(row['is_signal']) != 1:
                return '\u2014'
            v = row.get('last_day_change_pct')
            if pd.isna(v):
                return '\u2014'
            if v > 0:
                return f'\U0001F4C8 +{v:.1f}%'
            if v < 0:
                return f'\U0001F4C9 {v:.1f}%'
            return f'\u2796 {v:.1f}%'

        table['price_change_display'] = table.apply(_fmt_price_change, axis=1)

        def _fmt_net_yur(row):
            if int(row['is_signal']) != 1:
                return '—'
            v = row.get('net_yur_pct')
            if pd.isna(v):
                return '—'
            return f'{v:+.1f}%'
        table['net_yur_display'] = table.apply(_fmt_net_yur, axis=1)
        # [UPDATE v5] OTC-подозрение по фьючерсу за 10 сессий
        def _fmt_otc(row):
            st = row.get('otc_status')
            if pd.isna(st) or st == 'no_futures':
                return '\u2014'
            if st == 'no_futoi':
                return 'нет FUTOI'
            b = row.get('otc_bars')
            if pd.isna(b) or int(b) == 0:
                return '0'
            doi = int(row.get('otc_delta_oi') or 0)
            op = int(row.get('otc_open_bars') or 0)
            cl = int(row.get('otc_close_bars') or 0)
            d = 'откр' if op > cl else ('закр' if cl > op else 'смеш')
            return f'{int(b)} / {doi} {d}'
        table['otc_display'] = table.apply(_fmt_otc, axis=1)
        table = table[['secid','name','tradedate','avg_60d_str','last_day_str',
                       'ratio_x','signal_icon','price_change_display','net_yur_display','otc_display']]
        table.columns = ['Тикер','Название','Сессия','Среднее 60д, млн ₽',
                         f'Оборот {last}, млн ₽','Рост к среднему','Сигнал',
                         'Динамика цены','Net YUR % (фьюч.)','OTC 10д']

        # [UPDATE v4] Метрики по тикеру для подсветки (в table остались только строки-надписи)
        metrics = {}
        for _, r in view_df.iterrows():
            metrics[r['secid']] = {
                'streak': r.get('consecutive_high_volume_days'),
                'chg': r.get('last_day_change_pct'),
                'base': r.get('avg_60d_abs_change_pct'),
            }
        PRICE_COL = list(table.columns).index('Динамика цены')

        # Подсветка строки: 1.7 <= ratio <= 7 И объём 2+ дня подряд.
        # [UPDATE v4] Поверх строки — жёлтая подсветка ЯЧЕЙКИ «Динамика цены»,
        # если размер движения дня превышает средний размер движения за 60 сессий.
        def highlight_signal(row):
            styles = [''] * len(row)
            try:
                ratio_val = float(row['Рост к среднему'].replace('×', ''))
            except Exception:
                return styles
            m = metrics.get(row['Тикер'], {})
            streak = m.get('streak')
            if pd.isna(streak) or streak is None:
                streak = 0
            mask = (row['Сигнал'] == '🔥') and (streak >= 2) and (ratio_val <= 7.0)
            if mask:
                styles = ['background-color: #d4edda'] * len(row)
            chg, base = m.get('chg'), m.get('base')
            if chg is not None and base is not None and not pd.isna(chg) and not pd.isna(base):
                if abs(chg) > base:
                    styles[PRICE_COL] = 'background-color: #ffe08a'
            return styles

        styled = table.style.apply(highlight_signal, axis=1)
        st.dataframe(styled, use_container_width=True, hide_index=True)

        st.caption('Сигнал 🔥 = оборот последней сессии ≥ 1.7 × среднего за 60 сессий, '
                   'при среднем обороте за 60 сессий > 60 млн ₽. '
                   'Зелёная строка — высокий объём держится 2+ дня подряд. '
                   'Строки с ростом > ×7 — аномалия низкой базы (не подсвечиваются). '
                   'Жёлтая ячейка «Динамика цены» — движение open→close больше '
                   'среднего размера движения за 60 сессий. '
                   'Net YUR % — перевес юрлиц по фьючерсу на акцию: >0 лонг, <0 шорт.')

        # [UPDATE v4] Графики только у подсвеченных бумаг: 20 сессий до сигнала + день сигнала
        st.subheader('📈 Графики подсвеченных акций — 63 сессия')
        chart_rows = view_df[
            (view_df['is_signal'] == 1)
            & (view_df['consecutive_high_volume_days'] >= 2)
            & (view_df['ratio'] <= 7.0)
        ].copy()

        if chart_rows.empty:
            st.info('Нет бумаг с высоким объёмом 2+ дня подряд.')
        else:
            con = sqlite3.connect(DB)
            for _, r in chart_rows.iterrows():
                sid, nm = r['secid'], r['name']
                stk = int(r['consecutive_high_volume_days'])
                with st.expander(f"📊 {sid} — {nm} · объём {stk} дн. подряд · ×{r['ratio']:.2f}"):
                    cdf = pd.read_sql_query(
                        "SELECT tradedate, open, high, low, close, value_rub "
                        "FROM volume_analyze_daily WHERE secid=? "
                        "ORDER BY tradedate DESC LIMIT 63", con, params=[sid])
                    if cdf.empty:
                        st.warning('Нет данных для графика.')
                        continue
                    cdf = cdf.sort_values('tradedate').reset_index(drop=True)
                    fig = make_subplots(rows=2, cols=1, shared_xaxes=True,
                                        vertical_spacing=0.03, row_heights=[0.75, 0.25])
                    fig.add_trace(go.Candlestick(
                        x=cdf['tradedate'], open=cdf['open'], high=cdf['high'],
                        low=cdf['low'], close=cdf['close'], name='OHLC',
                        increasing_line_color='#26a69a',
                        decreasing_line_color='#ef5350'), row=1, col=1)
                    colors = ['#ef5350' if c < o else '#26a69a'
                              for o, c in zip(cdf['open'], cdf['close'])]
                    fig.add_trace(go.Bar(
                        x=cdf['tradedate'], y=cdf['value_rub'] / 1e6,
                        name='Оборот, млн ₽', marker_color=colors), row=2, col=1)
                    fig.update_layout(height=820, xaxis_rangeslider_visible=False,
                                      showlegend=True,
                                      margin=dict(l=10, r=10, t=30, b=10))
                    fig.update_yaxes(title_text='Цена, ₽', row=1, col=1)
                    fig.update_yaxes(title_text='Оборот, млн ₽', row=2, col=1)
                    fig.update_xaxes(type='category', nticks=12)
                    st.plotly_chart(fig, width='stretch')
            con.close()
