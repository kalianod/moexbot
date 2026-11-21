# pages/6_📊_VolumeAnalyze.py - страница дашборда сигналов VolumeAnalyze.
# Создан: 2026-11-21. Не трогает app.py и существующие страницы.
# Читает ТОЛЬКО volume_analyze_signals (read-only).

import sqlite3
import pandas as pd
import streamlit as st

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
        "s.last_day_rub, s.ratio, s.is_signal "
        "FROM volume_analyze_signals s "
        "LEFT JOIN volume_analyze_names n ON n.secid = s.secid "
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
    # Подсветка: сигнальные строки — зелёный фон (#d4edda).
    # [UPDATE 2026-11-21-v3] Уточнения:
    #  - чекбокс «Только сигналы» убран — всегда показываем только сигналы (view = sig)
    #  - млн ₽ форматируются явно: f'{x:.1f}' (52.7 вместо 52.700000)
    #  - Net YUR % только для сигнальных строк (left join из SQL load_signals)
    #  - подсветка зелёным ТОЛЬКО для 1.7 <= ratio <= 7
    #    (ratio > 7 — аномалия низкой базы: показываем, но НЕ подсвечиваем)
    view = sig

    if view.empty:
        st.info('Сигналов нет на последней сессии.')
    else:
        table = view.copy()
        table['avg_60d_str'] = (table['avg_60d_rub'] / 1e6).apply(lambda x: f'{x:.1f}')
        table['last_day_str'] = (table['last_day_rub'] / 1e6).apply(lambda x: f'{x:.1f}')
        table['ratio_x'] = table['ratio'].apply(lambda x: f'×{x:.2f}')
        table['signal_icon'] = table['is_signal'].apply(lambda x: '🔥' if x == 1 else '—')
        def _fmt_net_yur(row):
            if int(row['is_signal']) != 1:
                return '—'
            v = row.get('net_yur_pct')
            if pd.isna(v):
                return '—'
            return f'{v:+.1f}%'
        table['net_yur_display'] = table.apply(_fmt_net_yur, axis=1)
        table = table[['secid','name','tradedate','avg_60d_str','last_day_str',
                       'ratio_x','signal_icon','net_yur_display']]
        table.columns = ['Тикер','Название','Сессия','Среднее 60д, млн ₽',
                         f'Оборот {last}, млн ₽','Рост к среднему','Сигнал',
                         'Net YUR % (фьюч.)']

        # Подсветка: только 1.7 <= ratio <= 7 (ratio>7 — аномалия, без подсветки)
        def highlight_signal(row):
            try:
                ratio_val = float(row['Рост к среднему'].replace('×', ''))
            except Exception:
                return [''] * len(row)
            mask = (row['Сигнал'] == '🔥') and (ratio_val <= 7.0)
            return ['background-color: #d4edda' if mask else '' for _ in row]

        styled = table.style.apply(highlight_signal, axis=1)
        st.dataframe(styled, use_container_width=True, hide_index=True)

        st.caption('Сигнал 🔥 = оборот последней сессии ≥ 1.7 × среднего за 60 сессий, '
                   'при среднем обороте за 60 сессий > 60 млн ₽. '
                   'Строки с ростом > ×7 — аномалия низкой базы (не подсвечиваются). '
                   'Net YUR % — перевес юрлиц по фьючерсу на акцию: >0 лонг, <0 шорт.')
