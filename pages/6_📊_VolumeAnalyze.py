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
st.title('📊 VolumeAnalyze — маркеры аномалии объёма (TQBR)')
st.caption('МАРКЕР аномалии объёма: оборот 3.6–6.5 × от среднего за 60 сессий (средний > 100 млн ₽) И |движение цены| ≥ 1.0% (оба направления). Это НЕ сигнал на покупку: положительного преимущества для входа в бэктестах не найдено.')


@st.cache_data(ttl=60)
def load_signals():
    con = sqlite3.connect(DB)
    df = pd.read_sql_query(
        "SELECT s.secid, COALESCE(n.shortname, s.secid) AS name, "
        "s.tradedate, s.sessions, s.sum_60d_rub, s.avg_60d_rub, "
        "s.last_day_rub, s.ratio, s.is_signal, "
        "s.consecutive_high_volume_days, s.last_day_change_pct, "
        "s.avg_60d_abs_change_pct, s.signal_type, fs.net_yur_pct, "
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
    st.caption(f'Последняя сессия: {last} | бумаг в расчёте: {len(view_df)} | маркеров: {len(sig)}')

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
        table['signal_type_icon'] = table.apply(lambda r: '🟢 Рост' if r.get('signal_type') == 'Рост' else ('🔴 Падение' if r.get('signal_type') == 'Падение' else '—'), axis=1)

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
                       'ratio_x','signal_icon','signal_type_icon','price_change_display','net_yur_display','otc_display']]
        table.columns = ['Тикер','Название','Сессия','Среднее 60д, млн ₽',
                         f'Оборот {last}, млн ₽','Рост к среднему','Сигнал','Тип',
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

        # [UPDATE v8] Движения в сигналах: новые / ушли / переходы подсветки
        # Чистое чтение, сравнение последней даты с предпоследней в volume_analyze_signals.
        with st.container():
            con2 = sqlite3.connect(DB)
            _dates = pd.read_sql_query(
                "SELECT DISTINCT tradedate FROM volume_analyze_signals "
                "ORDER BY tradedate DESC LIMIT 2", con2)
            if len(_dates) >= 2:
                last_d, prev_d = _dates.iloc[0]['tradedate'], _dates.iloc[1]['tradedate']
                last_sig = set(pd.read_sql_query(
                    f"SELECT secid, ratio, COALESCE(consecutive_high_volume_days, 0) AS streak "
                    f"FROM volume_analyze_signals WHERE tradedate=? AND is_signal=1",
                    con2, params=(last_d,)).itertuples(index=False))
                prev_sig = set(pd.read_sql_query(
                    f"SELECT secid, ratio, COALESCE(consecutive_high_volume_days, 0) AS streak "
                    f"FROM volume_analyze_signals WHERE tradedate=? AND is_signal=1",
                    con2, params=(prev_d,)).itertuples(index=False))
                new = last_sig - {(r[0], r[1], r[2]) for r in prev_sig}
                new_secids = {r[0] for r in new}
                gone_secids = {r[0] for r in prev_sig} - {r[0] for r in last_sig}
                new_hl = {r[0] for r in last_sig if r[2] >= 2} - {r[0] for r in prev_sig if r[2] >= 2}
                gone_hl = {r[0] for r in prev_sig if r[2] >= 2} - {r[0] for r in last_sig if r[2] >= 2}
                parts = []
                if new_secids:
                    parts.append(f"🆕 Новые сигналы ({len(new_secids)}): "
                                 + ", ".join(sorted(new_secids)))
                if gone_secids:
                    parts.append(f"🔻 Ушли ({len(gone_secids)}): "
                                 + ", ".join(sorted(gone_secids)))
                if new_hl:
                    parts.append(f"🟢 В подсветку ({len(new_hl)}): "
                                 + ", ".join(sorted(new_hl)))
                if gone_hl:
                    parts.append(f"🔴 Из подсветки ({len(gone_hl)}): "
                                 + ", ".join(sorted(gone_hl)))
                if parts:
                    st.markdown("#### 📡 Движения в сигналах")
                    st.caption(f"{prev_d} → {last_d}")
                    for p_ in parts:
                        st.write(p_)
                else:
                    st.caption(f"📡 Сигналы без изменений ({prev_d} → {last_d})")
            else:
                st.caption("📡 Недостаточно дат для сравнения")
            con2.close()


        st.caption('⚠️ ЧТО ПОКАЗАЛИ БЭКТЕСТЫ 2022–2026 (матчед-бенчмарк, кластеризация по дням): ')
        st.caption('• Преимущества для ВХОДА не найдено ни в одной из ~10 проверенных конфигураций. ')
        st.caption('• Ниже SMA50 аномалия статистически предвещает слабость: −2.1% за 10 баров, t=−4.6, n=443. ')
        st.caption('• Одиночный всплеск хуже серии; зона VR 2.0–3.5 значимо хуже зоны 3.6–6.5. ')
        st.caption('• Правила «стоп −17% / тейк +15% / трейлинг 5% / тайм-стоп 10 дней» НЕ валидированы и сняты. ')
        st.caption('• Инструмент — сканер аномалий для ручного разбора, не торговая система. Авто-вход не включать.')

        # [UPDATE v4] Графики только у подсвеченных бумаг: 20 сессий до сигнала + день сигнала
        st.subheader('📈 Графики подсвеченных акций — 63 сессия')
        chart_rows = view_df[
            (view_df['is_signal'] == 1)
            & ((view_df['consecutive_high_volume_days'] >= 2) | (view_df['otc_bars'] > 0))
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
                    fig = make_subplots(rows=3, cols=1, shared_xaxes=True,
                                        vertical_spacing=0.03, row_heights=[0.55, 0.20, 0.25])
                    # === OTC АНОМАЛИИ (третий ряд) ===
                    # Найти фьючерс для этой акции
                    fut_df = pd.read_sql_query(
                        "SELECT futures_ticker FROM volume_analyze_futures_map "
                        "WHERE secid=? AND expiration_date >= date('now') "
                        "ORDER BY expiration_date LIMIT 1",
                        con, params=[sid])
                    
                    otc_daily = pd.DataFrame({'tradedate': [], 'delta_oi_sum': [], 'bar_count': []})
                    if not fut_df.empty:
                        fut_ticker = fut_df.iloc[0]['futures_ticker']
                        # Загрузить 5-мин данные и рассчитать OTC-аномалии
                        otc_q = """
                            WITH futoi_agg AS (
                                SELECT tradedate, tradetime,
                                       SUM(CASE WHEN clgroup='YUR' THEN pos_long ELSE 0 END) as yur_long,
                                       SUM(CASE WHEN clgroup='FIZ' THEN pos_long ELSE 0 END) as fiz_long
                                FROM futoi_data
                                WHERE symbol=? AND tradedate >= date('now', '-63 days')
                                GROUP BY tradedate, tradetime
                            ),
                            otc_calc AS (
                                SELECT f.tradedate, f.tradetime,
                                       (f.yur_long + f.fiz_long) as oi,
                                       (f.yur_long + f.fiz_long) - LAG(f.yur_long + f.fiz_long) 
                                           OVER (PARTITION BY f.tradedate ORDER BY f.tradetime) as delta_oi,
                                       b.vol
                                FROM futoi_agg f
                                JOIN bar_stats b ON f.tradedate=b.tradedate 
                                    AND f.tradetime=b.tradetime AND b.symbol=?
                                WHERE f.tradetime > (SELECT MIN(tradetime) FROM futoi_agg 
                                                     WHERE tradedate=f.tradedate)
                            )
                            SELECT tradedate, tradetime, delta_oi, vol,
                                   ABS(delta_oi) * 1.0 / NULLIF(vol, 0) as ratio
                            FROM otc_calc
                            WHERE ABS(delta_oi) >= 50 AND vol >= 1
                              AND ABS(delta_oi) * 1.0 / NULLIF(vol, 0) > 2
                        """
                        otc_bars = pd.read_sql_query(otc_q, con, params=[fut_ticker, fut_ticker])
                        
                        if not otc_bars.empty:
                            # Агрегировать по дням
                            otc_daily = otc_bars.groupby('tradedate').agg(
                                delta_oi_sum=('delta_oi', lambda x: sum(abs(v) for v in x)),
                                bar_count=('delta_oi', 'count'),
                                dir_sum=('delta_oi', 'sum')
                            ).reset_index()
                    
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
                    # Добавить третий ряд с OTC
                    if not otc_daily.empty:
                        # Создать полный ряд дат для выравнивания
                        all_dates = pd.DataFrame({'tradedate': cdf['tradedate']})
                        otc_merged = all_dates.merge(otc_daily, on='tradedate', how='left').fillna(0)
                        
                        hover_otc = []
                        for _, row in otc_merged.iterrows():
                            if row['bar_count'] > 0:
                                hover_otc.append(
                                    f"<b>OTC события {row['tradedate']}</b><br>"
                                    f"Сумма |ΔOI|: {int(row['delta_oi_sum']):,}<br>"
                                    f"Количество баров: {int(row['bar_count'])}<br>"
                                    f"Направление: {'открытие' if row['dir_sum'] > 0 else 'закрытие'}"
                                )
                            else:
                                hover_otc.append("")
                        
                        fig.add_trace(go.Bar(
                            x=otc_merged['tradedate'],
                            y=otc_merged['delta_oi_sum'],
                            name='OTC Аномалии',
                            marker_color=['#26a69a' if (row.get('dir_sum') or 0) > 0 else '#ef5350' for _, row in otc_merged.iterrows()],
                            opacity=0.8,
                            text=hover_otc,
                            hoverinfo='text'
                        ), row=3, col=1)
                    
                    fig.update_yaxes(title_text='Оборот, млн ₽', row=2, col=1)
                    fig.update_yaxes(title_text='OTC |ΔOI|', row=3, col=1)
                    fig.update_xaxes(type='category', nticks=12)
                    st.plotly_chart(fig, width='stretch')
            con.close()
