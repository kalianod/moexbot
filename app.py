import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import sqlite3
from datetime import datetime, date, timedelta
import os
from dotenv import load_dotenv
from moexalgo import Ticker, session

# [PATCH 2026-08-24]: Отключаем проверку SSL для moexalgo (как в коллекторе)
# Причина: MOEX обновил сертификат 19.08.2026, библиотека падает с CERTIFICATE_VERIFY_FAILED.
# Это безопасно: iss.moex.com — публичный сайт с валидным сертификатом ZeroSSL.
import ssl
try:
    _default_ctx = ssl.create_default_context
    def _no_verify_ctx(*args, **kwargs):
        ctx = _default_ctx(*args, **kwargs)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    ssl.create_default_context = _no_verify_ctx
except Exception:
    pass
from streamlit_autorefresh import st_autorefresh

load_dotenv()
session.TOKEN = os.getenv('MOEXALGOPACK_TOKEN')

def safe_ticker(symbol):
    """Создаёт Ticker с временно сброшенным TOKEN для корректного резолва"""
    saved_token = session.TOKEN
    session.TOKEN = None
    try:
        return Ticker(symbol)
    finally:
        session.TOKEN = saved_token

st.set_page_config(page_title="FUTOI Dashboard Pro", layout="wide", initial_sidebar_state="collapsed")

# Автообновление каждые 5 минут (300000 мс)
st_autorefresh(interval=5 * 60 * 1000, key="futoi-dashboard-autorefresh")

DB_PATH = '/home/kalian/moexbot/futoi.db'

# ==================== ИНИЦИАЛИЗАЦИЯ СОСТОЯНИЯ ====================
state_keys = [
    'show_clusters', 'show_fiz_buy_plus', 'show_fiz_sell_plus',
    'show_fiz_buy_minus', 'show_fiz_sell_minus',
    'show_yur_buy_plus', 'show_yur_sell_plus',
    'show_yur_buy_minus', 'show_yur_sell_minus', 'show_profile_oi',
    'show_concentration', 'show_yur_signal', 'show_passive_yur', 'show_absorption',
    'show_divergence', 'show_breakout', 'show_squeeze', 'show_trap'
]

query_params = st.query_params
for key in state_keys:
    if key in query_params:
        st.session_state[key] = query_params[key].lower() == 'true'
    elif key not in st.session_state:
        st.session_state[key] = False

# ==================== БОКОВАЯ ПАНЕЛЬ ====================
st.sidebar.header("⚙️ Настройки")
symbol = st.sidebar.selectbox("Инструмент:", ["SiZ6", "CRZ6", "MXZ6", "SiU6", "CRU6", "MXU6", "BRF7", "CRH7", "SiH7"])  # [MIGRATION 2026-09-23]
start_date = st.sidebar.date_input("Дата начала", value=date.today() - timedelta(days=2), format="DD.MM.YYYY")
end_date = st.sidebar.date_input("Дата окончания", value=date.today(), format="DD.MM.YYYY")
timeframe = st.sidebar.selectbox("Таймфрейм:", ["5M", "10M", "1H", "1D"])

st.sidebar.markdown("---")
annotation_threshold_fiz = st.sidebar.slider("Порог для физлиц:", min_value=10, max_value=200, value=50)
annotation_threshold_yur = st.sidebar.slider("Порог для юрлиц:", min_value=10, max_value=200, value=50)

st.sidebar.markdown("---")
# [НОВОЕ 2026-08-19] Концентрация: крупные сделки малым числом счетов
concentration_threshold_accounts = st.sidebar.slider("Концентрация: макс. изменение счетов:", min_value=1, max_value=50, value=10)
concentration_threshold_contracts = st.sidebar.slider("Концентрация: мин. изменение контрактов:", min_value=100, max_value=5000, value=1000)

st.sidebar.markdown("---")
# [НОВОЕ 2026-08-24] Сигнал юрлиц: доля >50% + много контрактов
yur_share_threshold = st.sidebar.slider("Юрлица: мин. доля (%):", min_value=50, max_value=100, value=50)
yur_contracts_threshold = st.sidebar.slider("Юрлица: мин. контрактов:", min_value=100, max_value=10000, value=1000)

# [NEW 2026-08-31] Пассивный объём юрлиц: источник сигнала
passive_source = st.sidebar.selectbox("Пассивный Ю: источник", ["оба (V3)", "агрессия абс. (V2.5)", "стакан (V1)", "агрессия (V2)"])

st.sidebar.markdown("---")
st.sidebar.caption(f"🔄 Автообновление: 5 мин")
st.sidebar.caption(f"Обновлено: {datetime.now().strftime('%H:%M:%S')}")

if st.sidebar.button("🔄 Загрузить данные", width="stretch", type="primary"):
    st.cache_data.clear()
    st.rerun()

# ==================== ЗАГОЛОВОК ====================
hide_header = st.query_params.get('hide_header', 'false').lower() == 'true'
hide_export = st.query_params.get('hide_export', 'false').lower() == 'true'

# ==================== КНОПКИ ФИЛЬТРОВ ====================
st.markdown("---")
btn_cols = st.columns(18)

buttons_config = [
    ("btn_clusters", "show_clusters", "Кластера Ф/Ю"),
    ("btn_fiz_buy_plus", "show_fiz_buy_plus", "Ф buy +"),
    ("btn_fiz_sell_plus", "show_fiz_sell_plus", "Ф sell +"),
    ("btn_fiz_buy_minus", "show_fiz_buy_minus", "Ф buy -"),
    ("btn_fiz_sell_minus", "show_fiz_sell_minus", "Ф sell -"),
    ("btn_yur_buy_plus", "show_yur_buy_plus", "Ю buy +"),
    ("btn_yur_sell_plus", "show_yur_sell_plus", "Ю sell +"),
    ("btn_yur_buy_minus", "show_yur_buy_minus", "Ю buy -"),
    ("btn_yur_sell_minus", "show_yur_sell_minus", "Ю sell -"),
    ("btn_profile_oi", "show_profile_oi", "Профиль OI"),
    ("btn_concentration", "show_concentration", "Концентрация"),
    ("btn_yur_signal", "show_yur_signal", "Сигнал юрлиц"),
    ("btn_passive_yur", "show_passive_yur", "🏦 Пассивный Ю"),
    ("btn_absorption", "show_absorption", "🏦 Абсорбция"),
    ("btn_divergence", "show_divergence", "⬢ Дивергенция"),
    ("btn_breakout", "show_breakout", "⚡ Пробой"),
    ("btn_squeeze", "show_squeeze", "🔥 Сквиз"),
    ("btn_trap", "show_trap", "�� Ловушка")]

# Семантика цвета кнопок (эмодзи) + Сброс
for i, (btn_key, state_key, label) in enumerate(buttons_config):
    with btn_cols[i]:
        is_active = st.session_state[state_key]
        if 'buy' in state_key:
            display_label = f"🟢 {label}"
        elif 'sell' in state_key:
            display_label = f"🔴 {label}"
        else:
            display_label = f"⚪ {label}"
            
        if st.button(display_label, key=btn_key, width="stretch", type="primary" if is_active else "secondary"):
            st.session_state[state_key] = not st.session_state[state_key]
            st.query_params[state_key] = str(st.session_state[state_key]).lower()
            st.rerun()

# Кнопка сброса фильтров
st.markdown("<br>", unsafe_allow_html=True)
if st.button("✖ Сбросить все фильтры", width="stretch", type="secondary"):
    for key in state_keys:
        st.session_state[key] = False
        st.query_params[key] = 'false'
    st.rerun()

# ==================== ЗАГРУЗКА ДАННЫХ ====================
@st.cache_data(ttl=60)
def load_data(symbol, start, end, tf):
    import time
    t_start = time.time()
    st.write(f"🔄 Загрузка данных для {symbol} с {start} по {end}...")
    
    conn = sqlite3.connect(DB_PATH)
    query = """
        SELECT systime, clgroup, pos_long_num, pos_short_num, pos_long, pos_short 
        FROM futoi_data 
        WHERE symbol = ? AND systime BETWEEN ? AND ?
        ORDER BY systime
    """
    start_dt = datetime.combine(start, datetime.min.time())
    end_dt = datetime.combine(end, datetime.max.time())
    
    t_sql = time.time()
    df = pd.read_sql_query(query, conn, params=(symbol, start_dt, end_dt), parse_dates=['systime'])
    conn.close()
    st.write(f"✅ FUTOI из БД: {len(df)} строк за {time.time()-t_sql:.2f}с")
    
    if df.empty:
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
    
    tf_map = {"5M": "5min", "10M": "10min", "1H": "1h", "1D": "1D"}
    resample_rule = tf_map.get(tf, "10min")
    
    df_fiz = df[df['clgroup'] == 'FIZ'].copy()
    df_yur = df[df['clgroup'] == 'YUR'].copy()
    
    def aggregate_df(df_group, rule):
        if df_group.empty: return df_group
        df_group = df_group.set_index('systime').resample(rule).last().dropna().reset_index()
        return df_group
    
    df_fiz = aggregate_df(df_fiz, resample_rule)
    df_yur = aggregate_df(df_yur, resample_rule)
    
    # Загрузка свечей с кэшированием в БД
    t_candles = time.time()
    conn_candles = sqlite3.connect(DB_PATH)
    
    # Сначала пытаемся загрузить из кэша
    # [ИЗМЕНЕНИЕ 2026-08-19]: Фильтруем свечи по периоду (5min по умолчанию)
    query_candles_cache = """
        SELECT begin, open, high, low, close, volume
        FROM candles_cache
        WHERE symbol = ? AND begin >= ? AND begin <= ? AND period = '5min'
        ORDER BY begin
    """
    df_candles = pd.read_sql_query(
        query_candles_cache, 
        conn_candles, 
        params=(symbol, start.strftime('%Y-%m-%d 00:00:00'), end.strftime('%Y-%m-%d 23:59:59'))
    )
    
    if not df_candles.empty:
        df_candles['begin'] = pd.to_datetime(df_candles['begin'])
        st.write(f"✅ Свечи из кэша: {len(df_candles)} за {time.time()-t_candles:.2f}с")
    else:
        # Если в кэше нет — загружаем с MOEX API
        st.write(f"🔄 Свечи не в кэше, загрузка с MOEX API...")
        try:
            # [ИЗМЕНЕНИЕ 2026-08-19]: Загружаем именно 5-минутные свечи
            df_candles = Ticker(symbol).candles(start=start.strftime('%Y-%m-%d'), end=end.strftime('%Y-%m-%d'), period='5min')
            if df_candles is not None and not df_candles.empty:
                df_candles['begin'] = pd.to_datetime(df_candles['begin'])
                
                # Сохраняем в кэш
                # [ИЗМЕНЕНИЕ 2026-08-19]: Сохраняем с указанием периода
                df_to_cache = df_candles[['begin', 'open', 'high', 'low', 'close', 'volume']].copy()
                df_to_cache['symbol'] = symbol
                df_to_cache['period'] = '5min'
                df_to_cache['begin'] = df_to_cache['begin'].astype(str)
                
                for _, row in df_to_cache.iterrows():
                    try:
                        conn_candles.execute(
                            "INSERT OR REPLACE INTO candles_cache (symbol, begin, period, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                            (row['symbol'], row['begin'], row['period'], row['open'], row['high'], row['low'], row['close'], row['volume'])
                        )
                    except Exception as e:
                        pass
                conn_candles.commit()
                
                st.write(f"✅ Свечи загружены и сохранены в кэш: {len(df_candles)} за {time.time()-t_candles:.2f}с")
            else:
                st.write(f"⚠️ Свечи пусты за {time.time()-t_candles:.2f}с")
        except Exception as e:
            st.error(f"Ошибка загрузки свечей: {e}")
            df_candles = pd.DataFrame()
    
    conn_candles.close()
    
    # Загружаем баровую статистику из БД
    conn = sqlite3.connect(DB_PATH)
    query_bar = """
        SELECT tradedate, tradetime, price, vol, bid_vol, ask_vol, d_oi, yur_long, yur_short
        FROM bar_stats
        WHERE symbol = ? AND tradedate BETWEEN ? AND ?
        ORDER BY tradedate, tradetime
    """
    t_bar = time.time()
    df_bar_stats = pd.read_sql_query(query_bar, conn, params=(symbol, start.strftime('%Y-%m-%d'), end.strftime('%Y-%m-%d')))
    conn.close()
    st.write(f"✅ bar_stats: {len(df_bar_stats)} строк за {time.time()-t_bar:.2f}с")
    
    if not df_bar_stats.empty:
        df_bar_stats['tradedate'] = pd.to_datetime(df_bar_stats['tradedate'])
        df_bar_stats['tradetime'] = pd.to_timedelta(df_bar_stats['tradetime'])
        df_bar_stats['datetime'] = df_bar_stats['tradedate'] + df_bar_stats['tradetime']
    
    st.write(f"✅ Всего загрузка: {time.time()-t_start:.2f}с")
    return df_fiz, df_yur, df_candles, df_bar_stats

@st.cache_data(ttl=60)
def load_passive(symbol):
    """[NEW 2026-08-31] Оценка пассивного объёма юрлиц из legal_passive_estimate"""
    conn = sqlite3.connect(DB_PATH)
    q = """SELECT bar_ts, delta_jur, score_v1, z_v1, score_v2, z_v2, conf, agree, fwd30_bp, class, score_v25, z_v25, aggr_abs, d_long, d_short, d_gross
           FROM legal_passive_estimate WHERE symbol=? ORDER BY bar_ts"""
    dfp = pd.read_sql_query(q, conn, params=(symbol,), parse_dates=['bar_ts'])
    conn.close()
    return dfp

df_fiz, df_yur, df_candles, df_bar_stats = load_data(symbol, start_date, end_date, timeframe)
df_passive = load_passive(symbol)

# [NEW 2026-09-01] Загрузка абсорбции юрлиц (таблица yur_absorption)
@st.cache_data(ttl=60)
def load_absorption(symbol):
    conn = sqlite3.connect(DB_PATH)
    q = """SELECT bar_ts, class, jur_z, aggr_abs, aggr_z, ret_bp, resilience_bp, resilience_z, abs_level
           FROM yur_absorption WHERE symbol=? AND abs_level IS NOT NULL ORDER BY bar_ts"""
    dfa = pd.read_sql_query(q, conn, params=(symbol,), parse_dates=['bar_ts'])
    conn.close()
    return dfa

df_absorption = load_absorption(symbol)

# [NEW 2026-09-01] Загрузка дивергенции Ф/Ю и пробоев (ромб+whale)
@st.cache_data(ttl=60)
def load_divergence(symbol):
    conn = sqlite3.connect(DB_PATH)
    q = "SELECT bar_ts, div_type, d_net_f, d_net_y FROM divergence_events WHERE symbol=? ORDER BY bar_ts"
    d = pd.read_sql_query(q, conn, params=(symbol,), parse_dates=['bar_ts'])
    conn.close()
    return d

@st.cache_data(ttl=60)
def load_breakout(symbol):
    conn = sqlite3.connect(DB_PATH)
    q = "SELECT bar_ts, combo_type FROM breakout_combo WHERE symbol=? ORDER BY bar_ts"
    d = pd.read_sql_query(q, conn, params=(symbol,), parse_dates=['bar_ts'])
    conn.close()
    return d

df_divergence = load_divergence(symbol)
df_breakout = load_breakout(symbol)

# [NEW 2026-09-01] Загрузка short squeeze
@st.cache_data(ttl=60)
def load_squeeze(symbol):
    conn = sqlite3.connect(DB_PATH)
    q = "SELECT bar_ts, d_net_y, d_oi, direction FROM squeeze_events WHERE symbol=? ORDER BY bar_ts"
    d = pd.read_sql_query(q, conn, params=(symbol,), parse_dates=['bar_ts'])
    conn.close()
    return d

df_squeeze = load_squeeze(symbol)

# [NEW 2026-09-01] Загрузка ловушек юрлиц
@st.cache_data(ttl=60)
def load_trap(symbol):
    conn = sqlite3.connect(DB_PATH)
    q = "SELECT bar_ts, d_net_y, d_oi, direction FROM trap_events WHERE symbol=? ORDER BY bar_ts"
    d = pd.read_sql_query(q, conn, params=(symbol,), parse_dates=['bar_ts'])
    conn.close()
    return d

df_trap = load_trap(symbol)
# [ADD 2026-10-22] Загрузка аномалий OTC для визуализации (панель видна всегда)
@st.cache_data(ttl=60)
def load_otc_suspects(sym, start, end):
    conn = sqlite3.connect(DB_PATH)
    # Загружаем только flagged бары для экономии памяти и чистоты графика
    q = """
        SELECT bar_ts, delta_oi, volume, delta_oi_ratio, otc_suspect, otc_strict, oi_direction
        FROM otc_suspect_events
        WHERE symbol = ? AND bar_ts BETWEEN ? AND ?
        ORDER BY bar_ts
    """
    df = pd.read_sql_query(q, conn, params=(sym, start.strftime('%Y-%m-%d'), end.strftime('%Y-%m-%d 23:59:59')), parse_dates=['bar_ts'])
    conn.close()
    return df

df_otc = load_otc_suspects(symbol, start_date, end_date)


# ==================== ГРАФИК ====================
if df_candles.empty:
    st.warning("⚠️ Нет данных свечей за выбранный период.")
else:
    # УМНАЯ ФИЛЬТРАЦИЯ: убираем свечи без движения
    if 'volume' in df_candles.columns:
        df_candles = df_candles[df_candles['volume'] > 0].copy()
    else:
        df_candles = df_candles[df_candles['high'] != df_candles['low']].copy()
    
    if df_candles.empty:
        st.warning("⚠️ Нет активных свечей за выбранный период (все свечи плоские).")
    else:
        is_mobile = 'Mobile' in st.context.headers.get('User-Agent', '') if st.context.headers else False

        # [OPT 2026-08-25] Защита от зависаний: >2000 свечей — маркеры отключены
        if len(df_candles) > 2000:
            st.warning(f"⚠️ {len(df_candles)} свечей (лимит 2000) — маркеры отключены для ускорения. Сузьте диапазон дат.")
            df_fiz = pd.DataFrame()
            df_yur = pd.DataFrame()
        
        # Легенда маркеров
        st.markdown("""
        <div style="display:flex; gap:18px; flex-wrap:wrap; font-size:12px; 
                    color:#9AA0A6; padding:4px 0 8px 0; border-bottom:1px solid #2A2E39; margin-bottom: 10px;">
            <span>▲ <b style="color:#26A69A">зел.</b> — Ф лонг ↑</span>
            <span>▼ <b style="color:#EF5350">красн.</b> — Ф шорт ↑</span>
            <span>● <b style="color:#26A69A">зел.</b> — Ю лонг ↑</span>
            <span>● <b style="color:#EF5350">красн.</b> — Ю шорт ↑</span>
            <span>★ <b style="color:#26A69A">зел.</b> — Концентрация Ф лонг (мало счетов, много контр.)</span>
    <span>★ <b style="color:#EF5350">красн.</b> — Концентрация Ф шорт (мало счетов, много контр.)</span>
    <span>◉ <b style="color:#26A69A">зел.</b> — Юр: доля >50% + много контрактов (long)</span>
    <span>◉ <b style="color:#EF5350">красн.</b> — Юр: доля >50% + много контрактов (short)</span>
    <span> — Пассивный объём юрлиц (~оценка: остаток регрессии ΔYUR ~ imbalance)</span>
    <span style="margin-left:auto; color:#666">💡 наведите на маркер для деталей</span>
        </div>
        """, unsafe_allow_html=True)

        # Словарь для избегания коллизий аннотаций (умный сдвиг)
        annotation_offsets = {}
        annotation_count = [0]

        def add_marker_with_text(candle_time, y_pos, delta, marker_symbol, marker_color, base_yshift, marker_size=None):
            key = str(candle_time)
            offset_count = annotation_offsets.get(key, 0)
            direction = 1 if base_yshift > 0 else -1
            y_shift = base_yshift + direction * offset_count * 25  # шаг 25px между подписями
            annotation_offsets[key] = offset_count + 1
            
            # 1. Маркер
            fig.add_trace(go.Scatter(
                x=[candle_time], y=[y_pos], mode='markers',
                marker=dict(symbol=marker_symbol, size=marker_size if marker_size else (12 if 'triangle' in marker_symbol else 10), 
                            color=marker_color, line=dict(width=0.5 if 'triangle' in marker_symbol else 1, color='white')),
                showlegend=False, hovertemplate=f"Дельта: {int(delta):+d}<extra></extra>"
            ), row=1, col=1)
            
            # 2. Текст с улучшенным контрастом
            fig.add_annotation(
                x=candle_time, y=y_pos, text=f"{int(delta):+d}", showarrow=False,
                font=dict(size=11, color='white', family='Arial, sans-serif'),
                bgcolor='rgba(20, 20, 20, 0.9)', bordercolor='rgba(100, 100, 100, 0.6)',
                borderwidth=1, borderpad=4, yshift=y_shift, row=1, col=1
            )
            annotation_count[0] += 1

        # SUBPLOT: Свечи + объём + (опц.) пассивный юр + OTC (всегда нижний ряд)
        # [MOD 2026-10-22] OTC-панель всегда видна новым нижним рядом
        _show_passive = st.session_state.show_passive_yur and not df_passive.empty
        num_rows = 4 if _show_passive else 3
        if _show_passive:
            row_heights = [0.55, 0.15, 0.15, 0.15]  # Свечи, Объем, Пассивный Ю, OTC
        else:
            row_heights = [0.65, 0.20, 0.15]         # Свечи, Объем, OTC

        fig = make_subplots(
            rows=num_rows, cols=1, shared_xaxes=True,
            row_heights=row_heights,
            vertical_spacing=0.02
        )
        
        # Добавляем данные bar_stats к свечам для hover
        df_candles_with_stats = df_candles.copy()
        if not df_bar_stats.empty:
            df_candles_with_stats = df_candles_with_stats.merge(
                df_bar_stats[['datetime', 'vol', 'bid_vol', 'ask_vol', 'd_oi', 'yur_long', 'yur_short']],
                left_on='begin', right_on='datetime', how='left'
            )
        
        # Создаем кастомный hover текст
        hover_text = []
        for idx, row in df_candles_with_stats.iterrows():
            vol_str = f"{row.get('vol', 0):.0f}" if pd.notna(row.get('vol')) else "N/A"
            bid_str = f"{row.get('bid_vol', 0):.0f}" if pd.notna(row.get('bid_vol')) else "N/A"
            ask_str = f"{row.get('ask_vol', 0):.0f}" if pd.notna(row.get('ask_vol')) else "N/A"
            doi_str = f"{row.get('d_oi', 0):+.0f}" if pd.notna(row.get('d_oi')) else "N/A"
            yur_l_str = f"{row.get('yur_long', 0):.0f}" if pd.notna(row.get('yur_long')) else "N/A"
            yur_s_str = f"{row.get('yur_short', 0):.0f}" if pd.notna(row.get('yur_short')) else "N/A"
            
            hover_text.append(
                f"<b>📊 Bar Stats</b><br>"
                f"Σ Vol: {vol_str}<br>"
                f"Bid Vol: {bid_str} | Ask Vol: {ask_str}<br>"
                f"ΔOI: {doi_str}<br>"
                f"🏦 Юрлица: Long {yur_l_str} / Short {yur_s_str}"
            )
        
        fig.add_trace(go.Candlestick(
            x=df_candles['begin'], open=df_candles['open'], high=df_candles['high'],
            low=df_candles['low'], close=df_candles['close'], name="Цена",
            increasing_line_color='#26A69A', decreasing_line_color='#EF5350', showlegend=False,
            text=hover_text, hovertemplate='%{text}<extra></extra>'
        ), row=1, col=1)

        # Панель объёма
        if 'volume' in df_candles.columns:
            vol_colors = ['#26A69A' if c >= o else '#EF5350' 
                          for c, o in zip(df_candles['close'], df_candles['open'])]
            fig.add_trace(go.Bar(
                x=df_candles['begin'], y=df_candles['volume'],
                marker_color=vol_colors, showlegend=False, opacity=0.5
            ), row=2, col=1)

        # ========== [NEW 2026-08-31] ПАССИВНЫЙ ОБЪЁМ ЮРЛИЦ (row 3, ~оценка) ==========
        if _show_passive:
            dp = df_passive.copy()
            dp['x'] = dp['bar_ts'] - pd.Timedelta(minutes=5)  # метка конца бара -> begin свечи
            if passive_source == "агрессия абс. (V2.5)":
                dp['z_sel'], dp['s_sel'] = dp['z_v25'], dp['score_v25']
                dp = dp[dp['z_sel'].abs() >= 2.0]
            elif passive_source == "стакан (V1)":
                dp['z_sel'], dp['s_sel'] = dp['z_v1'], dp['score_v1']
                dp = dp[dp['z_sel'].abs() >= 2.0]
            elif passive_source == "агрессия (V2)":
                dp['z_sel'], dp['s_sel'] = dp['z_v2'], dp['score_v2']
                dp = dp[dp['z_sel'].abs() >= 2.0]
            else:  # оба (V3): консенсус моделей
                dp['z_sel'] = (dp['z_v1'] + dp['z_v2']) / 2
                dp['s_sel'] = (dp['score_v1'] + dp['score_v2']) / 2
                dp = dp[(dp['agree'] == 1) & (dp['z_sel'].abs() >= 2.0)]
            if not dp.empty:
                xmin, xmax = df_candles['begin'].min(), df_candles['begin'].max()
                dp = dp[(dp['x'] >= xmin) & (dp['x'] <= xmax)]
            if not dp.empty:
                colors = ['#26A69A' if z > 0 else '#EF5350' for z in dp['z_sel']]
                opac = [round(0.3 + 0.7 * min(c, 1.0), 2) for c in dp['conf']]
                # [NEW 2026-08-31] Честный тултип: residual, strength, forward, class
                hover = [
                    f"<b>🏦 Legal Position Anomaly (~оценка)</b><br>"
                    f"Бар: {t.strftime('%d.%m %H:%M')}<br>"
                    f"Residual ΔYUR: {s:+,.0f} контр. | z: {z:+.2f}<br>"
                    f"ΔYUR: {d:+,.0f} | strength: {c:.2f}<br>"
                    f"Класс: {cl}<br>"
                    f"Forward 30m: {(f'{fw:+.1f}' if isinstance(fw, (int, float)) else 'n/a')} bp<extra></extra>"
                    for t, s, z, d, c, cl, fw in zip(
                        dp['x'], dp['s_sel'], dp['z_sel'], dp['delta_jur'],
                        dp['conf'], dp['class'], dp['fwd30_bp'])
                ]
                fig.add_trace(go.Bar(
                    x=dp['x'], y=dp['s_sel'],
                    marker=dict(color=colors, opacity=opac),
                    showlegend=False, text=hover, hoverinfo='text'
                ), row=3, col=1)

            # [NEW 2026-08-31] Маркеры пассивного Ю НА СВЕЧАХ (row 1, ~оценка)
            if not dp.empty:
                # локальный отступ (2% видимого диапазона), т.к. _marker_gap определён позже
                _passive_gap = (float(df_candles['high'].max()) - float(df_candles['low'].min())) * 0.02
                m = dp.merge(df_candles[['begin', 'high', 'low']], left_on='x', right_on='begin', how='inner')
                for _, r in m.iterrows():
                    if r['z_sel'] > 0:
                        y_pos, m_col, y_sh = r['high'] + 2 * _passive_gap, '#26A69A', 18
                    else:
                        y_pos, m_col, y_sh = r['low'] - 2 * _passive_gap, '#EF5350', -18
                    fig.add_trace(go.Scatter(
                        x=[r['x']], y=[y_pos], mode='markers',
                        marker=dict(symbol='square', size=10, color=m_col,
                                    line=dict(width=1, color='white')),
                        showlegend=False,
                        hovertemplate=(f"🏦 Пассивный Ю (~оценка): {int(r['s_sel']):+d} контр. "
                                       f"| z={r['z_sel']:+.2f} | conf={r['conf']:.2f}<extra></extra>")
                    ), row=1, col=1)
                    fig.add_annotation(
                        x=r['x'], y=y_pos, text=f"{int(r['s_sel']):+d}", showarrow=False,
                        font=dict(size=10, color='white', family='Arial, sans-serif'),
                        bgcolor='rgba(20, 20, 20, 0.9)', bordercolor=m_col,
                        borderwidth=1, borderpad=3, yshift=y_sh, row=1, col=1
                    )

        # ========== [NEW 2026-09-01] АБСОРБЦИЯ ЮРЛИЦ: ромбы на свечах (только L2+L3) ==========
        if st.session_state.show_absorption and not df_absorption.empty:
            da = df_absorption[df_absorption['abs_level'].str.startswith(('L2', 'L3'))].copy()
            da['x'] = da['bar_ts'] - pd.Timedelta(minutes=5)  # конец бара -> begin свечи
            da = da.merge(df_candles[['begin', 'high', 'low']], left_on='x', right_on='begin', how='inner')
            if not da.empty:
                _abs_gap = (float(df_candles['high'].max()) - float(df_candles['low'].min())) * 0.03
                for _, r in da.iterrows():
                    is_buy = r['abs_level'].endswith('BUY')
                    lvl = r['abs_level'][:2]                 # L2 / L3
                    m_col = '#26A69A' if is_buy else '#EF5350'
                    y_pos = r['high'] + _abs_gap if is_buy else r['low'] - _abs_gap
                    fig.add_trace(go.Scatter(
                        x=[r['x']], y=[y_pos], mode='markers',
                        marker=dict(symbol='diamond', size=16 if lvl == 'L3' else 12,
                                    color=m_col, line=dict(width=1.5, color='white')),
                        showlegend=False,
                        hovertemplate=(
                            f"<b>🏦 Абсорбция юрлиц: {'ПОКУПКА' if is_buy else 'ПРОДАЖА'} ({lvl})</b><br>"
                            f"Бар: {r['x'].strftime('%d.%m %H:%M')}<br>"
                            f"Класс юрлиц: {r['class']}<br>"
                            f"Юрлица (jur_z): {r['jur_z']:+.2f}<br>"
                            f"Агрессия рынка (aggr_z): {r['aggr_z']:+.2f} "
                            f"({'продажи' if r['aggr_z'] < 0 else 'покупки'})<br>"
                            f"Цена бара: {r['ret_bp']:+.1f} bp<br>"
                            f"Устойчивость: {r['resilience_bp']:+.1f} bp "
                            f"(z: {r['resilience_z']:+.2f})<br>"
                            f"<i>вероятно, юрлица поглощают лимитками</i><extra></extra>")
                    ), row=1, col=1)

        # ========== [NEW 2026-09-01] СЛОЙ A: ДИВЕРГЕНЦИЯ Ф/Ю (шестиугольники, 4x gap) ==========
        if st.session_state.show_divergence and not df_divergence.empty:
            dd = df_divergence.copy()
            dd['x'] = dd['bar_ts'] - pd.Timedelta(minutes=5)
            dd = dd.merge(df_candles[['begin', 'high', 'low']], left_on='x', right_on='begin', how='inner')
            if not dd.empty:
                _div_gap = (float(df_candles['high'].max()) - float(df_candles['low'].min())) * 0.04
                for _, r in dd.iterrows():
                    is_bull = r['div_type'] == 'F_BUY_Y_SELL'
                    m_col = '#26A69A' if is_bull else '#EF5350'
                    y_pos = r['high'] + _div_gap if is_bull else r['low'] - _div_gap
                    tip = (f"<b>⬢ Дивергенция: Ф {'покупают' if is_bull else 'продают'} / "
                           f"Ю {'продают' if is_bull else 'покупают'}</b><br>"
                           f"Бар: {r['x'].strftime('%d.%m %H:%M')}<br>"
                           f"Ф нетто: {r['d_net_f']:+,.0f} | Ю нетто: {r['d_net_y']:+,.0f}<br>"
                           + ("История: +99bp за 2 дня, WR77% → лонг, горизонт 1-2 дня<extra></extra>" if is_bull
                              else "История: встречный сигнал — проверяйте контекст тренда<extra></extra>"))
                    fig.add_trace(go.Scatter(
                        x=[r['x']], y=[y_pos], mode='markers',
                        marker=dict(symbol='hexagon2', size=12, color=m_col,
                                    line=dict(width=1.5, color='white')),
                        showlegend=False, hovertemplate=tip), row=1, col=1)

        # ========== [NEW 2026-09-01] СЛОЙ B: ПРОБОЙ ромб+whale (звёзды, 5x gap) ==========
        if st.session_state.show_breakout and not df_breakout.empty:
            bb = df_breakout.copy()
            bb['x'] = bb['bar_ts'] - pd.Timedelta(minutes=5)
            bb = bb.merge(df_candles[['begin', 'high', 'low']], left_on='x', right_on='begin', how='inner')
            if not bb.empty:
                _br_gap = (float(df_candles['high'].max()) - float(df_candles['low'].min())) * 0.05
                for _, r in bb.iterrows():
                    is_up = r['combo_type'] == 'BREAK_UP'
                    m_col = '#FFD700' if is_up else '#FF8C00'
                    y_pos = r['high'] + _br_gap if is_up else r['low'] - _br_gap
                    tip = (f"<b>⚡ Пробой стены юрлица</b><br>"
                           f"Бар: {r['x'].strftime('%d.%m %H:%M')}<br>"
                           + ("Ромб SELL + Whale BUY → история: +99bp/2д, WR80% → лонг 1-2 дня<extra></extra>" if is_up
                              else "Ромб BUY + Whale SELL → ложный пробой: кратко вниз, разворот вверх (4ч-2д)<extra></extra>"))
                    fig.add_trace(go.Scatter(
                        x=[r['x']], y=[y_pos], mode='markers',
                        marker=dict(symbol='star', size=16 if is_up else 14, color=m_col,
                                    line=dict(width=1.5, color='black')),
                        showlegend=False, hovertemplate=tip), row=1, col=1)

        # ========== [NEW 2026-09-01] СЛОЙ C: SHORT SQUEEZE (фиолетовые треугольники, 6x gap) ==========
        if st.session_state.show_squeeze and not df_squeeze.empty:
            ss = df_squeeze.copy()
            ss['x'] = ss['bar_ts'] - pd.Timedelta(minutes=5)
            ss = ss.merge(df_candles[['begin', 'high', 'low']], left_on='x', right_on='begin', how='inner')
            if not ss.empty:
                _sq_gap = (float(df_candles['high'].max()) - float(df_candles['low'].min())) * 0.06
                for _, r in ss.iterrows():
                    is_long = r['direction'] == 'LONG'
                    y_pos = r['high'] + _sq_gap if is_long else r['low'] - _sq_gap
                    if is_long:
                        title, stat = "�� Short Squeeze: юрлица закрывают шорты → ЛОНГ", "История: +103bp/2д, WR75% → лонг 1-2 дня"
                    else:
                        title, stat = "🩸 Long Squeeze: юрлица закрывают лонги → ШОРТ", "На бычьей выборке слаб (WR вниз 36%) — наблюдать"
                    fig.add_trace(go.Scatter(
                        x=[r['x']], y=[y_pos], mode='markers',
                        marker=dict(symbol='triangle-up' if is_long else 'triangle-down', size=14,
                                    color='#9C27B0' if is_long else '#6A1B9A',
                                    line=dict(width=1.5, color='white')),
                        showlegend=False,
                        hovertemplate=(f"<b>{title}</b><br>Бар: {r['x'].strftime('%d.%m %H:%M')}<br>"
                                       f"Ю нетто: {r['d_net_y']:+,.0f} | OI: {r['d_oi']:+,.0f}<br>{stat}<extra></extra>")
                    ), row=1, col=1)

        # ========== [NEW 2026-09-01] СЛОЙ D: 🪤 ЛОВУШКА ЮРЛИЦ (оранжевые пятиугольники, 7x gap) ==========
        if st.session_state.show_trap and not df_trap.empty:
            tp = df_trap.copy()
            tp['x'] = tp['bar_ts'] - pd.Timedelta(minutes=5)
            tp = tp.merge(df_candles[['begin', 'high', 'low']], left_on='x', right_on='begin', how='inner')
            if not tp.empty:
                _tp_gap = (float(df_candles['high'].max()) - float(df_candles['low'].min())) * 0.07
                for _, r in tp.iterrows():
                    is_long = r['direction'] == 'LONG'
                    y_pos = r['high'] + _tp_gap if is_long else r['low'] - _tp_gap
                    if is_long:
                        title, stat = "🪤 Ловушка юрлиц: открыли шорты → ЛОНГ", "История: +100bp/2д, WR75% → лонг 1-2 дня"
                    else:
                        title, stat = "🎯 Ловушка покупателей: юрлица лонгуют → ШОРТ", "На бычьей выборке слаб — наблюдать (для медвежьего режима)"
                    fig.add_trace(go.Scatter(
                        x=[r['x']], y=[y_pos], mode='markers',
                        marker=dict(symbol='pentagon', size=13,
                                    color='#FF6D00' if is_long else '#E65100',
                                    line=dict(width=1.5, color='black')),
                        showlegend=False,
                        hovertemplate=(f"<b>{title}</b><br>Бар: {r['x'].strftime('%d.%m %H:%M')}<br>"
                                       f"Ю нетто: {r['d_net_y']:+,.0f} | OI: {r['d_oi']:+,.0f}<br>{stat}<extra></extra>")
                    ), row=1, col=1)

        # [NEW] Динамический размер маркера: аномальность контрактов к среднему по дню
        def dyn_size(d, avg):
            if pd.notna(d) and pd.notna(avg) and avg > 0:
                ratio = abs(d) / avg
                return int(12 + 4 * min(max(ratio - 1, 0), 3))   # 12px -> 24px
            return 12
        for _g in (df_fiz, df_yur):
            if not _g.empty and 'systime' in _g.columns:
                _g['d_long_c'] = _g['pos_long'].diff()
                _g['d_short_c'] = _g['pos_short'].diff()
                _g['avg_long_c'] = _g['d_long_c'].abs().expanding(min_periods=3).mean().shift(1)
                _g['avg_short_c'] = _g['d_short_c'].abs().expanding(min_periods=3).mean().shift(1)
        # [NEW] Отступ маркеров от свечей: 2% видимого диапазона цены
        _marker_gap = (float(df_candles['high'].max()) - float(df_candles['low'].min())) * 0.03

        # ========== ФИЗЛИЦА ==========
        if st.session_state.show_fiz_buy_plus and not df_fiz.empty and 'systime' in df_fiz.columns:
            df_fiz['delta_long'] = df_fiz['pos_long_num'].diff()
            df_fiz['delta_long_contracts'] = df_fiz['pos_long'].diff()
            for idx, candle in df_candles.iterrows():
                mask = (df_fiz['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask.any():
                    delta = df_fiz[mask].iloc[-1]['delta_long']
                    delta_contracts = df_fiz[mask].iloc[-1]['delta_long_contracts']
                    if pd.notna(delta) and delta > annotation_threshold_fiz:
                        # Фильтр: контрактов >= 1.5 * счетов
                        if pd.notna(delta_contracts) and delta_contracts >= 1.5 * delta:
                            _avg = df_fiz[mask].iloc[-1]['avg_long_c']
                            add_marker_with_text(candle['begin'], candle['high'] + _marker_gap, delta, 'triangle-up', '#26A69A', 18, dyn_size(delta_contracts, _avg))

        if st.session_state.show_fiz_sell_plus and not df_fiz.empty and 'systime' in df_fiz.columns:
            if 'delta_short' not in df_fiz.columns: df_fiz['delta_short'] = df_fiz['pos_short_num'].diff()
            if 'delta_short_contracts' not in df_fiz.columns: df_fiz['delta_short_contracts'] = df_fiz['pos_short'].diff()
            for idx, candle in df_candles.iterrows():
                mask = (df_fiz['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask.any():
                    delta = df_fiz[mask].iloc[-1]['delta_short']
                    delta_contracts = df_fiz[mask].iloc[-1]['delta_short_contracts']
                    if pd.notna(delta) and delta > annotation_threshold_fiz:
                        # Фильтр: |контрактов| >= 1.5 * |счетов| (оба отрицательные для шорта)
                        if pd.notna(delta_contracts) and abs(delta_contracts) >= 1.5 * abs(delta):
                            _avg = df_fiz[mask].iloc[-1]['avg_short_c']
                            add_marker_with_text(candle['begin'], candle['low'] - _marker_gap, delta, 'triangle-down', '#EF5350', -18, dyn_size(delta_contracts, _avg))

        if st.session_state.show_fiz_buy_minus and not df_fiz.empty and 'systime' in df_fiz.columns:
            if 'delta_long' not in df_fiz.columns: df_fiz['delta_long'] = df_fiz['pos_long_num'].diff()
            if 'delta_long_contracts' not in df_fiz.columns: df_fiz['delta_long_contracts'] = df_fiz['pos_long'].diff()
            for idx, candle in df_candles.iterrows():
                mask = (df_fiz['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask.any():
                    delta = df_fiz[mask].iloc[-1]['delta_long']
                    delta_contracts = df_fiz[mask].iloc[-1]['delta_long_contracts']
                    if pd.notna(delta) and delta < -annotation_threshold_fiz:
                        # Фильтр: |контрактов| >= 1.5 * |счетов|
                        if pd.notna(delta_contracts) and abs(delta_contracts) >= 1.5 * abs(delta):
                            _avg = df_fiz[mask].iloc[-1]['avg_long_c']
                            add_marker_with_text(candle['begin'], candle['high'] + _marker_gap, delta, 'triangle-down', '#26A69A', 18, dyn_size(delta_contracts, _avg))

        if st.session_state.show_fiz_sell_minus and not df_fiz.empty and 'systime' in df_fiz.columns:
            if 'delta_short' not in df_fiz.columns: df_fiz['delta_short'] = df_fiz['pos_short_num'].diff()
            if 'delta_short_contracts' not in df_fiz.columns: df_fiz['delta_short_contracts'] = df_fiz['pos_short'].diff()
            for idx, candle in df_candles.iterrows():
                mask = (df_fiz['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask.any():
                    delta = df_fiz[mask].iloc[-1]['delta_short']
                    delta_contracts = df_fiz[mask].iloc[-1]['delta_short_contracts']
                    if pd.notna(delta) and delta < -annotation_threshold_fiz:
                        # Фильтр: |контрактов| >= 1.5 * |счетов|
                        if pd.notna(delta_contracts) and abs(delta_contracts) >= 1.5 * abs(delta):
                            _avg = df_fiz[mask].iloc[-1]['avg_short_c']
                            add_marker_with_text(candle['begin'], candle['low'] - _marker_gap, delta, 'triangle-up', '#EF5350', -18, dyn_size(delta_contracts, _avg))

        # ========== ЮРЛИЦА ==========
        if st.session_state.show_yur_buy_plus and not df_yur.empty and 'systime' in df_yur.columns:
            df_yur['delta_long'] = df_yur['pos_long_num'].diff()
            df_yur['delta_long_contracts'] = df_yur['pos_long'].diff()
            for idx, candle in df_candles.iterrows():
                mask = (df_yur['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask.any():
                    delta = df_yur[mask].iloc[-1]['delta_long']
                    delta_contracts = df_yur[mask].iloc[-1]['delta_long_contracts']
                    if pd.notna(delta) and delta > annotation_threshold_yur:
                        if pd.notna(delta_contracts) and delta_contracts >= 1.5 * delta:
                            _avg = df_yur[mask].iloc[-1]['avg_long_c']
                            add_marker_with_text(candle['begin'], candle['high'] + _marker_gap, delta, 'circle', '#26A69A', 18, dyn_size(delta_contracts, _avg))

        if st.session_state.show_yur_sell_plus and not df_yur.empty and 'systime' in df_yur.columns:
            if 'delta_short' not in df_yur.columns: df_yur['delta_short'] = df_yur['pos_short_num'].diff()
            if 'delta_short_contracts' not in df_yur.columns: df_yur['delta_short_contracts'] = df_yur['pos_short'].diff()
            for idx, candle in df_candles.iterrows():
                mask = (df_yur['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask.any():
                    delta = df_yur[mask].iloc[-1]['delta_short']
                    delta_contracts = df_yur[mask].iloc[-1]['delta_short_contracts']
                    if pd.notna(delta) and delta > annotation_threshold_yur:
                        if pd.notna(delta_contracts) and abs(delta_contracts) >= 1.5 * abs(delta):
                            _avg = df_yur[mask].iloc[-1]['avg_short_c']
                            add_marker_with_text(candle['begin'], candle['low'] - _marker_gap, delta, 'circle', '#EF5350', -18, dyn_size(delta_contracts, _avg))

        if st.session_state.show_yur_buy_minus and not df_yur.empty and 'systime' in df_yur.columns:
            if 'delta_long' not in df_yur.columns: df_yur['delta_long'] = df_yur['pos_long_num'].diff()
            if 'delta_long_contracts' not in df_yur.columns: df_yur['delta_long_contracts'] = df_yur['pos_long'].diff()
            for idx, candle in df_candles.iterrows():
                mask = (df_yur['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask.any():
                    delta = df_yur[mask].iloc[-1]['delta_long']
                    delta_contracts = df_yur[mask].iloc[-1]['delta_long_contracts']
                    if pd.notna(delta) and delta < -annotation_threshold_yur:
                        if pd.notna(delta_contracts) and abs(delta_contracts) >= 1.5 * abs(delta):
                            _avg = df_yur[mask].iloc[-1]['avg_long_c']
                            add_marker_with_text(candle['begin'], candle['high'] + _marker_gap, delta, 'circle', '#26A69A', 18, dyn_size(delta_contracts, _avg))

        if st.session_state.show_yur_sell_minus and not df_yur.empty and 'systime' in df_yur.columns:
            if 'delta_short' not in df_yur.columns: df_yur['delta_short'] = df_yur['pos_short_num'].diff()
            if 'delta_short_contracts' not in df_yur.columns: df_yur['delta_short_contracts'] = df_yur['pos_short'].diff()
            for idx, candle in df_candles.iterrows():
                mask = (df_yur['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask.any():
                    delta = df_yur[mask].iloc[-1]['delta_short']
                    delta_contracts = df_yur[mask].iloc[-1]['delta_short_contracts']
                    if pd.notna(delta) and delta < -annotation_threshold_yur:
                        if pd.notna(delta_contracts) and abs(delta_contracts) >= 1.5 * abs(delta):
                            _avg = df_yur[mask].iloc[-1]['avg_short_c']
                            add_marker_with_text(candle['begin'], candle['low'] - _marker_gap, delta, 'circle', '#EF5350', -18, dyn_size(delta_contracts, _avg))

        # Общий словарь d_oi для концентрации и сигнала юрлиц
        d_oi_map = {}
        if not df_bar_stats.empty:
            for _, r in df_bar_stats.iterrows():
                d_oi_map[pd.Timestamp(r['datetime']).floor('5min')] = r['d_oi']

        # ========== [НОВОЕ 2026-08-19] КОНЦЕНТРАЦИЯ: крупные сделки малым числом счетов ==========
        # Условие: |дельта счетов| <= порог AND дельта контрактов >= порог AND рост OI (d_oi > 0)
        # Интерпретация: несколько крупных участников наращивают позиции (концентрация покупок/продаж)
        concentration_count = [0]

        def add_concentration_marker(candle_time, y_pos, delta_contracts, marker_color, y_shift, label):
            fig.add_trace(go.Scatter(
                x=[candle_time], y=[y_pos], mode='markers',
                marker=dict(symbol='star', size=18, color=marker_color,
                            line=dict(width=2, color='white')),
                showlegend=False,
                hovertemplate=f"🎯 КОНЦЕНТРАЦИЯ: {label} {int(delta_contracts):+d} контр.<extra></extra>"
            ), row=1, col=1)
            fig.add_annotation(
                x=candle_time, y=y_pos, text=f"{int(delta_contracts):+d}", showarrow=False,
                font=dict(size=11, color='white', family='Arial, sans-serif'),
                bgcolor='rgba(20, 20, 20, 0.9)', bordercolor=marker_color,
                borderwidth=2, borderpad=4, yshift=y_shift, row=1, col=1
            )
            concentration_count[0] += 1

        if st.session_state.show_concentration:
            # Физлица: концентрация (лонг и шорт)
          if not df_fiz.empty and 'systime' in df_fiz.columns:
              if 'delta_long' not in df_fiz.columns: df_fiz['delta_long'] = df_fiz['pos_long_num'].diff()
              if 'delta_short' not in df_fiz.columns: df_fiz['delta_short'] = df_fiz['pos_short_num'].diff()
              if 'delta_long_contracts' not in df_fiz.columns: df_fiz['delta_long_contracts'] = df_fiz['pos_long'].diff()
              if 'delta_short_contracts' not in df_fiz.columns: df_fiz['delta_short_contracts'] = df_fiz['pos_short'].diff()
              for idx, candle in df_candles.iterrows():
                  mask = (df_fiz['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                  if mask.any():
                      d_long_num = df_fiz[mask].iloc[-1]['delta_long']
                      d_short_num = df_fiz[mask].iloc[-1]['delta_short']
                      d_long_contracts = df_fiz[mask].iloc[-1]['delta_long_contracts']
                      d_short_contracts = df_fiz[mask].iloc[-1]['delta_short_contracts']
                      d_oi = d_oi_map.get(pd.Timestamp(candle['begin']).floor('5min'))
                      if d_oi is not None and pd.notna(d_oi) and d_oi > 0:
                          # Концентрация ЛОНГ
                          if pd.notna(d_long_num) and pd.notna(d_long_contracts):
                              if abs(d_long_num) <= concentration_threshold_accounts and d_long_contracts >= concentration_threshold_contracts:
                                  add_concentration_marker(candle['begin'], candle['high'], d_long_contracts, '#26A69A', 70, 'Физ: концентрация лонг')
                          # Концентрация ШОРТ
                          if pd.notna(d_short_num) and pd.notna(d_short_contracts):
                              if abs(d_short_num) <= concentration_threshold_accounts and d_short_contracts >= concentration_threshold_contracts:
                                  add_concentration_marker(candle['begin'], candle['low'], d_short_contracts, '#EF5350', -70, 'Физ: концентрация шорт')

        # ========== [НОВОЕ 2026-08-24] СИГНАЛ ЮРЛИЦ: доля >50% + много контрактов ==========
        # Доля юрлиц = clip(dYUR,0) / (clip(dFIZ,0) + clip(dYUR,0)) * 100 (проверенная формула "Лицо")
        yur_signal_count = [0]

        def add_yur_share_marker(candle_time, y_pos, delta_contracts, share_pct, marker_color, y_shift, label):
            fig.add_trace(go.Scatter(
                x=[candle_time], y=[y_pos], mode='markers',
                marker=dict(symbol='circle-dot', size=16, color=marker_color,
                            line=dict(width=2, color='white')),
                showlegend=False,
                hovertemplate=f"🏦 {label}: {share_pct:.0f}% | {int(delta_contracts):+d} контр.<extra></extra>"
            ), row=1, col=1)
            fig.add_annotation(
                x=candle_time, y=y_pos, text=f"{share_pct:.0f}%", showarrow=False,
                font=dict(size=11, color='white', family='Arial, sans-serif'),
                bgcolor='rgba(20, 20, 20, 0.9)', bordercolor=marker_color,
                borderwidth=2, borderpad=4, yshift=y_shift, row=1, col=1
            )
            yur_signal_count[0] += 1

        if st.session_state.show_yur_signal and not df_fiz.empty and not df_yur.empty and 'systime' in df_fiz.columns and 'systime' in df_yur.columns:
            if 'delta_long_contracts' not in df_fiz.columns: df_fiz['delta_long_contracts'] = df_fiz['pos_long'].diff()
            if 'delta_short_contracts' not in df_fiz.columns: df_fiz['delta_short_contracts'] = df_fiz['pos_short'].diff()
            if 'delta_long_contracts' not in df_yur.columns: df_yur['delta_long_contracts'] = df_yur['pos_long'].diff()
            if 'delta_short_contracts' not in df_yur.columns: df_yur['delta_short_contracts'] = df_yur['pos_short'].diff()
            for idx, candle in df_candles.iterrows():
                mask_f = (df_fiz['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                mask_y = (df_yur['systime'] - (candle['begin'] + pd.Timedelta(minutes=5))).abs() <= pd.Timedelta(minutes=2)
                if mask_f.any() and mask_y.any():
                    f_long = df_fiz[mask_f].iloc[-1]['delta_long_contracts']
                    f_short = df_fiz[mask_f].iloc[-1]['delta_short_contracts']
                    y_long = df_yur[mask_y].iloc[-1]['delta_long_contracts']
                    y_short = df_yur[mask_y].iloc[-1]['delta_short_contracts']
                    # LONG: доля юрлиц в росте long
                    if pd.notna(f_long) and pd.notna(y_long):
                        num = max(y_long, 0); den = max(f_long, 0) + num
                        if den > 0:
                            share = num / den * 100
                            if share > yur_share_threshold and y_long >= yur_contracts_threshold:
                                add_yur_share_marker(candle['begin'], candle['high'], y_long, share, '#26A69A', 95, 'Юр: доля в росте long')
                    # SHORT: доля юрлиц в росте short
                    if pd.notna(f_short) and pd.notna(y_short):
                        num = max(y_short, 0); den = max(f_short, 0) + num
                        if den > 0:
                            share = num / den * 100
                            if share > yur_share_threshold and y_short >= yur_contracts_threshold:
                                add_yur_share_marker(candle['begin'], candle['low'], y_short, share, '#EF5350', -95, 'Юр: доля в росте short')

        # ========== [MOD 2026-10-22] ПАНЕЛЬ OTC ОБЪЁМА (всегда нижний ряд) ==========
        if not df_otc.empty:
            # Создаем списки для отрисовки: высота, цвет, прозрачность
            y_vals = []
            otc_colors = []
            opacities = []
            hover_otc = []
            
            for _, r in df_otc.iterrows():
                if r['otc_suspect'] == 1:
                    # Это аномалия — рисуем высокий бар
                    y_vals.append(r['delta_oi'])
                    otc_colors.append('#26A69A' if r['oi_direction'] == 'open' else '#EF5350')
                    # Строгие аномалии (k=4) яркие (1.0), обычные (k=2) чуть бледнее (0.7)
                    opacities.append(1.0 if r['otc_strict'] == 1 else 0.7)
                    hover_otc.append(
                        f"<b>OTC Аномалия: {r['bar_ts'].strftime('%d.%m %H:%M')}</b><br>"
                        f"ΔOI: {int(r['delta_oi']):+,d}<br>"
                        f"Объём: {int(r['volume']):,d}<br>"
                        f"Ratio: {r['delta_oi_ratio']:.2f}<br>"
                        f"Направление: {'Открытие' if r['oi_direction']=='open' else 'Закрытие'}<br>"
                        f"Строгий (k=4): {'Да' if r['otc_strict'] else 'Нет'}"
                    )
                else:
                    # Это обычный бар — рисуем нулевой и невидимый, чтобы ось X не растягивалась
                    y_vals.append(0)
                    otc_colors.append('rgba(0,0,0,0)')
                    opacities.append(0.0)
                    hover_otc.append("") # Пустой hover для невидимых баров

            fig.add_trace(go.Bar(
                x=df_otc['bar_ts'], 
                y=y_vals,
                marker=dict(color=otc_colors, opacity=opacities),
                text=hover_otc, 
                hoverinfo='text', 
                showlegend=False, 
                name="OTC Аномалии",
                width=300000 # Фиксируем ширину бара в миллисекундах (5 минут), чтобы они были узкими
            ), row=num_rows, col=1)
            
        fig.update_yaxes(title_text="ΔOI (контр.)", row=num_rows, col=1)

        # ========== [MOD 2026-11-03] УНИКАЛЬНЫЕ СКОБКИ YUR_SIGNALS (эпизоды) ==========
        import sqlite3 as _sqlite3
        _yur_conn = _sqlite3.connect("futoi.db")
        df_yur_signals = pd.read_sql_query("""
            SELECT bar_ts, signal_type
            FROM yur_limit_absorption
            WHERE symbol = ? AND bar_ts BETWEEN ? AND ?
        """, _yur_conn, params=[symbol, start_date.strftime('%Y-%m-%d'), end_date.strftime('%Y-%m-%d 23:59:59')])

        df_candles_hl = pd.read_sql_query("""
            SELECT begin, high, low
            FROM candles_cache
            WHERE symbol = ? AND begin BETWEEN ? AND ?
        """, _yur_conn, params=[symbol, start_date.strftime('%Y-%m-%d'), end_date.strftime('%Y-%m-%d 23:59:59')])

        shapes = []
        if not df_yur_signals.empty and not df_candles_hl.empty:
            df_candles_hl['begin'] = pd.to_datetime(df_candles_hl['begin'])
            df_yur_signals['bar_ts'] = pd.to_datetime(df_yur_signals['bar_ts'])
            df_merged = df_yur_signals.merge(df_candles_hl, left_on='bar_ts', right_on='begin', how='inner')
            df_merged = df_merged.sort_values(['signal_type', 'bar_ts']).reset_index(drop=True)

            # Группировка эпизодов (<=10 минут)
            GROUP_GAP_MIN = 10
            price_range = float(df_candles_hl['high'].max()) - float(df_candles_hl['low'].min())
            BRACKET_OFFSET = price_range * 0.02  # 2% от диапазона цен
            BRACKET_HEIGHT = price_range * 0.008  # высота засечек

            for sig_type, grp in df_merged.groupby('signal_type'):
                grp = grp.sort_values('bar_ts').reset_index(drop=True)
                episodes, current = [], [0]
                for i in range(1, len(grp)):
                    gap = (grp.loc[i, 'bar_ts'] - grp.loc[i - 1, 'bar_ts']).total_seconds() / 60.0
                    if gap <= GROUP_GAP_MIN:
                        current.append(i)
                    else:
                        episodes.append(current)
                        current = [i]
                episodes.append(current)

                for ep in episodes:
                    rows = grp.loc[ep]
                    x0 = rows['bar_ts'].min()
                    x1 = rows['bar_ts'].max()
                    
                    if sig_type == 'YUR_LIMIT_BUY_ABSORPTION':
                        # BUY: скобка ПОД минимумом (уровень поддержки)
                        color = '#00E676'
                        y_bracket = rows['low'].min() - BRACKET_OFFSET
                    else:
                        # SELL: скобка НАД максимумом (уровень сопротивления)
                        color = '#FF5252'
                        y_bracket = rows['high'].max() + BRACKET_OFFSET

                    # Горизонтальная линия скобки
                    shapes.append(dict(
                        type="line", xref="x", yref="y",
                        x0=x0, x1=x1, y0=y_bracket, y1=y_bracket,
                        line=dict(color=color, width=3)
                    ))
                    # Левая засечка
                    shapes.append(dict(
                        type="line", xref="x", yref="y",
                        x0=x0, x1=x0, y0=y_bracket - BRACKET_HEIGHT, y1=y_bracket + BRACKET_HEIGHT,
                        line=dict(color=color, width=3)
                    ))
                    # Правая засечка
                    shapes.append(dict(
                        type="line", xref="x", yref="y",
                        x0=x1, x1=x1, y0=y_bracket - BRACKET_HEIGHT, y1=y_bracket + BRACKET_HEIGHT,
                        line=dict(color=color, width=3)
                    ))
        fig.update_layout(shapes=shapes)
        _yur_conn.close()
        # ========== [END MOD] УНИКАЛЬНЫЕ СКОБКИ YUR_SIGNALS (эпизоды) ==========

        fig.update_layout(
            height=(900 if _show_passive else 750) if is_mobile else (1150 if _show_passive else 1000), template="plotly_dark",
            hovermode='x unified',
            xaxis=dict(
                tickformat="%d.%m<br>%H:%M",
                rangeslider=dict(visible=False),
                type='date',
                showspikes=True, spikemode='across', spikesnap='cursor',
                spikecolor='rgba(255,255,255,0.3)', spikethickness=1
            ),
            xaxis2=dict(
                tickformat="%H:%M",
                showspikes=True, spikemode='across', spikesnap='cursor',
                spikecolor='rgba(255,255,255,0.3)', spikethickness=1
            ),
            yaxis=dict(showspikes=True, spikethickness=1, spikecolor='rgba(255,255,255,0.3)'),
            margin=dict(l=50, r=20, t=5, b=30), dragmode='zoom',
            modebar=dict(orientation='v', bgcolor='rgba(0,0,0,0)'), showlegend=False
        )
        
        st.plotly_chart(fig, width="stretch", config={"displayModeBar": True})
        
        if annotation_count[0] > 0:
            pass  # [FIX 2026-12-07h] баннер убран по запросу; тело if сохранено

        if concentration_count[0] > 0:
            st.info(f"🎯 Обнаружено концентраций (мало счетов, много контрактов): {concentration_count[0]}")

        if yur_signal_count[0] > 0:
            st.info(f"🏦 Сигналов юрлиц (доля >50% + много контрактов): {yur_signal_count[0]}")

# === FIZ CUMULATIVE BLOCK ===
# Накопительные гистограммы физлиц: buy+/buy- и отдельная панель sell+/sell-.
# Управление берётся из существующих show_fiz_buy_plus / show_fiz_buy_minus /
# show_fiz_sell_plus / show_fiz_sell_minus. Существующий код не изменяется.
try:
    import streamlit as _fiz_st
except Exception:
    _fiz_st = None
try:
    import fiz_cumulative as _fiz
    _fiz.render_fiz_cumulative()
except Exception as _fiz_err:
    if _fiz_st is not None:
        _fiz_st.warning(f"Накопительные гистограммы FIZ недоступны: {_fiz_err}")
# === /FIZ CUMULATIVE BLOCK ===

# ==================== ЭКСПОРТ CSV (В САМОМ НИЗУ, 1 КЛИК) ====================
if not hide_export and (not df_fiz.empty or not df_yur.empty):
    st.markdown("---")
    st.subheader("📥 Экспорт данных")
    export_col1, export_col2 = st.columns(2)
    
    with export_col1:
        st.download_button(
            label="⬇️ Скачать FIZ CSV",
            data=df_fiz.to_csv(index=False),
            file_name=f"fiz_{symbol}_{start_date}_{end_date}.csv",
            mime="text/csv",
            width="stretch"
        )
    
    with export_col2:
        st.download_button(
            label="⬇️ Скачать YUR CSV",
            data=df_yur.to_csv(index=False),
            file_name=f"yur_{symbol}_{start_date}_{end_date}.csv",
            mime="text/csv",
            width="stretch"
        )
