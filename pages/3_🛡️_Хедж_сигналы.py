#!/usr/bin/env python3
"""
[NEW 2026-08-30] Страница "Хедж сигналы" для FUTOI Dashboard
Показывает сигналы хеджирования по индексам: ОТКРЫТЬ / ДЕРЖАТЬ / ЗАКРЫТЬ / ---
"""
import streamlit as st
import pandas as pd
import sqlite3
import json
from datetime import datetime, date, timedelta
from pathlib import Path

st.set_page_config(page_title="Хедж сигналы", layout="wide", initial_sidebar_state="collapsed")

# [FIX] Отключаем кэш для этой страницы
st_autorefresh = None
try:
    from streamlit_autorefresh import st_autorefresh
    st_autorefresh(interval=5 * 60 * 1000, key="hedge-dashboard-refresh")
except ImportError:
    pass

# ==================== КОНФИГУРАЦИЯ ====================
DB_PATH = '/home/kalian/moexbot/hedgebot.db'
HEDGE_CONFIG = {
    'IMOEX': {'name': 'Индекс МосБиржи', 'logic': 'standard'},
    'MCFTR': {'name': 'Индекс МосБиржи полный', 'logic': 'standard'},
    'CNYRUB_TOM': {'name': 'Юань/Рубль', 'logic': 'inverse'},
    'GLDRUB_TOM': {'name': 'Золото/Рубль', 'logic': 'inverse'},
}


# ==================== ФУНКЦИИ ЧТЕНИЯ ДАННЫХ ====================
def load_states():
    """Загрузка текущих состояний бота из SQLite"""
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute("SELECT states_json FROM hedge_states WHERE id = 1")
        row = cursor.fetchone()
        conn.close()
        
        if row and row['states_json']:
            return json.loads(row['states_json'])
        return {}
    except Exception as e:
        st.error(f"Ошибка загрузки состояний: {e}")
        return {}


def load_signals(limit=500):
    """Загрузка истории сигналов из SQLite"""
    try:
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute("""
            SELECT index_name, signal, price, date, time, created_at
            FROM hedge_signals
            ORDER BY created_at DESC
            LIMIT ?
        """, (limit,))
        rows = cursor.fetchall()
        conn.close()
        
        df = pd.DataFrame(rows, columns=['index_name', 'signal', 'price', 'date', 'time', 'created_at'])
        return df
    except Exception as e:
        st.error(f"Ошибка загрузки сигналов: {e}")
        return pd.DataFrame()


def get_display_status(signal, position):
    """Определение статуса для отображения (как в боте)"""
    if signal and "ОТКРЫТЬ" in signal:
        return "ОТКРЫТЬ ХЕДЖ", "🟢"
    elif signal and "ЗАКРЫТЬ" in signal:
        return "ЗАКРЫТЬ ХЕДЖ", "🔴"
    elif signal == "НЕТ СИГНАЛА" and position == 'hedge_open':
        return "ДЕРЖАТЬ ХЕДЖ", "🟡"
    else:
        return "---", "⚪"


def get_status_color(status):
    """Цвет для статуса"""
    if "ОТКРЫТЬ" in status:
        return "success"
    elif "ЗАКРЫТЬ" in status:
        return "error"
    elif "ДЕРЖАТЬ" in status:
        return "warning"
    else:
        return "secondary"


# ==================== ЗАГРУЗКА ДАННЫХ ====================
states = load_states()
signals_df = load_signals(limit=500)


# [NEW 2026-11-17] Пакет 2 (F2): незакрытые хеджи — дата и цена входа.
# Логика повторяет журнал: ОТКРЫТЬ задаёт вход, ЗАКРЫТЬ (с датой >= входа) сбрасывает.
def _calc_open_hedges(df):
    res = {}
    if df is None or df.empty or 'index_name' not in df.columns:
        return res
    for _idx in df['index_name'].unique():
        _sub = df[df['index_name'] == _idx].sort_values('date', ascending=True)
        _op = None
        for _, _r in _sub.iterrows():
            _s = str(_r['signal'])
            if 'ЗАКРЫТЬ' in _s:
                if _op is not None and str(_r['date']) >= str(_op['date']):
                    _op = None
            elif 'ОТКРЫТЬ' in _s:
                _op = {'date': _r['date'], 'price': _r['price']}
        if _op is not None:
            res[_idx] = _op
    return res


# [NEW 2026-11-17] V4: единый формат цены (CNY — 4 знака, остальные — 2)
def _fmt_px(v, digits):
    try:
        if v is None or pd.isna(v):
            return '—'
        return f"{float(v):.{digits}f}"
    except (TypeError, ValueError):
        return str(v)


OPEN_HEDGES = _calc_open_hedges(signals_df)

# ==================== ЗАГОЛОВОК ====================
st.markdown("## 🛡️ Хедж сигналы")
st.markdown(f"📅 **Обновлено:** {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}")
st.markdown("---")

# ==================== СЕКЦИЯ 1: КАРТОЧКИ ТЕКУЩИХ СТАТУСОВ ====================
st.markdown("### 📊 Текущие статусы")

index_cards = []
for index, config in HEDGE_CONFIG.items():
    if index not in states:
        continue
    
    state = states[index]
    current_signal = state.get('current_signal', 'НЕТ СИГНАЛА')
    last_price = state.get('last_price', 0)
    position = state.get('position', None)
    last_update = state.get('last_update', '')
    
    display_status, emoji = get_display_status(current_signal, position)
    status_color = get_status_color(display_status)
    
    # [FIX 2026-11-17] D3: было только %H:%M — протухшие данные выглядели свежими.
    # Добавлены дата и возраст в днях.
    update_str = "N/A"
    stale_days = None
    if last_update:
        try:
            update_dt = datetime.fromisoformat(last_update) if isinstance(last_update, str) else last_update
            update_str = update_dt.strftime('%d.%m %H:%M')
            stale_days = (datetime.now() - update_dt).days
        except Exception:
            update_str = str(last_update)
    
    index_cards.append({
        'index': index,
        'name': config['name'],
        'signal': current_signal,
        'price': last_price,
        'position': position,
        'display_status': display_status,
        'emoji': emoji,
        'status_color': status_color,
        'last_update': update_str,
        'stale_days': stale_days  # [FIX 2026-11-17] D3
    })

if index_cards:
    cols = st.columns(len(index_cards))
    
    for i, card in enumerate(index_cards):
        with cols[i]:
            st.markdown(f"**{card['emoji']} {card['name']}**")
            # [FIX 2026-11-15] Защита от строковых значений цены в БД
            try:
                price_val = float(card['price'])
                price_display = f"{price_val:.2f}"
            except (ValueError, TypeError):
                price_display = str(card['price']) if card['price'] else "N/A"
            # [NEW 2026-11-17] V3/F2: delta = текущий P&L открытого хеджа
            _delta = None
            _oh = OPEN_HEDGES.get(card['index'])
            if _oh and card['position'] == 'hedge_open':
                try:
                    _op = float(_oh['price'])
                    _cp = float(card['price'])
                    _lg = HEDGE_CONFIG.get(card['index'], {}).get('logic', 'standard')
                    _pnl = ((_op - _cp) if _lg == 'standard' else (_cp - _op)) / _op * 100
                    _delta = f"{_pnl:+.2f}% P&L"
                except (TypeError, ValueError, ZeroDivisionError):
                    _delta = None
            st.metric(label="Цена", value=price_display, delta=_delta)
            # [FIX 2026-11-17] D4: status_color вычислялся, но не применялся
            _colors = {'success': '#28a745', 'error': '#dc3545',
                       'warning': '#ffc107', 'secondary': '#6c757d'}
            _c = _colors.get(card['status_color'], '#6c757d')
            st.markdown(
                f"**Статус:** <span style='color:{_c};font-weight:600'>{card['display_status']}</span>",
                unsafe_allow_html=True)
            st.caption(f"🕒 {card['last_update']}")
            # [FIX 2026-11-17] D3: бейдж устаревших данных
            if card.get('stale_days') is not None and card['stale_days'] >= 2:
                st.caption(f"⚠️ данные устарели: {card['stale_days']} дн.")
    
    st.markdown("---")
else:
    st.warning("⚠️ Нет данных о состояниях индексов")

# ==================== СЕКЦИЯ 3: ИСТОРИЯ СИГНАЛОВ С ФИЛЬТРАМИ ====================

# [FIX 2026-11-17] D2: при сбое чтения БД load_signals возвращает df БЕЗ колонок ->
# обращение к ['index_name'] давало KeyError. Создаём пустой df с нужной схемой.
if signals_df.empty or 'index_name' not in signals_df.columns:
    st.warning("⚠️ Нет данных сигналов (БД пуста или недоступна)")
    signals_df = pd.DataFrame(columns=['index_name','signal','price','date','time','created_at'])

# [FIX] Создаём колонку с человекочитаемыми именами индексов
signals_df['index_display'] = signals_df['index_name'].map(
    lambda x: HEDGE_CONFIG.get(x, {}).get('name', x)
)

st.markdown("---")
st.markdown("### 🔍 История сигналов")

col1, col2, col3 = st.columns([2, 2, 1])

with col1:
    available_indexes = ['Все'] + [HEDGE_CONFIG.get(idx, {}).get('name', idx) 
                                    for idx in HEDGE_CONFIG.keys() 
                                    if idx in signals_df['index_name'].unique()]
    selected_index = st.selectbox("Индекс:", available_indexes, index=0)

with col2:
    period_options = ['Сегодня', '7 дней', '30 дней', 'Вся история']
    selected_period = st.selectbox("Период:", period_options, index=2)

with col3:
    limit_options = [10, 25, 50, 100]
    selected_limit = st.selectbox("Лимит:", limit_options, index=1)

filtered_df = signals_df.copy()

if selected_index != 'Все':
    index_key = [k for k, v in HEDGE_CONFIG.items() if v['name'] == selected_index][0]
    filtered_df = filtered_df[filtered_df['index_name'] == index_key]

if selected_period == 'Сегодня':
    today = date.today().strftime('%Y-%m-%d')
    filtered_df = filtered_df[filtered_df['date'] == today]
elif selected_period == '7 дней':
    week_ago = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d')
    filtered_df = filtered_df[filtered_df['date'] >= week_ago]
elif selected_period == '30 дней':
    month_ago = (datetime.now() - timedelta(days=30)).strftime('%Y-%m-%d')
    filtered_df = filtered_df[filtered_df['date'] >= month_ago]

filtered_df = filtered_df.head(selected_limit)

if not filtered_df.empty:
    history_display = filtered_df[['date', 'time', 'index_display', 'signal', 'price']].copy()
    history_display.columns = ['Дата', 'Время', 'Индекс', 'Сигнал', 'Цена']

    # [NEW 2026-11-17] V4: формат цены по инструменту (до сортировки — порядок строк совпадает)
    _hd_digits = filtered_df['index_name'].map(lambda k: 4 if k == 'CNYRUB_TOM' else 2)
    history_display['Цена'] = [_fmt_px(v, d)
                               for v, d in zip(history_display['Цена'], _hd_digits)]
    
    # [FIX] Сортировка по дате (свежие вверху)
    history_display = history_display.sort_values('Дата', ascending=False).reset_index(drop=True)
    
    history_display['Сигнал'] = history_display['Сигнал'].map(
        lambda x: f"🟢 {x}" if "ОТКРЫТЬ" in x else f"🔴 {x}"
    )
    
    st.dataframe(history_display, width='stretch', hide_index=True)  # [FIX 2026-11-17] use_container_width -> width
    st.caption(f"Найдено {len(history_display)} сигналов за выбранный период")
else:
    st.info("ℹ️ Нет сигналов за выбранный период")

# ==================== СЕКЦИЯ 4: ЖУРНАЛ ЭФФЕКТИВНОСТИ ХЕДЖЕЙ ====================
st.markdown("---")
st.markdown("### 📊 Журнал эффективности хеджей")

hedge_journal = []

if not signals_df.empty:
    for index in signals_df['index_name'].unique():
        index_signals = signals_df[signals_df['index_name'] == index].copy()
        index_signals = index_signals.sort_values('date', ascending=True).reset_index(drop=True)
        
        open_price = None
        open_date = None
        open_time = None
        
        for _, row in index_signals.iterrows():
            signal = row['signal']
            price = row['price']
            
            if "ЗАКРЫТЬ" in signal:
                if open_price is not None:
                    if str(row['date']) >= str(open_date):
                        logic = HEDGE_CONFIG.get(index, {}).get('logic', 'standard')
                        if logic == 'standard':
                            change = ((open_price - price) / open_price) * 100
                        else:
                            change = ((price - open_price) / open_price) * 100
                        
                        hedge_journal.append({
                            'index': index,
                            'index_display': HEDGE_CONFIG.get(index, {}).get('name', index),
                            'open_date': open_date,
                            'open_time': open_time,
                            'open_price': open_price,
                            'close_date': row['date'],
                            'close_time': row['time'],
                            'close_price': price,
                            'efficiency': change
                        })
                        open_price = None
                        open_date = None
                        open_time = None
                    else:
                        pass
            
            elif "ОТКРЫТЬ" in signal:
                open_price = price
                open_date = row['date']
                open_time = row['time']
        
        if open_price is not None:
            hedge_journal.append({
                'index': index,
                'index_display': HEDGE_CONFIG.get(index, {}).get('name', index),
                'open_date': open_date,
                'open_time': open_time,
                'open_price': open_price,
                'close_date': '—',
                'close_time': '—',
                'close_price': '—',
                'efficiency': None,
                'status': '🟡 ДЕРЖАТЬ'
            })

if hedge_journal:
    journal_df = pd.DataFrame(hedge_journal)
    
    # [FIX] Сортировка по дате открытия (свежие вверху)
    # [NEW 2026-11-17] F3: длительность (для открытых — до сегодня) и тип хеджа
    _today_str = date.today().strftime('%Y-%m-%d')

    def _days_between(a, b):
        try:
            d1 = datetime.strptime(str(a), '%Y-%m-%d')
            d2 = datetime.strptime(str(b) if str(b) != '—' else _today_str, '%Y-%m-%d')
            return (d2 - d1).days
        except Exception:
            return None

    journal_df['days'] = [_days_between(o, cl)
                          for o, cl in zip(journal_df['open_date'], journal_df['close_date'])]
    journal_df['hedge_type'] = journal_df['index'].map(
        lambda k: 'ЛОНГ' if HEDGE_CONFIG.get(k, {}).get('logic') == 'inverse' else 'ШОРТ')

    # [NEW 2026-11-17] F2: текущая эффективность открытого хеджа от last_price
    def _open_eff(row):
        if str(row['close_date']) != '—':
            return None
        _st = states.get(row['index'], {})
        try:
            _o = float(row['open_price'])
            _c = float(_st.get('last_price'))
            return ((_o - _c) if row['hedge_type'] == 'ШОРТ' else (_c - _o)) / _o * 100
        except (TypeError, ValueError, ZeroDivisionError):
            return None

    journal_df['open_eff'] = journal_df.apply(_open_eff, axis=1)

    # [NEW 2026-11-17] F4: фильтры журнала (независимы от фильтров истории)
    _jc1, _jc2, _jc3 = st.columns([2, 2, 2])
    with _jc1:
        _j_opts = ['Все'] + sorted(journal_df['index_display'].unique().tolist())
        _j_idx = st.selectbox("Индекс (журнал):", _j_opts, index=0, key='jr_index')
    with _jc2:
        _j_per = st.selectbox("Период открытия:",
                              ['Вся история', '30 дней', '90 дней', '180 дней'],
                              index=0, key='jr_period')
    with _jc3:
        _j_sort = st.radio("Сортировка:", ['По закрытию ↓', 'По открытию ↓'],
                           index=0, key='jr_sort', horizontal=True)

    if _j_idx != 'Все':
        journal_df = journal_df[journal_df['index_display'] == _j_idx]
    if _j_per != 'Вся история':
        _nd = int(_j_per.split()[0])
        _from = (datetime.now() - timedelta(days=_nd)).strftime('%Y-%m-%d')
        journal_df = journal_df[journal_df['open_date'] >= _from]

    # [NEW 2026-11-17] F7: по закрытию (открытые сверху); старая сортировка сохранена опцией
    if _j_sort == 'По закрытию ↓':
        journal_df = journal_df.assign(
            _sk=journal_df['close_date'].astype(str).replace('—', '9999-12-31'))
        journal_df = journal_df.sort_values('_sk', ascending=False).drop(columns=['_sk']).reset_index(drop=True)
    else:
        journal_df = journal_df.sort_values('open_date', ascending=False).reset_index(drop=True)

    if journal_df.empty:
        st.info("ℹ️ По выбранным фильтрам хеджей нет")
    
    journal_display = journal_df[['index_display', 'open_date', 'open_price', 
                                   'close_date', 'close_price', 'efficiency']].copy()
    journal_display.columns = ['Индекс', 'Открыт', 'Цена открытия', 
                                'Закрыт', 'Цена закрытия', 'Эффективность %']

    # [FIX 2026-11-17] D1: поле status уже было в данных, но в таблицу не попадало
    journal_display['Статус'] = journal_df['close_date'].apply(
        lambda v: '🟡 ДЕРЖАТЬ' if str(v) == '—' else 'Закрыт')

    # [FIX 2026-11-17] Пакет 0: 'Цена закрытия' содержала float + '—' (dtype object)
    # -> pyarrow.ArrowTypeError, Streamlit писал traceback и применял авто-фикс.
    # Приводим цены к единому строковому типу + формат по инструменту (V4).
    def _fmt_price(v, digits):
        try:
            if v is None or pd.isna(v):
                return '—'
            return f"{float(v):.{digits}f}"
        except (TypeError, ValueError):
            return str(v)

    _digits = journal_df['index'].map(lambda k: 4 if k == 'CNYRUB_TOM' else 2).tolist()
    for _col in ['Цена открытия', 'Цена закрытия']:
        journal_display[_col] = [_fmt_price(v, d)
                                 for v, d in zip(journal_display[_col], _digits)]

    # [NEW 2026-11-17] F2/F3: колонки Дней, Тип, Текущая эффективность
    journal_display['Дней'] = journal_df['days'].tolist()
    journal_display['Тип'] = journal_df['hedge_type'].tolist()
    journal_display['Текущая эфф. %'] = [
        '—' if (v is None or pd.isna(v)) else f"{float(v):+.2f}%"
        for v in journal_df['open_eff'].tolist()]
    
    # [NEW] Цветовое форматирование эффективности
    def color_efficiency(val):
        if pd.isna(val):
            return ''
        try:
            v = float(val)
            if v > 0:
                return 'background-color: #d4edda; color: #155724'
            elif v < 0:
                return 'background-color: #f8d7da; color: #721c24'
            else:
                return ''
        except:
            return ''
    
    def format_efficiency(val):
        if pd.isna(val):
            return '—'
        try:
            return f"{float(val):+.2f}%"
        except:
            return str(val)
    
    try:
        styled_journal = journal_display.style.map(  # [FIX 2026-11-17] applymap -> map (pandas 2.3.3)
            color_efficiency, subset=['Эффективность %']
        ).format({'Эффективность %': format_efficiency})
        st.dataframe(styled_journal, width='stretch', hide_index=True)  # [FIX 2026-11-17] use_container_width -> width
    except Exception as _style_err:
        # Fallback без стилизации
        # [FIX 2026-11-17] Пакет 0: раньше причина была невидима
        st.caption(f"⚠️ Стилизация недоступна: {type(_style_err).__name__}: {_style_err}")
        journal_display['Эффективность %'] = journal_display['Эффективность %'].apply(format_efficiency)
        st.dataframe(journal_display, width='stretch', hide_index=True)  # [FIX 2026-11-17] use_container_width -> width
    
    # Статистика
    closed_trades = journal_df[journal_df['efficiency'].notna()]
    if not closed_trades.empty:
        st.markdown("#### 📈 Статистика закрытых хеджей")
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.metric("Всего хеджей", len(journal_df))
        with col2:
            st.metric("Закрыто", len(closed_trades))
        with col3:
            positive = (closed_trades['efficiency'] > 0).sum()
            st.metric("Прибыльных", positive)
        with col4:
            if len(closed_trades) > 0:
                avg_change = closed_trades['efficiency'].mean()
                st.metric("Среднее изменение", f"{avg_change:+.2f}%")
            else:
                st.metric("Среднее изменение", "N/A")

        # [NEW 2026-11-17] F5: расширенная статистика
        _eff = closed_trades['efficiency'].astype(float)
        _wr = (_eff > 0).sum() / len(_eff) * 100 if len(_eff) else 0.0
        _s1, _s2, _s3, _s4, _s5 = st.columns(5)
        with _s1:
            st.metric("Win rate", f"{_wr:.1f}%")
        with _s2:
            st.metric("Сумма", f"{_eff.sum():+.2f}%")
        with _s3:
            st.metric("Лучший", f"{_eff.max():+.2f}%")
        with _s4:
            st.metric("Худший", f"{_eff.min():+.2f}%")
        with _s5:
            _dd = closed_trades['days'].dropna()
            st.metric("Ср. дней", f"{_dd.mean():.1f}" if len(_dd) else "N/A")

        # [NEW 2026-11-17] F5: разбивка по индексам
        _grp = closed_trades.groupby('index_display').agg(
            cnt=('efficiency', 'size'),
            win=('efficiency', lambda s: int((s > 0).sum())),
            total=('efficiency', 'sum'),
            avg=('efficiency', 'mean'),
        ).reset_index()
        _grp.columns = ['Индекс', 'Хеджей', 'Прибыльных', 'Сумма %', 'Среднее %']
        _grp['Win rate %'] = (_grp['Прибыльных'] / _grp['Хеджей'] * 100).round(1)
        _grp['Сумма %'] = _grp['Сумма %'].round(2)
        _grp['Среднее %'] = _grp['Среднее %'].round(2)
        st.markdown("#### 📋 По индексам")
        st.dataframe(_grp, width='stretch', hide_index=True)

    # [NEW 2026-11-17] F6: экспорт журнала (с учётом фильтров)
    st.download_button("⬇️ Скачать журнал (CSV)",
                       data=journal_df.to_csv(index=False).encode('utf-8-sig'),
                       file_name=f"hedge_journal_{date.today().strftime('%Y%m%d')}.csv",
                       mime='text/csv', key='jr_download')
else:
    st.info("ℹ️ Журнал хеджей пуст — сигналы накапливаются по мере работы бота")

# ==================== ФУТЕР ====================
st.markdown("---")
st.caption("🤖 Данные обновляются ботом `hedgebot.service` по расписанию: 10:10, 19:10, 00:10 МСК")
st.caption("📊 Страница автообновляется каждые 5 минут")
