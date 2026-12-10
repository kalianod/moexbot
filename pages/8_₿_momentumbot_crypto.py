#!/usr/bin/env python3
"""Страница momentumbot_crypto (Bybit) — отдельный проект от moexmomentumbot_sectors.
Только чтение: ~/momentumbot/logs/bot_state_final.json + momentumbot_crypto_history.db.
Модуль бота НЕ импортируется. Цены — из последнего снапшота либо по кнопке с Bybit.
"""
import os, json, sqlite3
from datetime import datetime, timezone, timedelta
import pandas as pd
import streamlit as st

CBASE = '/home/kalian/momentumbot'
STATE = os.path.join(CBASE, 'logs', 'bot_state_final.json')
DB = os.path.join(CBASE, 'momentumbot_crypto_history.db')
MSK = timezone(timedelta(hours=3))

st.set_page_config(page_title='momentumbot_crypto', layout='wide')
st.title('₿ momentumbot_crypto — портфель (Bybit)')
st.caption('Сигнальный бот: заявки не выставляет, объёмов не хранит. '
           'Отдельный проект от moexmomentumbot_sectors.')

def read_state():
    if not os.path.exists(STATE):
        st.warning(f'Файла состояния нет: {STATE}'); return {}, 'нет файла'
    if os.path.getsize(STATE) == 0:
        st.warning('Файл состояния пуст (0 байт) — бот ещё не сохранял портфель.')
        return {}, '0 байт'
    try:
        with open(STATE, encoding='utf-8') as f: return json.load(f), 'ok'
    except Exception as e:
        st.error(f'Состояние не читается: {e}'); return {}, 'ошибка'

def read_db():
    if not os.path.exists(DB): return None, None, None
    try:
        con = sqlite3.connect(f'file:{DB}?mode=ro', uri=True)
        hist = pd.read_sql_query("SELECT ts, msk_date, n_pos, avg_pnl FROM snapshots ORDER BY id", con)
        try:
            al = pd.read_sql_query("SELECT symbol, ts, drop_pct, kind FROM alerts ORDER BY id DESC LIMIT 50", con)
        except Exception:
            al = pd.DataFrame()
        last = con.execute("SELECT rows_json, ts FROM snapshots ORDER BY id DESC LIMIT 1").fetchone()
        con.close()
        return hist, al, (json.loads(last[0]), last[1]) if last else None
    except Exception as e:
        st.warning(f'БД недоступна: {e}'); return None, None, None

state, st_status = read_state()
hist, alerts, snap = read_db()
rows, snap_ts = snap if snap else ([], None)

if not rows:
    for sym, d in (state.get('current_portfolio') or {}).items():
        if d.get('status') != 'IN': continue
        ep = float(d.get('entry_price') or 0)
        rows.append(dict(symbol=sym, name=d.get('name', sym),
                         market_type=d.get('market_type', 'spot'),
                         entry_price=ep, price=ep, pnl_pct=0.0, days=None))
    if rows: st.info('Снапшотов нет — показаны цены входа, P&L не рассчитан.')

st.caption(f"Состояние бота: {state.get('last_update', '—')} ({st_status}) | "
           f"последний снапшот: {snap_ts or '—'} | сейчас {datetime.now(MSK):%d.%m.%Y %H:%M} МСК")

if not rows:
    st.info('Активных позиций нет.')
else:
    df = pd.DataFrame(rows)
    if st.button('🔄 Обновить цены с Bybit'):
        import requests, urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        px = {}
        for cat in ('spot', 'linear'):
            try:
                j = requests.get('https://api.bybit.com/v5/market/tickers',
                                 params={'category': cat}, timeout=25).json()
                for t in (j.get('result') or {}).get('list') or []:
                    try: px[(cat, t['symbol'])] = float(t['lastPrice'])
                    except Exception: pass
            except Exception as e:
                st.warning(f'{cat}: {type(e).__name__}')
        if px:
            df['price'] = df.apply(
                lambda r: px.get(('linear' if r['market_type'] == 'perpetual' else 'spot',
                                  r['symbol']), r['price']), axis=1)
            df['pnl_pct'] = (df['price'] / df['entry_price'] - 1) * 100
            st.success(f'Обновлено цен: {len(px)}')

    c1, c2, c3 = st.columns(3)
    c1.metric('Позиций', f"{len(df)}/30")
    c2.metric('Средняя P&L', f"{df['pnl_pct'].mean():+.2f}%")
    c3.metric('В плюсе / в минусе', f"{(df['pnl_pct']>0).sum()} / {(df['pnl_pct']<0).sum()}")

    show = df[['symbol', 'market_type', 'entry_price', 'price', 'pnl_pct', 'days']].copy()
    show['market_type'] = show['market_type'].map(lambda x: 'PERP' if x == 'perpetual' else 'SPOT')
    show.columns = ['Символ', 'Тип', 'Вход', 'Цена', 'P&L %', 'Дней']
    st.dataframe(show.sort_values('P&L %', ascending=False), use_container_width=True,
                 column_config={'P&L %': st.column_config.NumberColumn(format='%+.2f'),
                                'Вход': st.column_config.NumberColumn(format='%.6g'),
                                'Цена': st.column_config.NumberColumn(format='%.6g')})

if hist is not None and len(hist):
    st.subheader('История срезов')
    st.line_chart(hist.set_index('ts')[['avg_pnl', 'n_pos']])
    st.dataframe(hist.tail(20), use_container_width=True)

if alerts is not None and len(alerts):
    st.subheader('Срочные алерты')
    st.dataframe(alerts, use_container_width=True)

# ---------- Кандидаты (ранкинг из состояния бота) ----------
st.subheader('🎯 Кандидаты — из чего выбирал бот')
_rk = state.get('asset_ranking') or []
if not _rk:
    st.info('Ранкинг не сохранён в состоянии. Нужен завершённый цикл бота с правкой RANK-SAVE.')
else:
    def _as_bool(v):
        # в state булевы лежат строками: json.dump(default=str) сериализует numpy.bool_
        return v if isinstance(v, bool) else str(v).strip().lower() == 'true'
    _held = {r['symbol'] for r in rows}
    _rr = []
    for a_ in _rk:
        _sma = _as_bool(a_.get('sma_signal'))
        _abs = float(a_.get('absolute_momentum') or 0)
        _rr.append({'#': a_.get('rank', 0), 'Символ': a_.get('symbol', ''),
                    'comb %': float(a_.get('combined_momentum') or 0),
                    '12M лаг %': float(a_.get('momentum_12m') or 0),
                    '12M абс %': _abs, 'SMA10>30': _sma,
                    'Вход': (_abs > 0 and _sma),
                    'В портфеле': a_.get('symbol') in _held})
    _df = pd.DataFrame(_rr)
    _c1, _c2, _c3 = st.columns(3)
    _c1.metric('Кандидатов', len(_df))
    _c2.metric('Условий входа выполнено', int(_df['Вход'].sum()))
    _c3.metric('Отсеяно по SMA', int((~_df['SMA10>30']).sum()))
    st.caption('Фильтр отбора: 12M лаговый ≥ 5%. Вход: абсолютный 12M > 0 И SMA10 > SMA30. '
               'Разница между этими условиями и есть причина, по почему из 15 кандидатов '
               'в портфель попали только 2.')
    st.dataframe(_df, use_container_width=True,
                 column_config={'comb %': st.column_config.NumberColumn(format='%+.1f'),
                                '12M лаг %': st.column_config.NumberColumn(format='%+.1f'),
                                '12M абс %': st.column_config.NumberColumn(format='%+.1f'),
                                'SMA10>30': st.column_config.CheckboxColumn(),
                                'Вход': st.column_config.CheckboxColumn(),
                                'В портфеле': st.column_config.CheckboxColumn()})

st.subheader('🧾 Последние сигналы — почему бот так решил')
_hist = state.get('signal_history') or []
if not _hist:
    st.info('История сигналов пуста.')
else:
    def _sig_msk(v):
        try:
            dt = datetime.fromisoformat(str(v).replace('Z', '+00:00'))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(MSK).strftime('%d.%m %H:%M')
        except Exception:
            return str(v)[:16]
    _sr = []
    for s_ in _hist[-15:][::-1]:
        _pp = s_.get('profit_percent')
        _sr.append({'Время МСК': _sig_msk(s_.get('timestamp')),
                    'Действие': s_.get('action', ''), 'Символ': s_.get('symbol', ''),
                    'Цена': float(s_.get('price') or 0),
                    'P&L %': (float(_pp) if _pp is not None else None),
                    'Причина': s_.get('reason', '')})
    st.dataframe(pd.DataFrame(_sr), use_container_width=True,
                 column_config={'Цена': st.column_config.NumberColumn(format='%.6g'),
                                'P&L %': st.column_config.NumberColumn(format='%+.2f')})
    st.caption('Время переведено из naive-UTC (сервер Etc/UTC) в МСК явно. '
               'Причины пишет сам бот: Entry Criteria Met / Exit: AbsMom or Death Cross / Rotation.')

st.subheader('🚫 Чёрный список')
st.warning('Не подключён. В коде momentumbot_crypto нет чтения чёрного списка — '
           'это правка логики отбора (фаза 2). Поле ввода намеренно не показано, '
           'чтобы не создавать ложное впечатление исключённой монеты.')

with st.expander('Аудит стратегии (по коду на 09.12.2026)'):
    st.json({
        'вселенная': 'CoinGecko top-100 → доступность на Bybit → turnover24h >= 100000 USDT',
        'мин_история': '366 суточных баров',
        'фильтр': 'momentum_12m (ЛАГОВЫЙ) >= 5.0%',
        'вход': 'absolute_momentum > 0 И SMA10 > SMA30',
        'выход': 'absolute_momentum < 0 ИЛИ SMA10 < SMA30',
        'стоп_лосс': 'ОТСУТСТВУЕТ',
        'minHold': 'ОТСУТСТВУЕТ',
        'comb': '0.40*m12 + 0.35*m6 + 0.25*m1 — все ЛАГОВЫЕ',
        'бенчмарк': 'BTC вычисляется, но в фильтрах НЕ используется',
        'макс_позиций': 30,
        'расписание': '11:05 и 19:05 МСК (корректно через pytz)',
        'известные_баги': ['кэши не истекают (.seconds вместо total_seconds)',
                           'cleanup_cache не чистит',
                           'hour==11 на UTC-сервере — полный отчёт не шлётся',
                           'время в сигналах UTC подписано MSK',
                           'позиция без данных держится молча',
                           'rotation: del без add, нет exit_price'],
        'сделано_в_фазе_1': ['systemd momentumbot-crypto.service',
                             'SMTP-репортёр 11:45/19:45 МСК',
                             'алерт каждые 2 ч круглосуточно',
                             'TG-GUARD: 34 с → 0.055 с на сообщение']
    })
