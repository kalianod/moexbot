#!/usr/bin/env python3
"""Страница дашборда moexmomentumbot_sectors.
Только чтение: logs/bot_state_moex.json + moexmomentumbot_sectors_history.db.
Модуль бота НЕ импортируется. Цены — из последнего снапшота; кнопка тянет живые.
"""
import os, json, sqlite3
from datetime import datetime, timezone, timedelta
import pandas as pd
import streamlit as st

BASE = '/home/kalian/moexbot'
STATE = os.path.join(BASE, 'logs', 'bot_state_moex.json')
DB = os.path.join(BASE, 'moexmomentumbot_sectors_history.db')
MSK = timezone(timedelta(hours=3))
CAPITAL = float(os.getenv('PORTFOLIO_CAPITAL', '100000'))
SLOTS = int(os.getenv('PORTFOLIO_SLOTS', '30'))

st.set_page_config(page_title='moexmomentumbot_sectors', layout='wide')
st.title('📈 moexmomentumbot_sectors — портфель')

def read_state():
    if not os.path.exists(STATE): return {}
    try:
        with open(STATE, encoding='utf-8') as f:
            t = f.read().strip()
        return json.loads(t) if t else {}
    except Exception as e:
        st.error(f'Состояние не читается: {e}'); return {}

def read_snapshots():
    if not os.path.exists(DB): return None, None
    try:
        con = sqlite3.connect(f'file:{DB}?mode=ro', uri=True)
        hist = pd.read_sql_query("SELECT ts, msk_date, n_pos, avg_pnl FROM snapshots ORDER BY id", con)
        last = con.execute("SELECT rows_json, ts FROM snapshots ORDER BY id DESC LIMIT 1").fetchone()
        prev = con.execute("SELECT rows_json FROM snapshots ORDER BY id DESC LIMIT 1 OFFSET 1").fetchone()
        con.close()
        return hist, (json.loads(last[0]), last[1], json.loads(prev[0]) if prev else [])
    except Exception as e:
        st.warning(f'БД снапшотов недоступна: {e}'); return None, None

state = read_state()
hist, snap = read_snapshots()
rows, snap_ts, prev_rows = snap if snap else ([], None, [])

if not rows:
    live = []
    for sym, d in (state.get('current_portfolio') or {}).items():
        if d.get('status') != 'IN': continue
        ep = float(d.get('entry_price') or 0)
        live.append(dict(symbol=sym, name=d.get('name', sym), sector=d.get('sector', '—'),
                         entry_price=ep, price=ep, pnl_pct=0.0, qty=0, notional=0.0,
                         stop=float(d.get('stop_loss') or 0), days=None))
    rows = live
    if rows: st.info('Снапшотов ещё нет — показаны цены входа, P&L не рассчитан.')

st.caption(f"Состояние бота обновлено: {state.get('last_update', '—')} | "
           f"последний снапшот: {snap_ts or '—'} | сейчас: {datetime.now(MSK):%d.%m.%Y %H:%M} МСК")

if not rows:
    st.warning('Активных позиций нет. Бот ещё не торговал или состояние пустое.')
else:
    df = pd.DataFrame(rows)
    if st.button('🔄 Обновить цены с биржи'):
        import requests, urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        s = requests.Session(); s.verify = False
        newp = {}
        for sym in df['symbol']:
            try:
                j = s.get(f'https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities/{sym}.json',
                          params={'iss.meta': 'off'}, timeout=15).json()
                md = j.get('marketdata', {}); cols = md.get('columns', [])
                for r in md.get('data', []):
                    d = dict(zip(cols, r))
                    v = d.get('LAST') or d.get('LCURRENTPRICE')
                    if v and float(v) > 0: newp[sym] = float(v); break
            except Exception:
                pass
        if newp:
            df['price'] = df.apply(lambda r: newp.get(r['symbol'], r['price']), axis=1)
            df['pnl_pct'] = (df['price'] / df['entry_price'] - 1) * 100
            df['qty'] = (CAPITAL / SLOTS / df['price']).astype(int)
            df['notional'] = df['qty'] * df['price']
            st.success(f'Обновлено цен: {len(newp)}')

    c1, c2, c3, c4 = st.columns(4)
    c1.metric('Позиций', len(df))
    c2.metric('Средняя P&L', f"{df['pnl_pct'].mean():+.2f}%")
    c3.metric('В бумагах, ₽', f"{df['notional'].sum():,.0f}".replace(',', ' '))
    c4.metric('Слотов занято', f"{len(df)}/{SLOTS}")
    st.caption(f'Размеры расчётные: капитал {CAPITAL:,.0f} ₽ / {SLOTS} слотов. '
               f'Бот объёмов не хранит.'.replace(',', ' '))

    if prev_rows:
        cur = set(df['symbol']); old = {r['symbol'] for r in prev_rows}
        ent, exi = sorted(cur - old), sorted(old - cur)
        if ent: st.success('Новые в составе: ' + ', '.join(ent))
        if exi: st.error('Ушли из состава: ' + ', '.join(exi))
        if not ent and not exi: st.info('Изменений состава с прошлого среза нет')

    show = df[['symbol', 'sector', 'entry_price', 'price', 'pnl_pct', 'days', 'qty', 'notional', 'stop']]
    show.columns = ['Тикер', 'Сектор', 'Вход', 'Цена', 'P&L %', 'Дней', 'Шт', '₽', 'Стоп']
    st.dataframe(show.sort_values('P&L %', ascending=False), use_container_width=True,
                 column_config={'P&L %': st.column_config.NumberColumn(format='%+.2f'),
                                'Вход': st.column_config.NumberColumn(format='%.2f'),
                                'Цена': st.column_config.NumberColumn(format='%.2f'),
                                '₽': st.column_config.NumberColumn(format='%.0f')})

    st.subheader('По секторам')
    g = df.groupby('sector').agg(позиций=('symbol', 'count'),
                                 средняя_PnL=('pnl_pct', 'mean'),
                                 сумма_RUB=('notional', 'sum')).sort_values('средняя_PnL', ascending=False)
    st.dataframe(g, use_container_width=True)

if hist is not None and len(hist):
    st.subheader('История срезов')
    h = hist.copy()
    st.line_chart(h.set_index('ts')[['avg_pnl', 'n_pos']])
    st.dataframe(hist.tail(20), use_container_width=True)
else:
    st.info('Истории срезов пока нет — появится после первой отправки отчёта.')

rp = state.get('risk_params') or {}
with st.expander('Параметры стратегии'):
    st.json({'risk_params': rp,
             'min_hold_days': os.getenv('MIN_HOLD_DAYS', '5'),
             'sectors_config': os.getenv('SECTORS_CONFIG_FILE', 'sectors_config.json'),
             'allowed_echelons': os.getenv('ALLOWED_ECHELONS', '1,2'),
             'version': state.get('version', '—')})

# ---------- Чёрный список событийных бумаг ----------
st.subheader('🚫 Чёрный список событийных бумаг')
st.caption('Стратегия не читает новости. Список ведёт человек; бот читает его каждый цикл '
           'без перезапуска. Тикеры из списка не попадают в кандидаты.')
BL = os.path.join(BASE, 'moexmomentumbot_sectors_blacklist.json')

def _load_bl():
    try:
        with open(BL, encoding='utf-8') as f: return json.load(f)
    except Exception: return {'tickers': [], 'reasons': {}}

def _save_bl(d):
    d['updated'] = datetime.now(MSK).isoformat(timespec='seconds')
    with open(BL, 'w', encoding='utf-8') as f: json.dump(d, f, ensure_ascii=False, indent=2)

_bl = _load_bl()
_env_bl = [t.strip().upper() for t in os.getenv('EXCLUDE_TICKERS', '').split(',') if t.strip()]

with st.form('bl_add', clear_on_submit=True):
    c1, c2 = st.columns([1, 2])
    new_t = c1.text_input('Тикер', placeholder='LSRG')
    new_r = c2.text_input('Причина', placeholder='делистинг, выкуп ниже рынка')
    if st.form_submit_button('➕ Добавить в список'):
        t = (new_t or '').strip().upper()
        if not t:
            st.warning('Введите тикер')
        elif t in _bl.get('tickers', []):
            st.info(f'{t} уже в списке')
        else:
            _bl.setdefault('tickers', []).append(t)
            _bl.setdefault('reasons', {})[t] = new_r.strip() or 'без пояснения'
            _save_bl(_bl)
            st.success(f'{t} добавлен. Применится в следующем цикле бота.')
            st.rerun()

if _bl.get('tickers'):
    for t in sorted(_bl['tickers']):
        c1, c2, c3 = st.columns([1, 3, 1])
        c1.markdown(f'**{t}**')
        c2.write(_bl.get('reasons', {}).get(t, '—'))
        if c3.button('Убрать', key=f'rm_{t}'):
            _bl['tickers'] = [x for x in _bl['tickers'] if x != t]
            _bl.get('reasons', {}).pop(t, None)
            _save_bl(_bl)
            st.success(f'{t} убран из списка')
            st.rerun()
else:
    st.info('Список пуст')
if _env_bl:
    st.caption(f'Дополнительно из EXCLUDE_TICKERS в окружении: {", ".join(_env_bl)} '
               f'(правится только в юните, из дашборда не убирается)')
st.caption(f"Файл: {BL} | обновлён: {_bl.get('updated', '—')}")

# ---------- Экспозиция по дням (бэктест 2026) ----------
st.subheader('📊 Экспозиция по дням — как бумаги перетекают друг в друга')
st.caption('Это БЭКТЕСТ окна 2026-01-05 … 2026-11-05 на данных из БД, не живой портфель. '
           'Кэш снизу серым — в бою его нужно держать в денежном рынке; '
           'в расчёте на него начислялась ставка. Наведение показывает состав на день, '
           'клик по легенде выключает сегмент.')
import sys as _sys
if BASE not in _sys.path:
    _sys.path.insert(0, BASE)
try:
    import composition_chart as CC
    _c1, _c2 = st.columns([1, 1])
    _n = _c1.slider('Сколько бумаг показывать отдельно', 5, 30, 16,
                    help='остальные складываются в «прочие акции»')
    _only = _c2.checkbox('Только акции (без кэша, масштаб до 100%)')
    _fig, _top, _mean = CC.build(_n)
    if _only:
        _fig.data = tuple(t for t in _fig.data if t.name != 'КЭШ (денежный рынок)')
        _fig.update_layout(title=f'Только акции, топ-{_n} (нормировано до 100%)')
    st.plotly_chart(_fig, use_container_width=True)
    st.caption('Топ по среднему весу: ' + ', '.join(f'{s} {_mean[s]:.1f}%' for s in _top))
except FileNotFoundError:
    st.info('Нет composition_2026_full.csv. Сгенерируйте: '
            '`./venv/bin/python composition_2026.py`')
except Exception as e:
    st.warning(f'График недоступен: {type(e).__name__}: {e}')
