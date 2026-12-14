# -*- coding: utf-8 -*-
"""📈 Trubin November — генерация ПО ВЫБРАННОМУ ДИАПАЗОНУ.
Выбор дат в сайдбаре → plot_app_page.py --from/--to/--out строит HTML только для этого окна.
Кэш на диске: ключ = диапазон + версия данных (max свечи / max bar_ts). Новые свечи → новый ключ.
Внутренний график, его вкладки, панели и контролы не изменены."""
import datetime as dt
import hashlib
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import streamlit as st

try:
    from streamlit_autorefresh import st_autorefresh
except Exception:
    st_autorefresh = None

st.set_page_config(page_title="Trubin November", page_icon="📈", layout="wide")

ROOT = Path(__file__).resolve().parent.parent
CACHE = ROOT / 'cache_trubin'
CACHE.mkdir(exist_ok=True)
FALLBACK = ROOT / 'trubin_app_page.html'
GEN = ROOT / 'plot_app_page.py'
DB_PATH = '/home/kalian/moexbot/futoi.db'
PY = sys.executable
KEEP = 12
SYMS = ('SiZ6', 'CRZ6')


@st.cache_data(ttl=60, show_spinner=False)
def bounds():
    con = sqlite3.connect(DB_PATH)
    try:
        c = con.cursor()
        lo = c.execute("SELECT MIN(begin) FROM candles_cache WHERE period='5min' AND symbol IN (?,?)", SYMS).fetchone()[0]
        hi = c.execute("SELECT MAX(begin) FROM candles_cache WHERE period='5min' AND symbol IN (?,?)", SYMS).fetchone()[0]
        return dt.date.fromisoformat(lo[:10]), dt.date.fromisoformat(hi[:10])
    finally:
        con.close()


@st.cache_data(ttl=60, show_spinner=False)
def version(d0, d1):
    # версия данных ВНУТРИ окна: старые окна не пересобираются из-за новых свечей сегодня
    con = sqlite3.connect(DB_PATH)
    try:
        c = con.cursor()
        cx = c.execute("SELECT MAX(begin) FROM candles_cache WHERE period='5min' AND symbol IN (?,?) "
                       "AND begin>=? AND begin<=?", (*SYMS, d0, d1 + ' 23:59:59')).fetchone()[0] or ''
        bx = c.execute("SELECT MAX(bar_ts) FROM trubin_bars WHERE symbol IN (?,?) "
                       "AND bar_ts>=? AND bar_ts<=?", (*SYMS, d0, d1 + ' 23:59:59')).fetchone()[0] or ''
        return cx + '|' + bx
    finally:
        con.close()


@st.cache_data(ttl=60, show_spinner=False)
def window_bars(d0, d1):
    con = sqlite3.connect(DB_PATH)
    try:
        return con.cursor().execute(
            "SELECT COUNT(*) FROM candles_cache WHERE period='5min' AND symbol IN (?,?) "
            "AND begin>=? AND begin<=?", (*SYMS, d0, d1 + ' 23:59:59')).fetchone()[0]
    finally:
        con.close()


@st.cache_data(ttl=60, show_spinner=False)
def layers():
    con = sqlite3.connect(DB_PATH)
    try:
        c = con.cursor()
        out = {}
        for s in SYMS:
            out[s] = {
                'candles': c.execute("SELECT MAX(begin) FROM candles_cache WHERE symbol=? AND period='5min'", (s,)).fetchone()[0],
                'bars': c.execute("SELECT MAX(bar_ts) FROM trubin_bars WHERE symbol=?", (s,)).fetchone()[0],
                'marks': c.execute("SELECT MAX(bar_ts) FROM trubin_whale_flow WHERE symbol=?", (s,)).fetchone()[0],
            }
        return out
    finally:
        con.close()


def cache_path(d0, d1, ver):
    # [FIX] mtime генератора в ключе: правки шаблона сразу инвалидируют кэш окон
    gmv = str(int(GEN.stat().st_mtime))
    k = hashlib.md5(f'{d0}|{d1}|{ver}|{gmv}'.encode()).hexdigest()[:10]
    return CACHE / f'trubin_{d0}_{d1}_{k}.html'


def prune():
    fs = sorted(CACHE.glob('trubin_*.html'), key=lambda p: p.stat().st_mtime, reverse=True)
    for p in fs[KEEP:]:
        p.unlink(missing_ok=True)


_PRESERVE_JS = """
<script>
(function(){
  var K='trubin_page_state_v2';
  function el(i){return document.getElementById(i);}
  function save(){try{
    var o={tf:(el('tf')||{}).value||'auto'};
    var t=document.querySelector('.tab.on'); if(t&&t.dataset)o.sym=t.dataset.s||'';
    localStorage.setItem(K,JSON.stringify(o));}catch(e){}}
  function restore(){try{
    var raw=localStorage.getItem(K); if(!raw)return; var o=JSON.parse(raw);
    if(o.sym){var t=document.querySelector('.tab[data-s="'+o.sym+'"]');
      if(t&&!t.classList.contains('on'))t.click();}
    setTimeout(function(){var e=el('tf');
      if(e&&o.tf&&e.value!==o.tf){e.value=o.tf;e.dispatchEvent(new Event('change',{bubbles:true}));}},150);
  }catch(e){}}
  document.addEventListener('change',function(){setTimeout(save,60);},true);
  document.addEventListener('click',function(ev){
    var t=ev.target&&ev.target.closest?ev.target.closest('.tab'):null; if(t)setTimeout(save,150);},true);
  setTimeout(restore,450);
})();
</script>
"""

LO, HI = bounds()
today = dt.date.today()

with st.sidebar:
    st.markdown('### 📈 Trubin November')
    preset = st.selectbox('Диапазон данных', ['7 дней', '30 дней', '90 дней', 'Весь срок', 'Свой'], key='tn_preset')
    if st.session_state.get('tn_prev') != preset:
        if preset == '7 дней':
            st.session_state.tn_d0, st.session_state.tn_d1 = max(LO, today - dt.timedelta(days=6)), today
        elif preset == '30 дней':
            st.session_state.tn_d0, st.session_state.tn_d1 = max(LO, today - dt.timedelta(days=29)), today
        elif preset == '90 дней':
            st.session_state.tn_d0, st.session_state.tn_d1 = max(LO, today - dt.timedelta(days=89)), today
        elif preset == 'Весь срок':
            st.session_state.tn_d0, st.session_state.tn_d1 = LO, HI
        st.session_state.tn_prev = preset
    if 'tn_d0' not in st.session_state:
        st.session_state.tn_d0, st.session_state.tn_d1 = max(LO, today - dt.timedelta(days=6)), today
    d0 = st.date_input('С', key='tn_d0', min_value=LO, max_value=HI)
    d1 = st.date_input('По', key='tn_d1', min_value=LO, max_value=HI)
    st.caption('Даты задают, что генерируется из БД. Внутренние даты графика zoomят внутри окна.')
    auto = st.checkbox('Автообновление', value=True, key='tn_auto')
    iv = st.slider('Интервал, с', 30, 900, 300, 30, key='tn_iv')
    height = st.slider('Высота графика, px', 900, 2600, 1700, 50, key='tn_h')
    show_status = st.checkbox('Панель свежести', value=True, key='tn_status')
    preserve = st.checkbox('Сохранять вкладку/ТФ', value=True, key='tn_pres')
    if st.button('🔄 Обновить сейчас', use_container_width=True):
        st.cache_data.clear(); st.rerun()
    rebuild = st.button('🏗 Пересобрать диапазон', use_container_width=True)
    if st.button('🧹 Очистить кэш окон', use_container_width=True):
        for p in CACHE.glob('trubin_*.html'):
            p.unlink(missing_ok=True)
        st.rerun()

if auto and st_autorefresh is not None:
    st_autorefresh(interval=iv * 1000, key='trubin-november-autorefresh')

if d0 > d1:
    st.error('Дата «С» позже даты «По».')
    st.stop()

s0, s1 = d0.isoformat(), d1.isoformat()
ver = version(s0, s1)
path = cache_path(s0, s1, ver)
if rebuild:
    path.unlink(missing_ok=True)

gen_sec = None
if not path.exists():
    with st.spinner(f'Генерация диапазона {s0} … {s1} из БД…'):
        t0 = time.time()
        r = subprocess.run([PY, str(GEN), '--from', s0, '--to', s1, '--out', str(path.relative_to(ROOT))],
                           cwd=str(ROOT), capture_output=True, text=True, timeout=900)
        gen_sec = time.time() - t0
        if r.returncode != 0 or not path.exists():
            st.error('Генерация диапазона не удалась')
            st.code(((r.stderr or '') + (r.stdout or ''))[-1500:])
        else:
            prune()

use = path if path.exists() else FALLBACK
if not use.exists():
    st.error('Нет данных для отображения. Проверьте диапазон и наличие свечей в БД.')
    st.stop()
if use is FALLBACK:
    st.warning('Показан общий файл trubin_app_page.html — окно не сгенерировано.', icon='⚠️')

st.markdown(f'#### 📈 {s0} → {s1}')
c1, c2, c3, c4 = st.columns(4)
c1.metric('Баров в окне', f'{window_bars(s0, s1):,}'.replace(',', ' '))
c2.metric('Размер окна', f'{use.stat().st_size/1048576:.2f} МБ')
c3.metric('Генерация', f'{gen_sec:.1f} с' if gen_sec else 'из кэша')
c4.metric('Окон в кэше', len(list(CACHE.glob('trubin_*.html'))))

if show_status:
    L = layers()
    k1, k2, k3, k4 = st.columns(4)
    k1.metric('Свечи SiZ6', (L['SiZ6']['candles'] or '—')[5:16])
    k2.metric('bars SiZ6', (L['SiZ6']['bars'] or '—')[5:16])
    k3.metric('Метки SiZ6', (L['SiZ6']['marks'] or '—')[5:16])
    k4.metric('Собрано', dt.datetime.fromtimestamp(use.stat().st_mtime).strftime('%d.%m %H:%M'))
    lag = [f'{s}: bars до {L[s]["bars"][:16]}, свечи до {L[s]["candles"][:16]}'
           for s in SYMS if L[s]['candles'] and L[s]['bars'] and L[s]['bars'][:16] < L[s]['candles'][:16]]
    if lag:
        st.warning('Отставание разметки (cron досчитает): ' + ' · '.join(lag), icon='⚠️')

html = use.read_text(encoding='utf-8')
if preserve:
    html = html.replace('</body>', _PRESERVE_JS + '</body>') if '</body>' in html else html + _PRESERVE_JS
st.components.v1.html(html, height=height, scrolling=True)
