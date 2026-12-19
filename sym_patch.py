import re, sqlite3
from pathlib import Path
import py_compile
c = sqlite3.connect('file:futoi.db?mode=ro', uri=True).cursor()
print('symbols:', [r[0] for r in c.execute("SELECT DISTINCT symbol FROM candles_cache WHERE period='5min' ORDER BY symbol")])
g = Path('plot_app_page.py'); s = g.read_text(encoding='utf-8')
if '--symbols' not in s:
    s = re.sub(r"(?m)^ap\.add_argument\('--out'.*$",
               lambda m: m.group(0) + "\nap.add_argument('--symbols', nargs='+', default=None)", s, count=1)
if 'getattr(A' not in s:
    ov = ("if getattr(A, 'symbols', None):\n    SYMS = list(A.symbols)\n"
          "RT = 'Trubin · ' + ' / '.join(SYMS)\n"
          "RH = ' и '.join(SYMS) + ' · диапазон и таймфрейм выбираются вручную'\n")
    s = re.sub(r'(?m)^for sym in SYMS:', ov + 'for sym in SYMS:', s, count=1)
g.write_text(s, encoding='utf-8'); py_compile.compile(str(g), doraise=True); print('gen OK')
q = Path('pages/📈_Trubin_November.py'); t = q.read_text(encoding='utf-8')
if '_available_syms' not in t:
    fn = ("@st.cache_data(ttl=300, show_spinner=False)\n"
          "def _available_syms():\n"
          "    con = sqlite3.connect(DB_PATH)\n"
          "    try:\n"
          "        rows = [r[0] for r in con.execute(\"SELECT DISTINCT symbol FROM candles_cache WHERE period='5min'\")]\n"
          "    finally:\n"
          "        con.close()\n"
          "    pref = ['SiH7','CRH7','SiZ6','CRZ6']\n"
          "    return [x for x in pref if x in rows] + sorted(x for x in rows if x not in pref) or ['SiZ6']\n\n\n")
    t = t.replace('@st.cache_data(ttl=60, show_spinner=False)\ndef bounds(',
                  fn + '@st.cache_data(ttl=60, show_spinner=False)\ndef bounds(', 1)
if 'tn_sym' not in t:
    pick = ("st.sidebar.markdown('### 📈 Trubin November')\n"
            "_pick = st.sidebar.selectbox('Инструмент', _available_syms(), index=0, key='tn_sym')\n"
            "if st.session_state.get('tn_sym_prev') != _pick:\n"
            "    st.cache_data.clear(); st.session_state.tn_sym_prev = _pick\n"
            "SYMS = (_pick,)\n")
    t = t.replace('LO, HI = bounds()', pick + 'LO, HI = bounds()', 1)
    t = t.replace("    st.markdown('### 📈 Trubin November')\n", '', 1)
t = t.replace("f'{d0}|{d1}|{ver}|{gmv}'", "f'{SYMS[0]}|{d0}|{d1}|{ver}|{gmv}'")
t = t.replace("f'trubin_{d0}_{d1}_{k}.html'", "f'trubin_{SYMS[0]}_{d0}_{d1}_{k}.html'")
t = t.replace("'--out', str(path.relative_to(ROOT))]", "'--out', str(path.relative_to(ROOT)), '--symbols', SYMS[0]]")
if 'today = min(dt.date.today(), HI)' not in t:
    t = t.replace('today = dt.date.today()', 'today = min(dt.date.today(), HI)', 1)
q.write_text(t, encoding='utf-8'); py_compile.compile(str(q), doraise=True); print('page OK')
