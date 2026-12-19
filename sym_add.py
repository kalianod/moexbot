import re
from pathlib import Path
import py_compile
g = Path('plot_app_page.py'); s = g.read_text(encoding='utf-8')
if '--symbols' not in s:
    s = re.sub(r"(?m)^ap\.add_argument\('--out'.*$",
        lambda m: m.group(0) + "\nap.add_argument('--symbols', nargs='+', default=None)", s, count=1)
if "getattr(A, 'symbols'" not in s:
    ov = ("if getattr(A, 'symbols', None):\n    SYMS = list(A.symbols)\n"
          "RT = 'Trubin · ' + ' / '.join(SYMS)\n"
          "RH = ' и '.join(SYMS) + ' · диапазон и таймфрейм выбираются вручную'\n")
    s = re.sub(r"(?m)^for sym in SYMS:", ov + "for sym in SYMS:", s, count=1)
g.write_text(s, encoding='utf-8'); py_compile.compile(str(g), doraise=True); print('GEN_OK')
q = Path('pages/📈_Trubin_November.py'); t = q.read_text(encoding='utf-8')
if 'tn_sym' not in t:
    ins = (
 "_con = sqlite3.connect(DB_PATH); _all = [r[0] for r in _con.execute(\"SELECT DISTINCT symbol FROM candles_cache WHERE period='5min'\")]; _con.close()\n"
 "_pref = ['SiH7', 'CRH7', 'SiZ6', 'CRZ6']\n"
 "_opts = [x for x in _pref if x in _all] + sorted(x for x in _all if x not in _pref)\n"
 "st.sidebar.markdown('### 📈 Trubin November')\n"
 "_pick = st.sidebar.selectbox('Инструмент', _opts or ['SiZ6'], index=0, key='tn_sym')\n"
 "if st.session_state.get('tn_prev') != _pick:\n"
 "    st.cache_data.clear(); st.session_state.tn_prev = _pick\n"
 "SYMS = (_pick,)\n")
    t = t.replace('LO, HI = bounds()', ins + 'LO, HI = bounds()', 1)
    t = t.replace("    st.markdown('### 📈 Trubin November')\n", '', 1)
t = t.replace("f'{d0}|{d1}|{ver}|{gmv}'", "f'{SYMS[0]}|{d0}|{d1}|{ver}|{gmv}'")
t = t.replace("f'trubin_{d0}_{d1}_{k}.html'", "f'trubin_{SYMS[0]}_{d0}_{d1}_{k}.html'")
t = t.replace("'--out', str(path.relative_to(ROOT))]", "'--out', str(path.relative_to(ROOT)), '--symbols', SYMS[0]]")
if 'today = min(dt.date.today(), HI)' not in t:
    t = t.replace('today = dt.date.today()', 'today = min(dt.date.today(), HI)', 1)
q.write_text(t, encoding='utf-8'); py_compile.compile(str(q), doraise=True); print('PAGE_OK')
