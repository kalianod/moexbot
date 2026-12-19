import re
from pathlib import Path
import py_compile

g = Path('plot_app_page.py'); s = g.read_text(encoding='utf-8')
if '--symbols' not in s:
    a = "ap.add_argument('--out', default=None)"
    assert a in s, 'нет --out'
    s = s.replace(a, a + "\nap.add_argument('--symbols', nargs='+', default=None)", 1)
o = "for sym in SYMS:"
assert s.count(o) == 1, 'цикл SYMS не найден uniquely'
s = s.replace(o, "if getattr(A, 'symbols', None):\n    SYMS = list(A.symbols)\n"
                 "RT = 'Trubin · весь срок контракта · ' + ' / '.join(SYMS)\n"
                 "RH = ' и '.join(SYMS) + ' · весь срок контракта · диапазон и таймфрейм выбираются вручную'\n"
                 + o, 1)
g.write_text(s, encoding='utf-8'); py_compile.compile(str(g), doraise=True); print('gen OK')

q = Path('pages/📈_Trubin_November.py'); t = q.read_text(encoding='utf-8')
if '_available_syms' not in t:
    fn = ('@st.cache_data(ttl=300, show_spinner=False)\n'
          'def _available_syms():\n'
          '    con = sqlite3.connect(DB_PATH)\n'
          '    try:\n'
          "        rows = [r[0] for r in con.execute(\"SELECT DISTINCT symbol FROM candles_cache WHERE period='5min'\")]\n"
          '    finally:\n'
          '        con.close()\n'
          "    pref = ['SiH7', 'CRH7', 'SiZ6', 'CRZ6']\n"
          '    out = [x for x in pref if x in rows] + sorted(x for x in rows if x not in pref)\n'
          "    return out or ['SiZ6']\n\n\n")
    a = '@st.cache_data(ttl=60, show_spinner=False)\ndef bounds('
    assert a in t
    t = t.replace(a, fn + a, 1)
for a, b in [('def bounds():', "def bounds(_sym=''):"),
             ('def version(d0, d1):', "def version(d0, d1, _sym=''):"),
             ('def window_bars(d0, d1):', "def window_bars(d0, d1, _sym=''):"),
             ('def layers():', "def layers(_sym=''):")]:
    if a in t: t = t.replace(a, b, 1)
a = 'LO, HI = bounds()'
assert a in t, 'нет LO, HI'
t = t.replace(a, "st.sidebar.markdown('### 📈 Trubin November')\n"
                 "_pick = st.sidebar.selectbox('Инструмент', _available_syms(), index=0, key='tn_sym')\n"
                 'SYMS = (_pick,)\n'
                 'LO, HI = bounds(SYMS[0])', 1)
t = t.replace("    st.markdown('### 📈 Trubin November')\n", '', 1)
t = t.replace('ver = version(s0, s1)', 'ver = version(s0, s1, SYMS[0])', 1)
t = t.replace('window_bars(s0, s1)', 'window_bars(s0, s1, SYMS[0])')
t = t.replace('L = layers()', 'L = layers(SYMS[0])', 1)
t = t.replace("k = hashlib.md5(f'{d0}|{d1}|{ver}|{gmv}'.encode()).hexdigest()[:10]",
              "k = hashlib.md5(f'{SYMS[0]}|{d0}|{d1}|{ver}|{gmv}'.encode()).hexdigest()[:10]", 1)
t = t.replace("return CACHE / f'trubin_{d0}_{d1}_{k}.html'",
              "return CACHE / f'trubin_{SYMS[0]}_{d0}_{d1}_{k}.html'", 1)
t = t.replace("'--out', str(path.relative_to(ROOT))]",
              "'--out', str(path.relative_to(ROOT)), '--symbols', SYMS[0]]", 1)
q.write_text(t, encoding='utf-8'); py_compile.compile(str(q), doraise=True); print('page OK')
