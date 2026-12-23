import subprocess, sys
from pathlib import Path
import py_compile

P = Path('pages/_Trubin_November.py')
t = P.read_text(encoding='utf-8')
Path('pages/�_Trubin_November.py.bak_fix').write_text(t, encoding='utf-8')

if '_available_syms()' in t and 'def _available_syms' not in t:
    fn = ("@st.cache_data(ttl=300, show_spinner=False)\n"
          "def _available_syms():\n"
          "    con = sqlite3.connect(DB_PATH)\n"
          "    try:\n"
          "        rows = [r[0] for r in con.execute(\"SELECT DISTINCT symbol FROM candles_cache WHERE period='5min'\")]\n"
          "    finally:\n"
          "        con.close()\n"
          "    pref = ['SiH7','CRH7','SiZ6','CRZ6']\n"
          "    return [x for x in pref if x in rows] + sorted(x for x in rows if x not in pref) or ['SiZ6']\n\n\n")
    t = t.replace('@st.cache_data(ttl=60, show_spinner=False)\ndef bounds(', fn + '@st.cache_data(ttl=60, show_spinner=False)\ndef bounds(', 1)
if '_pick' in t and 'SYMS = (_pick,)' not in t:
    t = t.replace('LO, HI = bounds()', 'SYMS = (_pick,)\nLO, HI = bounds()', 1)
if 'PH =' not in t:
    t = t.replace('LO, HI = bounds()', "PH = ','.join('?' * len(SYMS))\nLO, HI = bounds()", 1)
t = t.replace('IN (?,?)', 'IN ({PH})')
L = t.split('\n')
for i, l in enumerate(L):
    if '{PH}' in l and 'f"' not in l and '"' in l:
        L[i] = l.replace('"', 'f"', 1)
t = '\n'.join(L)
if "f'{SYMS[0]}|" not in t:
    t = t.replace("hashlib.md5(f'", "hashlib.md5(f'{SYMS[0]}|", 1)
if "f'trubin_{SYMS[0]}_" not in t:
    t = t.replace("f'trubin_{d0}", "f'trubin_{SYMS[0]}_{d0}", 1)
if "'--symbols', SYMS[0]]" not in t:
    t = t.replace("'--out', str(path.relative_to(ROOT))]", "'--out', str(path.relative_to(ROOT)), '--symbols', SYMS[0]]", 1)
if 'today = min(dt.date.today(), HI)' not in t:
    t = t.replace('today = dt.date.today()', 'today = min(dt.date.today(), HI)', 1)
if '�зажимаем сохранённые даты' not in t:
    b = "    d0 = st.date_input('С', key='tn_d0', min_value=LO, max_value=HI)"
    if b in t:
        t = t.replace(b, "    # зажимаем сохранённые даты в диапазон данных\n"
                         "    for _k in ('tn_d0', 'tn_d1'):\n"
                         "        _v = st.session_state.get(_k)\n"
                         "        if isinstance(_v, dt.date):\n"
                         "            st.session_state[_k] = min(max(_v, LO), HI)\n" + b, 1)
P.write_text(t, encoding='utf-8')
py_compile.compile(str(P), doraise=True)
print('PATCH OK | IN({PH}):', t.count('IN ({PH})'), '| PH:', 'PH =' in t, '| symbols:', "'--symbols', SYMS[0]]" in t)

for f in Path('cache_trubin').glob('trubin_2026*.html'):
    f.unlink()
print('старые окна кэша удалены')

r = subprocess.run([sys.executable, '-c',
    "import runpy;runpy.run_path('pages/_Trubin_November.py',run_name='__main__');print('RUN OK')"],
    capture_output=True, text=True)
print('PAGE rc=', r.returncode, '|', (r.stdout or '').strip()[-200:])
if r.returncode:
    print('TRACEBACK:', (r.stderr or '').strip()[-1000:])

g = subprocess.run([sys.executable, 'plot_app_page.py', '--from', '2026-12-09', '--to', '2026-12-19',
                    '--symbols', 'SiH7', '--out', 'cache_trubin/probe.html'], capture_output=True, text=True)
print('GEN rc=', g.returncode, '|', (g.stdout or '').strip()[-200:])
if g.returncode:
    print('GEN ERR:', (g.stderr or '').strip()[-400:])
p = Path('cache_trubin/probe.html')
if p.exists():
    s = p.read_text(encoding='utf-8')
    print('HTML �КБ:', round(len(s.encode())/1024), '| chart div:', 'id="chart"' in s,
          '| Plotly:', 'Plotly.react' in s, '| баров:', s.count('"t":'))
    p.unlink()
