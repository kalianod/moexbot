from pathlib import Path
import py_compile
p = Path('refresh_trubin_page.py'); s = p.read_text(encoding='utf-8')
a = "ap.add_argument('--window', type=int, default=7"
if '--symbols' not in s:
    i = s.index(a); j = s.index('\n', i)
    s = s[:j] + "\nap.add_argument('--symbols', nargs='+', default=None)" + s[j:]
a = 'A = ap.parse_args()'
if 'PH =' not in s:
    add = (a + "\nif A.symbols:\n    SYMBOLS = tuple(A.symbols)\n"
           "PH = ','.join('?' * len(SYMBOLS))\n"
           "_TAG = ('_' + '_'.join(SYMBOLS)) if A.symbols else ''\n"
           "LOCK = ROOT / ('.trubin_refresh' + _TAG + '.lock')\n"
           "STATE = ROOT / ('.trubin_refresh_state' + _TAG + '.json')")
    s = s.replace(a, add, 1)
s = s.replace('IN (?,?)', 'IN ({PH})')
L = s.split('\n')
for i, l in enumerate(L):
    if '{PH}' in l and 'f"' not in l and '"' in l:
        L[i] = l.replace('"', 'f"', 1)
s = '\n'.join(L)
s = s.replace("cmd = [PY, str(ROOT / script), '--from', day, '--to', day]",
              "cmd = [PY, str(ROOT / script), '--from', day, '--to', day, '--symbols', *SYMBOLS]")
p.write_text(s, encoding='utf-8'); py_compile.compile(str(p), doraise=True); print('PIPE_OK')
