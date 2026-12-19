from pathlib import Path
import py_compile
q = Path('pages/📈_Trubin_November.py'); t = q.read_text(encoding='utf-8')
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
q.write_text(t, encoding='utf-8'); py_compile.compile(str(q), doraise=True); print('PAGE_OK')
