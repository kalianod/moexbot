import glob, re, sqlite3, subprocess, sys
from pathlib import Path
import py_compile

cand = [p for p in glob.glob('pages/*Trubin_November.py') if '.bak' not in p]
print('PAGE FILE:', cand)
P = Path(cand[0]); t = P.read_text(encoding='utf-8')
print('size:', len(t))
for k in ["PH =", "IN ({PH})", "'--symbols', SYMS[0]]", "tn_sym",
          "min(dt.date.today(), HI)", "components.v1.html", "srcdoc", "IN (?,?)"]:
    print('  has', repr(k), ':', k in t)
try:
    py_compile.compile(str(P), doraise=True); print('COMPILE OK')
except Exception as e:
    print('COMPILE FAIL:', e)

r = subprocess.run([sys.executable, '-c',
    "import runpy,sys;runpy.run_path(sys.argv[1],run_name='__main__');print('RUN OK')", str(P)],
    capture_output=True, text=True)
print('PAGE rc=', r.returncode, '| out:', (r.stdout or '').strip()[-200:])
if r.returncode:
    print('TRACEBACK:', (r.stderr or '').strip()[-1200:])

c = sqlite3.connect('file:futoi.db?mode=ro', uri=True).cursor()
for s in ('SiH7', 'CRH7', 'SiZ6', 'CRZ6'):
    print('DB', s, c.execute("SELECT COUNT(*),MIN(begin),MAX(begin) FROM candles_cache "
                             "WHERE symbol=? AND period='5min'", (s,)).fetchone())

fs = sorted(Path('cache_trubin').glob('trubin_*.html'), key=lambda p: p.stat().st_mtime, reverse=True)
print('cache files:', len(fs))
if fs:
    h = fs[0].read_text(encoding='utf-8')
    print('newest:', fs[0].name, round(len(h.encode()) / 1024), 'KB')
    print('chart div:', 'id="chart"' in h, '| bars:', h.count('"t":'), '| fizbtn:', 'fizbtn' in h)
    print('plotly src:', re.findall(r'src="([^"]*plotly[^"]*)"', h)[:2])
    print('placeholders left:', [x for x in ('__DATA__', '__RT__', '__RH__') if x in h])
