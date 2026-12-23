from pathlib import Path
import py_compile
p = Path('cohort_jur.py'); s = p.read_text(encoding='utf-8')
if 'min_periods=bps' in s:
    s = s.replace('rolling(bps, min_periods=bps)', 'rolling(bps, min_periods=1)')
    print('WINDOW FIXED')
anchor = "        num = df[col].values.astype(float)"
if 'J coverage' not in s and anchor in s:
    diag = ("        fin = np.isfinite(J)\n"
            "        print('J coverage', SYM, side, 'nonnan=%.2f' % fin.mean(),\n"
            "              'pos=%.2f' % (J[fin] > 0).mean() if fin.any() else 'pos=na')\n")
    s = s.replace(anchor, diag + anchor, 1)
    print('DIAG ADDED')
p.write_text(s, encoding='utf-8')
py_compile.compile(str(p), doraise=True)
print('FIXED OK')
