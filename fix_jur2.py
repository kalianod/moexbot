from pathlib import Path
import py_compile
p = Path('cohort_jur.py'); s = p.read_text(encoding='utf-8')
a = "        num = df[col].values.astype(float)"
if 'ynum =' not in s:
    s = s.replace(a, a + "\n        ynum = df[jcol].values.astype(float)", 1)
old = "rows.append(dict(side=side, jur=bool(J[i] > 0), mfe50=float(mfe >= 50), end=end, adv=adv, rel_be=rb))"
new = ("rows.append(dict(side=side, j=float(J[i]), "
       "jnet=float(ynum[i]-ynum[i-bps]) if i >= bps else np.nan, "
       "mfe50=float(mfe >= 50), end=end, adv=adv, rel_be=rb))")
if old in s:
    s = s.replace(old, new, 1)
tail = '''r = pd.DataFrame(rows)
if r.empty:
    print('NO ROWS'); raise SystemExit
for side in ('LONG', 'SHORT'):
    d = r[r.side == side]
    if len(d) < 60:
        print(side, 'too few', len(d)); continue
    splits = [('J top-half', d, d.j >= d.j.median()),
              ('Jnet>0', d[d.jnet.notna()], d[d.jnet.notna()].jnet > 0)]
    for lab, dd, mask in splits:
        a, b = dd[mask], dd[~mask]
        if len(a) < 25 or len(b) < 25:
            print(side, lab, 'split too small', len(a), len(b)); continue
        for m, va, vb in (('MFE>=50bp', a.mfe50.values, b.mfe50.values),
                          ('drift-adj edge bp', a.end.values, b.end.values)):
            diff = va.mean() - vb.mean(); boots = []
            for _ in range(2000):
                boots.append(rng.choice(va, len(va), True).mean() - rng.choice(vb, len(vb), True).mean())
            lo, hi_ = np.percentile(boots, [2.5, 97.5])
            print(f'{side:5s} {lab:10s} {m:18s} hi={va.mean():+.3f} lo={vb.mean():+.3f} '
                  f'diff={diff:+.3f} CI=[{lo:+.3f},{hi_:+.3f}] n={len(va)}/{len(vb)}')
        print(f'      release_at_BE med: hi={a.rel_be.median():.2f} lo={b.rel_be.median():.2f}')
'''
i = s.index('r = pd.DataFrame(rows)')
s = s[:i] + tail
p.write_text(s, encoding='utf-8')
py_compile.compile(str(p), doraise=True)
print('FIXED OK')
