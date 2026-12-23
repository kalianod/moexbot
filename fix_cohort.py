from pathlib import Path
p = Path('cohort_control.py'); s = p.read_text(encoding='utf-8')
if 'metrics(cl_idx, True)' not in s:
    s = s.replace('r = pd.DataFrame(rows)',
                  '        metrics(cl_idx, True)\n'
                  '        metrics(ct_idx, False)\n'
                  'r = pd.DataFrame(rows)\n'
                  'if r.empty:\n'
                  "    print('NO ROWS')\n"
                  '    raise SystemExit', 1)
    print('CALLS ADDED')
old = "        ctl_cand = rng.choice([i for i in elig if acc[i] <= med], size=min(len(cl_idx)*3, max(1,len(elig))), replace=False)"
new = ("        pool = np.array([i for i in elig if acc[i] <= med])\n"
       "        if len(pool) == 0 or len(cl_idx) == 0: continue\n"
       "        ctl_cand = rng.choice(pool, size=min(len(cl_idx)*3, len(pool)), replace=False)")
if old in s:
    s = s.replace(old, new, 1); print('POOL GUARD ADDED')
p.write_text(s, encoding='utf-8')
import py_compile; py_compile.compile(str(p), doraise=True)
print('FIXED OK')
