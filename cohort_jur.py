import sqlite3
import numpy as np, pandas as pd
con = sqlite3.connect('file:futoi.db?mode=ro', uri=True)
BAND_BP, ADV_BP, Q, TAIL = 25.0, 50.0, 0.75, 3
rng = np.random.default_rng(23)
syms = [r[0] for r in con.execute("SELECT symbol FROM candles_cache WHERE period='5min' GROUP BY symbol HAVING COUNT(*)>=5000 ORDER BY symbol")]
rows = []
for SYM in syms:
    cd = pd.read_sql_query("SELECT begin,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin", con, params=[SYM])
    def load(g):
        q = pd.read_sql_query("SELECT systime,tradedate,pos_long_num,pos_short_num FROM futoi_data WHERE symbol=? AND clgroup=? ORDER BY systime", con, params=[SYM, g])
        if q.empty: return None
        q['bar'] = pd.to_datetime(q['systime']).dt.floor('5min')
        return q.groupby('bar').last()
    F, Y = load('FIZ'), load('YUR')
    if F is None or Y is None: continue
    cd['ts'] = pd.to_datetime(cd['begin'])
    df = cd.merge(F.add_prefix('f_'), left_on='ts', right_index=True, how='inner')
    df = df.merge(Y.add_prefix('y_'), left_on='ts', right_index=True, how='inner').reset_index(drop=True)
    n = len(df)
    if n < 1500: continue
    sess = df['f_tradedate']; days = sorted(sess.unique())
    bps = int(np.median(df.groupby(sess).size())); H = 2*bps
    cut = days[-TAIL] if len(days) > TAIL else days[-1]
    dv = sess.values
    cl = df['close'].values; hi = df['high'].values; lo = df['low'].values
    step = float(np.median(cl))*BAND_BP/10000.0
    band = np.floor(cl/step).astype(int)
    uniq, inv = np.unique(band, return_inverse=True)
    groups = [np.flatnonzero(inv == b) for b in range(len(uniq))]
    elig = np.array([i for i in range(n-H) if dv[i] < cut])
    for side, col, jcol in (('LONG','f_pos_long_num','y_pos_short_num'), ('SHORT','f_pos_short_num','y_pos_long_num')):
        inc = df.groupby(sess)[col].diff().clip(lower=0).fillna(0).values
        jinc = df.groupby(sess)[jcol].diff().clip(lower=0).fillna(0).values
        J = pd.Series(jinc).groupby(sess).transform(lambda s: s.rolling(bps, min_periods=1).sum()).values
        fin = np.isfinite(J)
        print('J coverage', SYM, side, 'nonnan=%.2f' % fin.mean(),
              'pos=%.2f' % (J[fin] > 0).mean() if fin.any() else 'pos=na')
        num = df[col].values.astype(float)
        ynum = df[jcol].values.astype(float)
        acc = np.zeros(n); ent = np.full(n, np.nan)
        for idx in groups:
            cs = np.concatenate([[0.0], np.cumsum(inc[idx])])
            for k, i in enumerate(idx):
                j = int(np.searchsorted(idx, i-bps, side='left'))
                acc[i] = cs[k+1]-cs[j]
                if acc[i] > 0:
                    w = inc[idx[j:k+1]]; ent[i] = float((cl[idx[j:k+1]]*w).sum()/acc[i])
        pos = acc[acc > 0]
        if pos.size < 50: continue
        thr = float(np.quantile(pos, Q)); sgn = -1.0 if side=='LONG' else 1.0
        drift = float(np.mean(sgn*(cl[elig+H]-cl[elig])/cl[elig]*1e4))
        last = -10**9
        for i in elig:
            if acc[i] < thr or inc[i] <= 0 or i-last < bps or not np.isfinite(ent[i]): continue
            last = i
            e = ent[i]; k = slice(i+1, i+1+H)
            adv = (e-lo[k].min())/e*1e4 if side=='LONG' else (hi[k].max()-e)/e*1e4
            mfe = (cl[i]-lo[k].min())/cl[i]*1e4 if side=='LONG' else (hi[k].max()-cl[i])/cl[i]*1e4
            end = sgn*(cl[i+H]-cl[i])/cl[i]*1e4 - drift
            touch = (hi[k] >= e) if side=='LONG' else (lo[k] <= e)
            cross = (lo[k] <= e*(1-ADV_BP/1e4)) if side=='LONG' else (hi[k] >= e*(1+ADV_BP/1e4))
            rb = np.nan
            if adv >= ADV_BP:
                fa = int(np.argmax(cross)); aft = np.flatnonzero(touch[fa:])
                if aft.size:
                    tk = fa+int(aft[0])+1; rb = (num[i]-num[i+tk])/acc[i]
            rows.append(dict(side=side, j=float(J[i]), jnet=float(ynum[i]-ynum[i-bps]) if i >= bps else np.nan, mfe50=float(mfe >= 50), end=end, adv=adv, rel_be=rb))
r = pd.DataFrame(rows)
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
