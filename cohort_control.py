import sqlite3
import numpy as np, pandas as pd
con = sqlite3.connect('file:futoi.db?mode=ro', uri=True)
BAND_BP, ADV_BP, Q, TAIL = 25.0, 50.0, 0.75, 3
rng = np.random.default_rng(11)
syms = [r[0] for r in con.execute("SELECT symbol FROM candles_cache WHERE period='5min' GROUP BY symbol HAVING COUNT(*)>=5000 ORDER BY symbol")]
rows = []
for SYM in syms:
    cd = pd.read_sql_query("SELECT begin,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin", con, params=[SYM])
    fz = pd.read_sql_query("SELECT systime,tradedate,pos_long_num,pos_short_num FROM futoi_data WHERE symbol=? AND clgroup='FIZ' ORDER BY systime", con, params=[SYM])
    if fz.empty: continue
    fz['bar'] = pd.to_datetime(fz['systime']).dt.floor('5min')
    cd['ts'] = pd.to_datetime(cd['begin'])
    df = cd.merge(fz.groupby('bar').last(), left_on='ts', right_index=True, how='inner').reset_index(drop=True)
    n = len(df)
    if n < 1500: continue
    days = sorted(df['tradedate'].unique()); bps = int(np.median(df.groupby('tradedate').size())); H = 2*bps
    cut = days[-TAIL] if len(days) > TAIL else days[-1]
    dv = df['tradedate'].values
    cl = df['close'].values; hi = df['high'].values; lo = df['low'].values
    step = float(np.median(cl))*BAND_BP/10000.0
    band = np.floor(cl/step).astype(int)
    uniq, inv = np.unique(band, return_inverse=True)
    groups = [np.flatnonzero(inv == b) for b in range(len(uniq))]
    elig = np.array([i for i in range(n-H) if dv[i] < cut])
    drift = {}
    for side in ('LONG','SHORT'):
        sgn = -1.0 if side == 'LONG' else 1.0
        drift[side] = float(np.mean(sgn*(cl[elig+H]-cl[elig])/cl[elig]*1e4))
    for side, col in (('LONG','pos_long_num'), ('SHORT','pos_short_num')):
        inc = df.groupby('tradedate')[col].diff().clip(lower=0).fillna(0).values
        num = df[col].values.astype(float)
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
        thr = float(np.quantile(pos, Q)); med = float(np.median(pos))
        def pick(cand):
            out = []; last = -10**9
            for i in sorted(cand):
                if i-last >= bps: out.append(i); last = i
            return out
        cl_idx = pick([i for i in elig if acc[i] >= thr and inc[i] > 0 and np.isfinite(ent[i])])
        pool = np.array([i for i in elig if acc[i] <= med])
        if len(pool) == 0 or len(cl_idx) == 0: continue
        ctl_cand = rng.choice(pool, size=min(len(cl_idx)*3, len(pool)), replace=False)
        ct_idx = pick(ctl_cand)[:len(cl_idx)]
        sgn = -1.0 if side == 'LONG' else 1.0
        def metrics(idxs, use_ent):
            for i in idxs:
                e = ent[i] if use_ent else cl[i]
                if not np.isfinite(e): continue
                k = slice(i+1, i+1+H)
                adv = (e-lo[k].min())/e*1e4 if side=='LONG' else (hi[k].max()-e)/e*1e4
                mfe = sgn*(lo[k].min()-cl[i])/cl[i]*1e4 if side=='LONG' else (hi[k].max()-cl[i])/cl[i]*1e4
                end = sgn*(cl[i+H]-cl[i])/cl[i]*1e4
                touch = (hi[k] >= e) if side=='LONG' else (lo[k] <= e)
                cross = (lo[k] <= e*(1-ADV_BP/1e4)) if side=='LONG' else (hi[k] >= e*(1+ADV_BP/1e4))
                be = False; rb = np.nan
                if adv >= ADV_BP:
                    fa = int(np.argmax(cross)); aft = np.flatnonzero(touch[fa:])
                    if aft.size:
                        be = True; tk = fa+int(aft[0])+1; rb = (num[i]-num[i+tk])/max(acc[i],1)
                rows.append(dict(sym=SYM, day=dv[i], side=side, grp='cluster' if use_ent else 'control',
                                 adv=adv, mfe=mfe, be=be, rel_be=rb, end_adj=end-drift[side]))
        metrics(cl_idx, True)
        metrics(ct_idx, False)
r = pd.DataFrame(rows)
if r.empty:
    print('NO ROWS')
    raise SystemExit
for side in ('LONG','SHORT'):
    for metric in ('mfe','end_adj','be'):
        a = r[(r.side==side)&(r.grp=='cluster')]; b = r[(r.side==side)&(r.grp=='control')]
        if metric == 'mfe':
            va = (a.mfe>=50).astype(float).values; vb = (b.mfe>=50).astype(float).values; lab='MFE>=50bp share'
        elif metric == 'be':
            va = a[a.adv>=ADV_BP].be.astype(float).values; vb = b[b.adv>=ADV_BP].be.astype(float).values; lab='BE-return share'
        else:
            va = a.end_adj.values; vb = b.end_adj.values; lab='drift-adj edge bp'
        if len(va)<20 or len(vb)<20: continue
        d = va.mean()-vb.mean(); boots=[]
        for _ in range(2000):
            boots.append(rng.choice(va,len(va),True).mean()-rng.choice(vb,len(vb),True).mean())
        lo,hi_ = np.percentile(boots,[2.5,97.5])
        print(f'{side:5s} {lab:20s} cluster={va.mean():+.3f} control={vb.mean():+.3f} diff={d:+.3f} CI=[{lo:+.3f},{hi_:+.3f}] n={len(va)}/{len(vb)}')
    a = r[(r.side==side)&(r.grp=='cluster')&(r.adv>=ADV_BP)]
    print(f'      release_at_BE med={a.rel_be.median():.2f} n={a.be.sum()}')
