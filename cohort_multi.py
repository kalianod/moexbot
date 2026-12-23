import sqlite3
import numpy as np, pandas as pd
con = sqlite3.connect('file:futoi.db?mode=ro', uri=True)
BAND_BP, ADV_BP, Q, TAIL = 25.0, 50.0, 0.75, 3
syms = [r[0] for r in con.execute("SELECT symbol FROM candles_cache WHERE period='5min' GROUP BY symbol HAVING COUNT(*)>=5000 ORDER BY symbol")]
print('symbols:', syms)
res = {'LONG': [], 'SHORT': []}
for SYM in syms:
    cd = pd.read_sql_query("SELECT begin,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin", con, params=[SYM])
    fz = pd.read_sql_query("SELECT systime,tradedate,pos_long_num,pos_short_num FROM futoi_data WHERE symbol=? AND clgroup='FIZ' ORDER BY systime", con, params=[SYM])
    if fz.empty: continue
    fz['bar'] = pd.to_datetime(fz['systime']).dt.floor('5min')
    cd['ts'] = pd.to_datetime(cd['begin'])
    df = cd.merge(fz.groupby('bar').last(), left_on='ts', right_index=True, how='inner').reset_index(drop=True)
    n = len(df)
    if n < 1500: continue
    days = sorted(df['tradedate'].unique()); bps = int(np.median(df.groupby('tradedate').size())); H = 2 * bps
    cut_day = days[-TAIL] if len(days) > TAIL else days[-1]
    cl = df['close'].values; hi = df['high'].values; lo = df['low'].values
    step = float(np.median(cl)) * BAND_BP / 10000.0
    band = np.floor(cl / step).astype(int)
    uniq, inv = np.unique(band, return_inverse=True)
    groups = [(np.flatnonzero(inv == b)) for b in range(len(uniq))]
    for side, col in (('LONG', 'pos_long_num'), ('SHORT', 'pos_short_num')):
        inc = df.groupby('tradedate')[col].diff().clip(lower=0).fillna(0).values
        num = df[col].values.astype(float)
        acc = np.zeros(n); ent = np.full(n, np.nan)
        for idx in groups:
            cs = np.concatenate([[0.0], np.cumsum(inc[idx])])
            for k, i in enumerate(idx):
                j = int(np.searchsorted(idx, i - bps, side='left'))
                acc[i] = cs[k+1] - cs[j]
                if acc[i] > 0:
                    w = inc[idx[j:k+1]]
                    ent[i] = float((cl[idx[j:k+1]] * w).sum() / acc[i])
        pos = acc[acc > 0]
        if pos.size < 50: continue
        thr = float(np.quantile(pos, Q))
        last_i = -10**9
        for i in range(n - H):
            if df['tradedate'].values[i] >= cut_day: continue
            if acc[i] < thr or inc[i] <= 0 or i - last_i < bps or not np.isfinite(ent[i]): continue
            last_i = i
            e = ent[i]; s = acc[i]; k = slice(i+1, i+1+H)
            adv = (e - lo[k].min())/e*1e4 if side == 'LONG' else (hi[k].max() - e)/e*1e4
            mfe = (cl[i] - lo[k].min())/cl[i]*1e4 if side == 'LONG' else (hi[k].max() - cl[i])/cl[i]*1e4
            end = (cl[i] - cl[i+H])/cl[i]*1e4 if side == 'LONG' else (cl[i+H] - cl[i])/cl[i]*1e4
            touch = (hi[k] >= e) if side == 'LONG' else (lo[k] <= e)
            cross = (lo[k] <= e*(1-ADV_BP/1e4)) if side == 'LONG' else (hi[k] >= e*(1+ADV_BP/1e4))
            tk = np.nan
            if adv >= ADV_BP:
                fa = int(np.argmax(cross)); aft = np.flatnonzero(touch[fa:])
                if aft.size: tk = fa + int(aft[0]) + 1
            res[side].append(dict(sym=SYM, day=str(df['tradedate'].values[i]), adv=adv, mfe=mfe, end=end,
                                  be=np.isfinite(tk), rel_be=(num[i]-num[i+int(tk)])/s if np.isfinite(tk) else np.nan,
                                  rel_h=(num[i]-num[i+H])/s))
for side in ('LONG', 'SHORT'):
    r = pd.DataFrame(res[side])
    if r.empty: print(side, 'no clusters'); continue
    a = r[r.adv >= ADV_BP]
    print(f'{side}: clusters={len(r)} | per sym={r.groupby("sym").size().to_dict()}')
    print(f'   adverse>= {ADV_BP:.0f}bp: {len(a)/len(r):.2f} | BE-return of those: {a.be.mean():.2f} '
          f'| MAE med={r.adv.median():.0f}bp | MFE med={r.mfe.median():.0f}bp | MFE>=50bp: {(r.mfe>=50).mean():.2f}')
    print(f'   release_at_BE med={a.rel_be.median():.2f} | release_2d med={r.rel_h.median():.2f} '
          f'| edge_detect->BE med={((a[a.be].end*0)+0).sum():.0f} | edge_2d med={r.end.median():+.0f}bp')
