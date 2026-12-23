import sqlite3
import numpy as np, pandas as pd
con = sqlite3.connect('file:futoi.db?mode=ro', uri=True)
SYM, W, H, Q = 'SiZ6', 12, 12, 0.8
cd = pd.read_sql_query("SELECT begin,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin", con, params=[SYM])
fz = pd.read_sql_query("SELECT systime,tradedate,pos_long_num,pos_short_num FROM futoi_data "
                       "WHERE symbol=? AND clgroup='FIZ' ORDER BY systime", con, params=[SYM])
fz['bar'] = pd.to_datetime(fz['systime']).dt.floor('5min')
last = fz.groupby('bar').last()
cd['ts'] = pd.to_datetime(cd['begin'])
df = cd.merge(last, left_on='ts', right_index=True, how='inner').reset_index(drop=True)
print('bars matched:', len(df), '| sessions:', df['tradedate'].nunique())
g = df.groupby('tradedate')
for side, col in (('LONG', 'pos_long_num'), ('SHORT', 'pos_short_num')):
    d = g[col].diff()
    A = d.clip(lower=0).groupby(df['tradedate']).transform(lambda s: s.rolling(W, min_periods=W).sum())
    ret = (df['close'].shift(-H) / df['close'] - 1) * 10000
    adverse = ret < 0 if side == 'LONG' else ret > 0
    thr = A.quantile(Q)
    cond = (A >= thr) & (A > 0)
    m = cond & ret.notna()
    base = adverse[ret.notna()].mean()
    p = adverse[m].mean()
    rel = ((df[col] - df[col].shift(-H)) / A)[m & adverse]
    idx = np.flatnonzero(m.values)
    rng = np.random.default_rng(7); lifts = []
    for _ in range(2000):
        st = rng.integers(0, max(1, len(idx) - H))
        take = idx[st:st + H * 20]
        if len(take) < 30: continue
        lifts.append(adverse.values[take].mean() - base)
    lo, hi = np.percentile(lifts, [2.5, 97.5]) if lifts else (float('nan'), float('nan'))
    print(f'{side}: n={int(m.sum())} thr={thr:.0f} base={base:.3f} cond={p:.3f} '
          f'lift={p-base:+.3f} CI95=[{lo:+.3f},{hi:+.3f}] release_mean={rel.mean():.2f} release_med={rel.median():.2f}')
