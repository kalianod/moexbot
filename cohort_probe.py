import sqlite3
import numpy as np, pandas as pd
con = sqlite3.connect('file:futoi.db?mode=ro', uri=True)
SYM, BAND_BP, ADV_BP, Q = 'SiZ6', 25.0, 50.0, 0.90
cd = pd.read_sql_query("SELECT begin,high,low,close FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin", con, params=[SYM])
fz = pd.read_sql_query("SELECT systime,tradedate,pos_long_num,pos_short_num FROM futoi_data WHERE symbol=? AND clgroup='FIZ' ORDER BY systime", con, params=[SYM])
fz['bar'] = pd.to_datetime(fz['systime']).dt.floor('5min')
last = fz.groupby('bar').last()
cd['ts'] = pd.to_datetime(cd['begin'])
df = cd.merge(last, left_on='ts', right_index=True, how='inner').reset_index(drop=True)
n = len(df); bps = int(np.median(df.groupby('tradedate').size())); H = 2 * bps
cl = df['close'].values; hi = df['high'].values; lo = df['low'].values
step = float(np.median(cl)) * BAND_BP / 10000.0
band = np.floor(cl / step).astype(int)
print('bars', n, '| sessions', df['tradedate'].nunique(), '| bars/session', bps, '| H(2d)', H, '| band', round(step, 1))
for side, col in (('LONG', 'pos_long_num'), ('SHORT', 'pos_short_num')):
    inc = df.groupby('tradedate')[col].diff().clip(lower=0).fillna(0).values
    num = df[col].values.astype(float)
    acc = np.zeros(n); ent = np.full(n, np.nan)
    for i in range(n):
        j = max(0, i - bps)
        sel = np.flatnonzero(band[j:i+1] == band[i]) + j
        w = inc[sel]
        acc[i] = w.sum()
        if w.sum() > 0: ent[i] = float((cl[sel] * w).sum() / w.sum())
    pos = acc[acc > 0]
    thr = float(np.quantile(pos, Q)) if pos.size else 0.0
    ev = []; last_i = -10**9
    for i in range(n - H):
        if acc[i] >= thr and inc[i] > 0 and i - last_i >= bps:
            ev.append(i); last_i = i
    mae, be, tbe, rel_be, rel_h, edge = [], [], [], [], [], []
    for i in ev:
        e = ent[i]; s = acc[i]; k = slice(i+1, i+1+H)
        if not np.isfinite(e): continue
        adv = (e - lo[k].min()) / e * 1e4 if side == 'LONG' else (hi[k].max() - e) / e * 1e4
        mae.append(adv)
        touch = (hi[k] >= e) if side == 'LONG' else (lo[k] <= e)
        crossed = (lo[k] <= e * (1 - ADV_BP/1e4)) if side == 'LONG' else (hi[k] >= e * (1 + ADV_BP/1e4))
        ok = False; tk = np.nan
        if adv >= ADV_BP:
            first_adv = int(np.argmax(crossed))
            after = np.flatnonzero(touch[first_adv:])
            if after.size:
                ok = True; tk = first_adv + int(after[0]) + 1
        be.append(ok)
        if ok:
            tbe.append(tk)
            rel_be.append((num[i] - num[i+tk]) / s)
            edge.append(((cl[i] - cl[i+tk]) if side == 'LONG' else (cl[i+tk] - cl[i])) / cl[i] * 1e4)
        rel_h.append((num[i] - num[i+H]) / s)
    mae = np.array(mae); be = np.array(be, dtype=bool)
    print(f'{side}: clusters={len(ev)} thr={thr:.0f} acc | MAE>= {ADV_BP:.0f}bp: {(mae>=ADV_BP).mean():.2f} '
          f'| return-to-entry within 2d (of those): {be[mae>=ADV_BP].mean() if (mae>=ADV_BP).any() else float("nan"):.2f} '
          f'| median MAE={np.median(mae):.0f}bp')
    if tbe:
        print(f'   bars-to-breakeven med={np.median(tbe):.0f} | release_at_BE med={np.median(rel_be):.2f} '
              f'| release_at_2d med={np.median(rel_h):.2f} | move_from_detect_to_BE med={np.median(edge):+.0f}bp')
    else:
        print('   no breakeven returns observed')
