#!/usr/bin/env python3
"""[NEW seq-grid] События юрлиц, максимум 1 позиция, сетка тейк/стоп.

Режимы: against — против стороны юрлиц, follow — за стороной, short — всегда шорт.
Вход по закрытию бара события, выход по тейку/стопу или таймауту через window сессий.
При касании тейка и стопа в одном баре считаем стоп (консервативно, как на странице).
"""
import sys
import numpy as np, pandas as pd
from backtest_fiz_fade_tp import load, session_table
from backtest_yur_variants import whale_events
from backtest_fiz_ticks import spec


def run_seq(m, st, ev, tp, sl, window, cost, mode):
    h = m['high'].to_numpy(float); l = m['low'].to_numpy(float); c = m['close'].to_numpy(float)
    sess = m['sess'].to_numpy()
    idx_last = {s: g.index[-1] for s, g in m.groupby('sess', sort=True)}
    names = list(st['sess']); pos = {s: k for k, s in enumerate(names)}
    bt = m['dt']; rows = []; busy = -1
    for _, r in ev.iterrows():
        i = int(bt.searchsorted(r['bar_ts']))
        if i >= len(m) or i <= busy:
            continue
        k = pos[sess[i]]
        en = idx_last[names[min(k + window, len(names) - 1)]]
        if en <= i:
            continue
        side = r['side']
        d = ('short' if side == 'yur_long' else 'long') if mode == 'against' else \
            (('long' if side == 'yur_long' else 'short') if mode == 'follow' else 'short')
        entry = c[i]; px = c[en]; reason = 'timeout'; jx = en
        for j in range(i + 1, en + 1):
            fav = entry - l[j] if d == 'short' else h[j] - entry
            adv = h[j] - entry if d == 'short' else entry - l[j]
            th = fav >= tp; sh = sl > 0 and adv >= sl
            if sh:
                px = entry + sl if d == 'short' else entry - sl
                reason = 'stop'; jx = j; break
            if th:
                px = entry - tp if d == 'short' else entry + tp
                reason = 'take'; jx = j; break
        pnl = ((entry - px) if d == 'short' else (px - entry)) - cost
        rows.append({'si': k, 'sess': sess[i], 'dir': d, 'pnl': pnl, 'reason': reason})
        busy = jx
    return pd.DataFrame(rows)


def main():
    tps = [150, 250, 350, 450, 600]
    sls = [0, 250, 425, 600, 900]
    for sym in ('SiZ6', 'SiU6', 'CRZ6'):
        sp = spec(sym); ms, spx = sp['minstep'], sp['stepprice']
        m = load(sym); st = session_table(m)
        ev = pd.concat([whale_events(sym, s) for s in ('yur_short', 'yur_long')],
                       ignore_index=True).sort_values('bar_ts')
        cut = int(len(st) * 0.6); cost = 3 * ms
        print(f'\n{"="*78}\n{sym}: шаг {ms}, событий {len(ev)}, сессий {len(st), } граница {cut}\n{"="*78}')
        print(f'{"тейк":>6}{"стоп":>6}{"сделок":>8}{"на_сделку":>11}{"итог":>10}{"цель%":>7}{"худшая":>9}{"train":>9}{"test":>9}')
        for tp_s in tps:
            for sl_s in sls:
                d = run_seq(m, st, ev, tp_s * ms, sl_s * ms, 3, cost, 'against')
                if d.empty:
                    print(f'{tp_s:6d}{sl_s:6d}{"0":>8}'); continue
                v = d['pnl'].to_numpy(float) / ms * spx
                tr = v[d['si'].to_numpy() < cut]; te = v[d['si'].to_numpy() >= cut]
                print(f'{tp_s:6d}{sl_s:6d}{len(d):8d}{v.mean():11.1f}{v.sum():10.0f}'
                      f'{100*(d["reason"]=="take").mean():7.1f}{v.min():9.0f}'
                      f'{(tr.mean() if len(tr) else float("nan")):9.1f}'
                      f'{(te.mean() if len(te) else float("nan")):9.1f}')
        print(f'\n  --- три режима при тейк 350 / стоп 425 ---')
        for mode, lab in (('against', 'против юриков'), ('follow', 'за юриками'), ('short', 'всегда шорт')):
            d = run_seq(m, st, ev, 350 * ms, 425 * ms, 3, cost, mode)
            if d.empty:
                print(f'  {lab:16s} пусто'); continue
            v = d['pnl'].to_numpy(float) / ms * spx
            tr = v[d['si'].to_numpy() < cut]; te = v[d['si'].to_numpy() >= cut]
            print(f'  {lab:16s} {len(d):4d} сделок {v.mean():8.1f} ₽/сделку итог {v.sum():8.0f} '
                  f'train {(tr.mean() if len(tr) else float("nan")):7.1f} test {(te.mean() if len(te) else float("nan")):7.1f}')


if __name__ == '__main__':
    main()
