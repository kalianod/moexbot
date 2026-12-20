#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
backtest_fiz_ticks.py  [NEW 2026-12-21]

Тест контрарианской идеи на любом контракте с ПРАВИЛЬНЫМИ единицами.
Тейк и издержки задаются в ШАГАХ ЦЕНЫ, а не в единицах цены: у Si шаг 1.0,
у CR шаг 0.001, и «тейк 300» означает для них совершенно разное. При стоимости
шага 1 ₽ перевод в шаги делает суммы сопоставимыми между инструментами.

Спецификация берётся с ISS; если контракт снят с торгов, используется аналог
живой серии с явной пометкой, что это допущение.

Базы сигнала: валовое openings и нетто по открытым (среднее только по
положительным дням). Роли юрлиц: без них и вето. Выбор по train, проверка
на test, интервалы с поправкой Бонферрони. Аддитивно, существующее не меняется.
"""
from __future__ import annotations
import argparse
from pathlib import Path
import numpy as np
import pandas as pd
import requests
import urllib3

from backtest_fiz_fade_tp import load, session_table, simulate
from backtest_fiz_net_basis import add_bases
from backtest_yur_variants import session_map, yur_sessions
from backtest_fiz_netpos_veto import run as vrun

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
BASE_DIR = Path(__file__).resolve().parent
ANALOG = {'CRZ6': 'CRH7', 'CRU6': 'CRH7', 'SiZ6': 'SiH7', 'SiU6': 'SiH7',
          'MXZ6': 'MXH7', 'BRF7': 'BRG7'}


def spec(sym):
    for cand, tag in ((sym, 'факт'), (ANALOG.get(sym, ''), 'аналог')):
        if not cand:
            continue
        try:
            j = requests.get(
                f'https://iss.moex.com/iss/engines/futures/markets/forts/securities/{cand}.json',
                params={'iss.meta': 'off', 'iss.only': 'securities'}, verify=False, timeout=25
            ).json()['securities']
            if not j['data']:
                continue
            r = dict(zip(j['columns'], j['data'][0]))
            return {'src': cand, 'tag': tag, 'minstep': float(r['MINSTEP']),
                    'stepprice': float(r['STEPPRICE']), 'lot': r.get('LOTVOLUME'),
                    'go': r.get('INITIALMARGIN'), 'fee': r.get('BUYSELLFEE'),
                    'prev': r.get('PREVPRICE'), 'exp': r.get('LASTTRADEDATE')}
        except Exception:
            continue
    return None


def boot_ci(v, alpha, B=3000, seed=7):
    if len(v) < 3:
        return (float('nan'), float('nan'))
    rng = np.random.default_rng(seed)
    bs = rng.choice(np.asarray(v, float), size=(B, len(v)), replace=True).mean(axis=1)
    return tuple(np.percentile(bs, [100 * alpha / 2, 100 * (1 - alpha / 2)]))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbol', default='CRZ6')
    ap.add_argument('--tp-ticks', default='100,200,300,400,600')
    ap.add_argument('--cost-ticks', type=float, default=3.0)
    ap.add_argument('--mult', type=float, default=1.2)
    ap.add_argument('--mults', default='',
                    help='сетка множителей порога; пусто = только --mult')
    ap.add_argument('--tp-frac', default='',
                    help='тейк в долях медианного размаха сессии, через запятую')
    ap.add_argument('--window', type=int, default=3)
    ap.add_argument('--warm', type=int, default=5)
    ap.add_argument('--ymults', default='0,1.5,2.0')
    ap.add_argument('--train', type=float, default=0.6)
    ap.add_argument('--csv', default=None)
    a = ap.parse_args()

    sp = spec(a.symbol)
    if sp is None:
        print('спецификация недоступна ни по контракту, ни по аналогу'); return 1
    ms, spx = sp['minstep'], sp['stepprice']
    print(f"=== {a.symbol}: спецификация по {sp['src']} ({sp['tag']}) ===")
    print(f"шаг {ms}, стоимость шага {spx} ₽, лот {sp['lot']}, ГО {sp['go']}, "
          f"сбор {sp['fee']} ₽, экспирация {sp['exp']}, цена {sp['prev']}")
    if sp['tag'] == 'аналог':
        print('ВНИМАНИЕ: контракт снят с торгов, шаг взят по живой серии — это допущение')

    m = load(a.symbol)
    if m.empty:
        print('нет данных в БД'); return 1
    st = add_bases(m, session_table(m))
    ys = yur_sessions(a.symbol, session_map(a.symbol))
    cut = int(len(st) * a.train)
    print(f'\nбаров {len(m)}, сессий {len(st)}, чистых суток юрлиц '
          f'{sum(1 for s in st["sess"] if s in ys.index)}')
    print(f'окно {st["sess"].iloc[0]} .. {st["sess"].iloc[-1]}, '
          f'цена {st["close"].iloc[0]:.4f} -> {st["close"].iloc[-1]:.4f} '
          f'({100*(st["close"].iloc[-1]/st["close"].iloc[0]-1):+.1f}%)')
    rng = (st['close'].max() - st['close'].min())
    print(f'уровни счетов: buy+ среднее {st["buy_plus"].mean():.0f}, '
          f'sell+ {st["sell_plus"].mean():.0f}')
    print(f'нетто по положительным: buy {st.loc[st["buy_net"]>0,"buy_net"].mean():.1f}, '
          f'sell {st.loc[st["sell_net"]>0,"sell_net"].mean():.1f}')
    hi, lo = m['high'].to_numpy(float), m['low'].to_numpy(float)
    print(f'медианный размах бара: {(np.median(hi-lo)/ms):.1f} шагов')
    # [NEW own-scale] масштаб хода самого инструмента: тейк в рублях не переносится
    # между контрактами, потому что досягаемость зависит от волатильности
    sr = m.groupby('sess', sort=True).apply(
        lambda g: float(g['high'].max() - g['low'].min()), include_groups=False)
    med_sr = float(sr.median())
    print(f'медианный размах сессии: {med_sr/ms:.1f} шагов = {med_sr/ms*spx:.0f} ₽ '
          f'= {100*med_sr/float(st["close"].median()):.2f}% цены')
    print(f'размах сессии: мин {sr.min()/ms:.0f} шагов, макс {sr.max()/ms:.0f} шагов')
    print(f'граница train/test: {st["sess"].iloc[cut]}')

    # [NEW own-scale] тейк либо в шагах, либо в долях размаха сессии
    if a.tp_frac.strip():
        fracs = [float(x) for x in a.tp_frac.split(',')]
        tps = [round(f * med_sr / ms, 1) for f in fracs]
        print(f'\nтейк в долях размаха сессии: {fracs}')
        print(f'-> в шагах: {tps}')
    else:
        fracs = None
        tps = [float(x) for x in a.tp_ticks.split(',')]
        print(f'\nтейк в шагах: {tps} -> в цене {[round(t*ms,6) for t in tps]}')
    mults = [float(x) for x in a.mults.split(',')] if a.mults.strip() else [a.mult]
    print(f'множители порога: {mults}')
    yms = [float(x) for x in a.ymults.split(',')]
    plans = [('валовое', 'gross', 'none', 0.0), ('нетто по откр.', 'net', 'none', 0.0)]
    plans += [('нетто + вето', 'net', 'veto', ym) for ym in yms if ym > 0]
    nconf = len(tps) * len(plans) * len(mults)
    alpha = 0.05 / nconf
    print(f'издержки {a.cost_ticks:g} шагов = {a.cost_ticks*spx:.2f} ₽ '
          f'(сбор круг ~{2*float(sp["fee"] or 0):.2f} ₽)')
    print(f'конфигураций {nconf}, альфа Бонферрони {alpha:.5f}\n')

    rows = []
    for tp_t in tps:
      for mult in mults:
        tp_px, cost_px = tp_t * ms, a.cost_ticks * ms
        for lab, basis, role, ym in plans:
            if basis == 'gross':
                fr = []
                for col, d in (('buy_plus', 'short'), ('sell_plus', 'long')):
                    t = simulate(m, st, col, d, tp_px, 0, a.window, mult, a.warm, False, cost_px)
                    if len(t):
                        t = t.copy()
                        t['si'] = t['sess'].map({s: i for i, s in enumerate(st['sess'])})
                        fr.append(t)
                d = pd.concat(fr, ignore_index=True) if fr else pd.DataFrame()
            else:
                d = vrun(m, st, ys, tp_px, a.window, a.warm, cost_px, role, ym, 'cnt')
            if d.empty:
                continue
            v = d['pnl'].to_numpy(float) / ms * spx      # в рублях
            tr = d[d['si'] < cut]['pnl'].to_numpy(float) / ms * spx
            te = d[d['si'] >= cut]['pnl'].to_numpy(float) / ms * spx
            lo_c, hi_c = boot_ci(v, alpha)
            rows.append({'база': lab, 'роль': role, 'множ': mult, 'порог_ю': ym,
                         'тейк_шагов': tp_t,
                         'доля_размаха': round(tp_t * ms / med_sr, 2),
                         'сделок': len(d), 'тейк_%': round(100*(d['reason']=='take').mean(), 1),
                         'итог_руб': round(v.sum()), 'на_сделку_руб': round(v.mean(), 1),
                         'train': round(tr.mean(), 1) if len(tr) else None,
                         'test': round(te.mean(), 1) if len(te) else None, 'test_n': len(te),
                         'CI_низ': round(lo_c, 1), 'CI_верх': round(hi_c, 1),
                         'худшая_руб': round(v.min()),
                         'значимо': 'да' if lo_c > 0 or hi_c < 0 else 'нет'})
    g = pd.DataFrame(rows)
    if g.empty:
        print('сделок нет'); return 1
    print('=== РЕЗУЛЬТАТЫ В РУБЛЯХ НА ОДИН КОНТРАКТ ===')
    print(g.to_string(index=False))
    print(f'\nзначимых с поправкой: {int((g["значимо"]=="да").sum())} из {len(g)}')
    print('\n=== СРЕДНЕЕ ПО БАЗАМ ===')
    print(g.groupby('база')[['на_сделку_руб', 'сделок', 'тейк_%']].mean().round(1).to_string())
    print('\n=== СРЕДНЕЕ ПО МНОЖИТЕЛЮ ПОРОГА ===')
    print(g.groupby('множ')[['на_сделку_руб', 'сделок', 'тейк_%']].mean().round(1).to_string())
    print('\n=== СРЕДНЕЕ ПО ДОЛЕ РАЗМАХА ===')
    print(g.groupby('доля_размаха')[['на_сделку_руб', 'сделок', 'тейк_%']].mean().round(1).to_string())
    s = g.dropna(subset=['train'])
    if not s.empty:
        print('\n=== ЛУЧШЕЕ ПО TRAIN -> ПРОВЕРКА НА TEST ===')
        print(s.loc[s['train'].idxmax()].to_string())
    out = BASE_DIR / (a.csv or f'fiz_ticks_{a.symbol}.csv')
    g.to_csv(out, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {out}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
