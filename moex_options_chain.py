#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
moex_options_chain.py — цепочка опционов MOEX с греками. Источник только ISS.

Как берётся (проверено 16.12.2026):
  спот     GET /iss/engines/futures/markets/forts/securities/{fut}.json
             iss.only=securities -> PREVPRICE, SHORTNAME, LASTTRADEDATE
  цепочка  GET /iss/engines/futures/markets/options/securities.json
             iss.meta=off&iss.only=securities,marketdata
           securities: SECID SHORTNAME STRIKE OPTIONTYPE LASTTRADEDATE ASSETCODE
           marketdata: SECID BID OFFER LAST  (дельты там НЕТ)
  отбор    ASSETCODE == базовый актив, SHORTNAME содержит серию (напр. 'Si-3.27'),
           |STRIKE - spot| <= window, min_days <= срок <= max_days

Важно: ISS сортирует по SECID как по строке, поэтому Si100000... идёт раньше
Si83000... — head() без фильтра по страйку показывает глубокие OTM.

Форвард считается из пут-колл паритета F = K + (C_mid - P_mid) и не зависит
от выбора спота. IV и греки — Блэк-76 при r=0 (паритет на данных сходится
без дисконтирования, что соответствует маржируемым опционам MOEX).

Пример:
  python moex_options_chain.py --fut SiH7 --window 2500 --min-days 2 --max-days 12
"""
from __future__ import annotations

import argparse
import math
from datetime import date
from pathlib import Path

import pandas as pd
import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
ISS = 'https://iss.moex.com/iss'
SQ2 = math.sqrt(2.0)


def ncdf(x):
    return 0.5 * (1.0 + math.erf(x / SQ2))


def black76(F, K, T, sig, kind):
    """Цена опциона на фьючерс при r=0. T в годах, sig годовая."""
    if T <= 0 or sig <= 0 or F <= 0 or K <= 0:
        return max(0.0, (F - K) if kind == 'C' else (K - F))
    v = sig * math.sqrt(T)
    d1 = (math.log(F / K) + 0.5 * v * v) / v
    d2 = d1 - v
    if kind == 'C':
        return F * ncdf(d1) - K * ncdf(d2)
    return K * ncdf(-d2) - F * ncdf(-d1)


def greeks(F, K, T, sig, kind):
    if T <= 0 or sig <= 0:
        return (float('nan'),) * 3
    v = sig * math.sqrt(T)
    d1 = (math.log(F / K) + 0.5 * v * v) / v
    delta = ncdf(d1) if kind == 'C' else ncdf(d1) - 1.0
    theta_day = -(F * math.exp(-0.5 * d1 * d1) / math.sqrt(2 * math.pi)
                  * sig / (2 * math.sqrt(T))) / 365.0
    gamma = math.exp(-0.5 * d1 * d1) / (F * v * math.sqrt(2 * math.pi))
    return delta, theta_day, gamma


def implied_vol(price, F, K, T, kind):
    if price <= 0 or T <= 0:
        return float('nan')
    lo, hi = 1e-4, 5.0
    if black76(F, K, T, hi, kind) < price:
        return float('nan')
    for _ in range(80):
        mid = 0.5 * (lo + hi)
        if black76(F, K, T, mid, kind) > price:
            hi = mid
        else:
            lo = mid
    return 0.5 * (lo + hi)


def get_json(url, params):
    r = requests.get(url, params=params, verify=False, timeout=30)
    r.raise_for_status()
    return r.json()


def block(j, name):
    b = j.get(name, {})
    return pd.DataFrame(b.get('data', []), columns=b.get('columns', []))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--fut', default='SiH7', help='фьючерс для спота')
    ap.add_argument('--asset', default=None, help='ASSETCODE, по умолчанию из кода фьючерса')
    ap.add_argument('--series', default=None, help="подстрока SHORTNAME, напр. 'Si-3.27'")
    ap.add_argument('--window', type=float, default=2500.0)
    ap.add_argument('--min-days', type=int, default=2)
    ap.add_argument('--max-days', type=int, default=12)
    ap.add_argument('--csv', default='moex_options_chain.csv')
    a = ap.parse_args()

    j = get_json(f'{ISS}/engines/futures/markets/forts/securities/{a.fut}.json',
                 {'iss.meta': 'off', 'iss.only': 'securities'})['securities']
    row = dict(zip(j['columns'], j['data'][0]))
    spot = float(row['PREVPRICE'])
    series = a.series or str(row['SHORTNAME'])
    # [FIX asset] ASSETCODE берём из ответа биржи: из 'SiH7' буквы дают 'SiH',
    # а код актива 'Si'. Запасной вариант — отбросить месяц и год (2 символа).
    asset = a.asset or str(row.get('ASSETCODE') or a.fut[:-2])
    print(f"спот {a.fut} = {spot:.0f}  серия {series}  актив {asset}  "
          f"экспирация фьючерса {row['LASTTRADEDATE']}")

    j = get_json(f'{ISS}/engines/futures/markets/options/securities.json',
                 {'iss.meta': 'off', 'iss.only': 'securities,marketdata'})
    sec, md = block(j, 'securities'), block(j, 'marketdata')
    if sec.empty:
        print('цепочка пуста'); return 1

    s = sec[sec['ASSETCODE'].astype(str).str.upper() == asset.upper()].copy()
    print('\nдоступные экспирации по активу (до фильтров):')
    all_a = sec[sec['ASSETCODE'].astype(str).str.upper() == asset.upper()].copy()
    if not all_a.empty:
        all_a['LASTTRADEDATE'] = pd.to_datetime(all_a['LASTTRADEDATE'])
        vc = all_a.groupby(['LASTTRADEDATE']).size().sort_index()
        for dt, n in vc.items():
            print(f'  {dt:%Y-%m-%d}  контрактов {n}')
    if s.empty:
        print('после фильтра по серии ничего не осталось'); return 1
    if series:
        s = s[s['SHORTNAME'].astype(str).str.contains(series, regex=False)]
    s['LASTTRADEDATE'] = pd.to_datetime(s['LASTTRADEDATE'])
    s['дней'] = (s['LASTTRADEDATE'] - pd.Timestamp(date.today())).dt.days
    s['STRIKE'] = s['STRIKE'].astype(float)
    s = s[(s['STRIKE'] - spot).abs() <= a.window]
    s = s[(s['дней'] >= a.min_days) & (s['дней'] <= a.max_days)]
    if s.empty:
        print('под фильтр ничего не попало'); return 1

    keep = [c for c in ('SECID', 'BID', 'OFFER', 'LAST') if c in md]
    d = s.merge(md[keep], on='SECID', how='left')
    # [FIX quotes] греки считаем только по двусторонней котировке.
    # BID=0 или OFFER=0 дают мусорный mid -> IV 500%, дельта +-1, тетра -1000.
    b = d['BID'].astype(float); o = d['OFFER'].astype(float)
    ok = (b > 0) & (o > 0) & (o >= b)
    d['котировка'] = ok.map({True: 'двусторонняя', False: 'нет'})
    d['mid'] = ((b + o) / 2).where(ok)
    d['спред'] = (o - b).where(ok)

    # форвард из паритета по каждому страйку
    fwd = {}
    for k in d['STRIKE'].unique():
        c = d[(d['STRIKE'] == k) & (d['OPTIONTYPE'] == 'C')]['mid']
        p = d[(d['STRIKE'] == k) & (d['OPTIONTYPE'] == 'P')]['mid']
        if len(c) and len(p) and c.iloc[0] > 0 and p.iloc[0] > 0:
            fwd[k] = k + float(c.iloc[0]) - float(p.iloc[0])
    F = float(pd.Series(fwd).median()) if fwd else spot
    print(f'форвард из паритета F = {F:.0f} (по {len(fwd)} страйкам)')

    ivs, dls, ths, gms = [], [], [], []
    for _, x in d.iterrows():
        T = float(x['дней']) / 365.0
        px = (float(x['mid']) if x['котировка'] == 'двусторонняя'
              and x['mid'] == x['mid'] and x['mid'] > 0 else float('nan'))
        sig = implied_vol(px, F, float(x['STRIKE']), T, x['OPTIONTYPE'])
        dl, th, gm = greeks(F, float(x['STRIKE']), T, sig, x['OPTIONTYPE'])
        ivs.append(sig); dls.append(dl); ths.append(th); gms.append(gm)
    d['IV_%'] = [round(100 * v, 2) if v == v else None for v in ivs]
    d['дельта'] = [round(v, 3) if v == v else None for v in dls]
    d['тетра_день'] = [round(v, 1) if v == v else None for v in ths]
    d['гамма'] = [round(v, 6) if v == v else None for v in gms]
    d['ход200_руб'] = [round(abs(v) * 200, 1) if v == v else None for v in dls]

    out = d[['SECID', 'STRIKE', 'OPTIONTYPE', 'дней', 'котировка', 'BID', 'OFFER', 'mid',
             'спред', 'IV_%', 'дельта', 'тетра_день', 'ход200_руб']]
    out = out.sort_values(['дней', 'STRIKE', 'OPTIONTYPE'])
    print(f'\nотобрано {len(out)} контрактов, '
          f'с двусторонней котировкой {int((out["котировка"] == "двусторонняя").sum())}')
    print(out.to_string(index=False))
    out.to_csv(a.csv, index=False, encoding='utf-8-sig')
    print(f'\nCSV: {Path(a.csv).resolve()}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
