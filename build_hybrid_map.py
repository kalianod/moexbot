#!/usr/bin/env python3
"""build_hybrid_map.py — полная отраслевая карта: биржа -> ваш конфиг -> ручные назначения.
Пишет sectors_config_hybrid.json (НОВЫЙ файл; sectors_config.json не изменяется).
Периодический запуск: тянет свежие составы индексов, показывает дрейф и непокрытые тикеры.
Приоритет: official (биржа) > config (ваш) > MANUAL (ручное).
"""
import requests, urllib3, json, sqlite3, copy
from collections import defaultdict
from datetime import date
urllib3.disable_warnings()

IDX = {'MOEXOG':'Нефть и газ','MOEXFN':'Финансы','MOEXMM':'Металлы и добыча',
       'MOEXEU':'Электроэнергетика','MOEXTL':'Телекоммуникации','MOEXTN':'Транспорт',
       'MOEXCN':'Потребительские товары','MOEXCH':'Химия и нефтехимия'}
# ручные назначения для тех, кого нет ни у биржи, ни в конфиге
MANUAL = {'YDEX': 'Информационные технологии'}
# [OVERRIDE] ручное распределение корзины «Прочие» (1-2 эшелон) по офиц. названиям ISS.
# Применяется после биржи: биржа приоритетна для своих 80 бумаг.
OVERRIDE = {'AFKS':'Финансы','LEAS':'Финансы',
            'ASTR':'Информационные технологии','BAZA':'Информационные технологии',
            'IVAT':'Информационные технологии',
            'GLRX':'Недвижимость и строительство',
            'HNFG':'Потребительские товары',
            'DELI':'Транспорт'}  # DELI спорный: биржа относит авто к потребсектору

def fetch(idx):
    s = requests.Session(); s.verify = False
    u = f'https://iss.moex.com/iss/statistics/engines/stock/markets/index/analytics/{idx}.json'
    rows = []; start = 0
    for _ in range(10):
        j = s.get(u, params={'iss.meta':'off','limit':100,'start':start}, timeout=25).json()
        b = j.get('analytics', {}); cols = b.get('columns', []); data = b.get('data', [])
        if not data: break
        rows += [dict(zip(cols, r)) for r in data]
        if len(data) < 100: break
        start += len(data)
    if not rows: return [], None
    last = max(r['tradedate'] for r in rows)
    return [r for r in rows if r['tradedate'] == last], last

def main():
    off = {}; dates = {}
    for idx, name in IDX.items():
        rs, d = fetch(idx); dates[idx] = d
        for r in rs: off[r['ticker']] = name
    print('биржевые составы:', {k: str(v) for k, v in dates.items()})
    cfg = json.load(open('/home/kalian/moexbot/sectors_config.json', encoding='utf-8'))
    h = copy.deepcopy(cfg)
    loc = {}
    for name, d in h['sectors'].items():
        for s in d.get('stocks', []):
            loc[(s.get('Ticker') or '').upper()] = (name, s)
    moved = []
    for t, new in off.items():
        if t in loc:
            old, sd = loc[t]
            if old == new: continue
            h['sectors'][old]['stocks'] = [x for x in h['sectors'][old]['stocks']
                                           if (x.get('Ticker') or '').upper() != t]
            h['sectors'].setdefault(new, {'stocks': [], 'top_n': 3})['stocks'].append(sd)
            loc[t] = (new, sd); moved.append((t, old, new))
        else:
            h['sectors'].setdefault(new, {'stocks': [], 'top_n': 3})['stocks'].append({'Ticker': t})
            loc[t] = (new, {'Ticker': t})
    ov = []
    for t, new in OVERRIDE.items():
        if t in loc and loc[t][0] != new and t not in off:
            oldsec, sd = loc[t]
            h['sectors'][oldsec]['stocks'] = [x for x in h['sectors'][oldsec]['stocks']
                                               if (x.get('Ticker') or '').upper() != t]
            h['sectors'].setdefault(new, {'stocks': [], 'top_n': 3})['stocks'].append(sd)
            loc[t] = (new, sd); ov.append((t, oldsec, new))
    print('OVERRIDE перенесено:', ov)
    con = sqlite3.connect('/home/kalian/moexbot/backtest_2026.db')
    db = {r[0] for r in con.execute("SELECT DISTINCT symbol FROM daily_candles")} - {'IMOEX','IMOEX2','MCFTR'}
    lvl = dict(con.execute("SELECT symbol, listlevel FROM ticker_meta"))
    added = []
    for t in sorted(db - set(loc)):
        sec = MANUAL.get(t)
        if sec is None: continue
        h['sectors'].setdefault(sec, {'stocks': [], 'top_n': 3})['stocks'].append(
            {'Ticker': t, 'Echelon': lvl.get(t)})
        loc[t] = (sec, None); added.append((t, sec))
    print(f'\nперенесено по бирже: {len(moved)} | добавлено вручную: {added}')
    # [ECH] эшелон из биржевого ticker_meta.listlevel — авторитетнее ручного конфига
    ech_fixed = []; ech_dead = []
    for _name, _d in h['sectors'].items():
        for _st in _d.get('stocks', []):
            _t = (_st.get('Ticker') or '').upper()
            if _t in lvl and lvl[_t] is not None:
                if _st.get('Echelon') != lvl[_t]:
                    ech_fixed.append((_t, _st.get('Echelon'), lvl[_t]))
                    _st['Echelon'] = lvl[_t]
            elif _t not in lvl:
                # [ECH2] нет в биржевом снапшоте -> неизвестный эшелон, фильтр пропустит
                if _st.get('Echelon') is not None:
                    ech_dead.append((_t, _st.get('Echelon')))
                    _st['Echelon'] = None
    print('эшелон исправлен по бирже:', ech_fixed)
    print('мёртвые тикеры (нет в снапшоте) -> Echelon=None:', ech_dead)
    h2s = {t: v[0] for t, v in loc.items()}
    print(f'покрытие: биржа {len(off)} | всего в карте {len(h2s)} | торгуется в БД {len(db)}')
    unc = sorted(db - set(h2s)); dead = sorted(set(h2s) - db)
    print('ТОРГУЮТСЯ БЕЗ ОТРАСЛИ:', ', '.join(unc) if unc else 'нет')
    print('в карте, но без баров:', ', '.join(dead) if dead else 'нет')
    print(f"\n{'Отрасль':<30}{'official':>9}{'hybrid':>8}{'разница':>9}")
    oc = defaultdict(int); hc = defaultdict(int)
    for t, s in off.items(): oc[s] += 1
    for t, s in h2s.items(): hc[s] += 1
    for s in sorted(set(oc) | set(hc)):
        print(f"{s:<30}{oc[s]:>9}{hc[s]:>8}{hc[s]-oc[s]:>+9}")
    print('\nЧТО ЕСТЬ В HYBRID, ЧЕГО НЕТ У БИРЖИ (по отраслям):')
    for s in sorted(set(hc) - set(oc)):
        print(f"  {s}: {', '.join(sorted(t for t in h2s if h2s[t]==s))}")
    print('\nСОСТАВ КОРЗИНЫ «Прочие» (кандидат на распил):')
    pr = sorted(t for t in h2s if h2s[t] == 'Прочие')
    print(f"  {len(pr)} шт: {', '.join(pr)}")
    print('  из них торгуются:', ', '.join(t for t in pr if t in db))
    out = '/home/kalian/moexbot/sectors_config_hybrid.json'
    json.dump(h, open(out, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print('\nЗАПИСАНО:', out)

if __name__ == '__main__':
    main()
