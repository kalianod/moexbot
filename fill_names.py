#!/usr/bin/env python3
"""fill_names.py — заполнение колонки Название + точный расчёт издержек.
Источник имён: статический справочник (ISS с сервера недоступен, ConnectionError).
Читает trades_2026.csv, пишет trades_2026_named.csv. Оригинал не изменяется.
"""
import csv
from pathlib import Path
import backtest_engine as E

NAMES = {
 'AKRN':'Акрон','CBOM':'МКБ','CNRU':'Циан','DATA':'Arenadata','FLOT':'Совкомфлот',
 'GAZP':'Газпром','GEMC':'ЕМС (United Medical Group)','GMKN':'Норникель','HYDR':'РусГидро',
 'LEAS':'Европлан','LKOH':'Лукойл','LSRG':'ЛСР','MBNK':'МТС Банк','MDMG':'Мать и дитя',
 'MOEX':'Московская биржа','MRKC':'Россети Центр','MRKP':'Россети Центр и Приволжье',
 'MRKU':'Россети Урал','MRKV':'Россети Волга','MRKZ':'Россети Северо-Запад',
 'MSRS':'Россети Моск. регион','MTSS':'МТС','NVTK':'Новатэк','OZON':'Озон',
 'OZPH':'Озон Фармацевтика','PHOR':'ФосАгро','PIKK':'ПИК','PLZL':'Полюс',
 'POSI':'Группа Позитив','PRMD':'Промомед','ROSN':'Роснефть','RTKM':'Ростелеком',
 'RTKMP':'Ростелеком ап','RUAL':'Русал','SBER':'Сбербанк','SBERP':'Сбербанк ап',
 'SELG':'Селигдар','SNGSP':'Сургутнефтегаз ап','T':'Т-Технологии','TATN':'Татнефть',
 'TATNP':'Татнефть ап','TRNFP':'Транснефть ап','UGLD':'ЮГК (Южуралзолото)',
 'VSEH':'ВсеИнструменты.ру','VSMO':'ВСМПО-Ависма','VTBR':'ВТБ','YDEX':'Яндекс',
}
C = E.TOTAL_COST
CARRY = 83910.0   # измерено в прогоне trades_2026.py (тот же run, что дал CSV)
src = E.OUT_DIR / 'trades_2026.csv'
dst = E.OUT_DIR / 'trades_2026_named.csv'
rows = list(csv.DictReader(open(src, encoding='utf-8-sig')))
cols = list(rows[0].keys())
closed = [r for r in rows if r['Дата выхода']]
opened = [r for r in rows if not r['Дата выхода']]
net = sum(float(r['PnL (RUB)']) for r in closed)
cost = 0.0
for r in closed:
    buy = float(r['Цена входа']); sell = float(r['Цена выхода'])
    basis = float(r['Размер позиции (RUB)'])
    qty = basis / (buy * (1 + C))
    cost += C * qty * (buy + sell)
for r in rows:
    r['Название'] = NAMES.get(r['Тикер'], r['Тикер'])
with open(dst, 'w', newline='', encoding='utf-8-sig') as f:
    w = csv.DictWriter(f, fieldnames=cols); w.writeheader(); w.writerows(rows)
unreal = sum(float(r['PnL (RUB)']) for r in opened)
wins = sum(1 for r in closed if float(r['PnL (RUB)']) > 0)
short = sum(1 for r in closed if int(r['Дней в сделке']) <= 2)
print(f"закрытых: {len(closed)} | прибыльных: {wins} ({wins/len(closed)*100:.1f}%) | открытых: {len(opened)}")
print(f"сделок <=2 дней: {short}")
print(f"PnL закрытых нетто: {net:,.0f} | издержки (комиссия+слиппедж): {cost:,.0f} | брутто: {net+cost:,.0f}")
print(f"PnL открытых: {unreal:,.0f} | carry: {CARRY:,.0f}")
print(f"итого: {net+unreal+CARRY:,.0f}")
print(f"имён заполнено: {sum(1 for r in rows if r['Название']!=r['Тикер'])}/{len(rows)}")
print(f"CSV: {dst}")
