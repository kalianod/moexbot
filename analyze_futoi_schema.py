#!/usr/bin/env python3
"""
analyze_futoi_schema.py — полный анализ схемы futoi.db для формализации методики
"ТРУБИН ТРЕЙД" (Cluster Search).

Возвращает:
  (а) DDL + покрытие
  (б) таблица "понятие → поле БД → формула → чего не хватает"
  (в) список пробелов
  (г) пошаговый план без правок кода
"""
import sqlite3
import pandas as pd
from pathlib import Path
from datetime import datetime, timedelta

DB = Path(__file__).resolve().parent / 'futoi.db'

def analyze():
    con = sqlite3.connect(DB)
    
    # === 1. СХЕМА ===
    print('='*78)
    print('ЧАСТЬ A: DDL И ПОКРЫТИЕ')
    print('='*78)
    
    tables = [r[0] for r in con.execute(
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
    
    print('\n1.1. ТАБЛИЦЫ БД:')
    for t in tables:
        if t.startswith('_'):
            continue
        cols = con.execute(f"PRAGMA table_info({t})").fetchall()
        pk = [c[1] for c in cols if c[5]]
        n_rows = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        print(f'\n  {t} ({n_rows} строк):')
        print(f'    PK: {", ".join(pk) if pk else "—"}')
        for c in cols:
            cid, name, dtype, notnull, default, pk_idx = c
            mark = ' [PK]' if pk_idx else ''
            nn = 'NOT NULL' if notnull else ''
            print(f'      {name:30s} {dtype:15s} {nn:8s}{mark}')
    
    # === 2. ПОКРЫТИЕ ===
    print('\n' + '='*78)
    print('1.2. ПОКРЫТИЕ futoi_data:')
    print('='*78)
    rows = con.execute("""
        SELECT symbol, clgroup,
               MIN(tradedate), MAX(tradedate),
               COUNT(*), COUNT(DISTINCT tradedate)
        FROM futoi_data
        GROUP BY symbol, clgroup
        ORDER BY symbol, clgroup
    """).fetchall()
    print(f'{"symbol":8s} {"clgroup":5s} {"min":12s} {"max":12s} {"строк":>10s} {"дней":>6s}')
    for r in rows:
        print(f'{r[0]:8s} {r[1]:5s} {r[2]:12s} {r[3]:12s} {r[4]:10d} {r[5]:6d}')
    
    print('\n1.3. ПОКРЫТИЕ candles_cache:')
    rows = con.execute("""
        SELECT symbol, period,
               MIN(begin), MAX(begin), COUNT(*)
        FROM candles_cache
        GROUP BY symbol, period
        ORDER BY symbol, period
    """).fetchall()
    print(f'{"symbol":8s} {"period":8s} {"min":22s} {"max":22s} {"строк":>10s}')
    for r in rows:
        print(f'{r[0]:8s} {r[1]:8s} {r[2]:22s} {r[3]:22s} {r[4]:10d}')
    
    # === 3. ПРИМЕРЫ ===
    print('\n' + '='*78)
    print('1.4. ПРИМЕРЫ ДАННЫХ:')
    print('='*78)
    
    print('\nSiZ6 FIZ (последние 3 строки):')
    df = pd.read_sql_query("""
        SELECT tradedate, tradetime, pos_long, pos_short,
               pos_long_num, pos_short_num
        FROM futoi_data
        WHERE symbol='SiZ6' AND clgroup='FIZ'
        ORDER BY tradedate DESC, tradetime DESC
        LIMIT 3
    """, con)
    print(df.to_string(index=False))
    
    print('\nCRZ6 FIZ (CNY=CR, последние 3 строки):')
    df = pd.read_sql_query("""
        SELECT tradedate, tradetime, pos_long, pos_short,
               pos_long_num, pos_short_num
        FROM futoi_data
        WHERE symbol='CRZ6' AND clgroup='FIZ'
        ORDER BY tradedate DESC, tradetime DESC
        LIMIT 3
    """, con)
    print(df.to_string(index=False))
    
    print('\ncandles_cache SiZ6 (последние 3 бара):')
    df = pd.read_sql_query("""
        SELECT begin, open, high, low, close, volume
        FROM candles_cache
        WHERE symbol='SiZ6'
        ORDER BY begin DESC
        LIMIT 3
    """, con)
    print(df.to_string(index=False))
    
    # === ЧАСТЬ B: СООТВЕТСТВИЕ ПОНЯТИЙ ===
    print('\n' + '='*78)
    print('ЧАСТЬ B: ПОНЯТИЕ → ПОЛЕ БД → ФОРМУЛА → ЧЕГО НЕ ХВАТАЕТ')
    print('='*78)
    
    mapping = [
        ('Кол-во позиций Ф.Лонг', 'pos_long_num', 'SELECT pos_long_num WHERE clgroup="FIZ"', '—'),
        ('Кол-во позиций Ф.Шорт', 'pos_short_num', 'SELECT pos_short_num WHERE clgroup="FIZ"', '—'),
        ('Кол-во позиций Ю.Лонг', 'pos_long_num', 'SELECT pos_long_num WHERE clgroup="YUR"', '—'),
        ('Кол-во позиций Ю.Шорт', 'pos_short_num', 'SELECT pos_short_num WHERE clgroup="YUR"', '—'),
        ('Дельта к пред. закрытию', '—', 'pos_long[t] - pos_long[t-1] (для контрактов)', 'нужно вычислять'),
        ('Кол-во лиц', 'pos_long_num / pos_short_num', '—', 'это и есть число счетов'),
        ('Изм. лиц', '—', 'pos_long_num[t] - pos_long_num[t-1]', 'нужно вычислять'),
        ('Средний контракт/лот', '—', 'pos_long / pos_long_num', 'нужно вычислять'),
        ('ОИ (лонги=шорты)', '—', 'INVARIANT: Σpos_long = |Σpos_short|', 'проверять на данных'),
        ('Изм. к базе', '—', 'pos_long[t] - pos_long[t-1]', 'нужно вычислять'),
        ('Чистый ΔOI', '—', 'ΣΔpos_long = ΣΔpos_short', 'проверять инвариант'),
        ('Баланс', '—', 'long_total == short_total', 'проверять инвариант'),
        ('Кластер юрлиц', '—', 'серия дней с Δnet_jur одного знака', 'нужна логика'),
        ('Толпа массово открыла', 'pos_X_num', 'Δcnt_fiz >= max(A_min, μ+kσ)', 'нужны пороги'),
        ('Пик/выбивание', '—', 'падение cnt на p% + цена против', 'нужны котировки'),
        ('Скрытый юрик', '—', 'аномалия среднего или Δfiz при Δcnt≈0', 'нужна логика'),
        ('Кейс A: дал ликвидность', '—', 'Δfiz≈+X, Δjur_opp≈+X, Δoi≈+X', 'нужна логика'),
        ('Кейс B: не дал', '—', 'Δfiz≈+X, Δjur_same≈−X, Δoi≈0/−', 'нужна логика'),
        ('Котировки (OHLCV)', 'candles_cache', 'SELECT * FROM candles_cache', 'есть 5min, нет 1day'),
        ('OTC/РПС объём', '—', '—', 'НЕТ В БД, нужен источник'),
    ]
    
    print(f'{"Понятие":30s} {"Поле БД":25s} {"Формула":40s} {"Не хватает":20s}')
    print('-'*115)
    for concept, field, formula, missing in mapping:
        print(f'{concept:30s} {field:25s} {formula:40s} {missing:20s}')
    
    # === ЧАСТЬ C: ПРОБЕЛЫ ===
    print('\n' + '='*78)
    print('ЧАСТЬ C: ПРОБЕЛЫ И НЕДОСТАЮЩИЕ ДАННЫЕ')
    print('='*78)
    
    gaps = [
        ('1. Дневные агрегаты', 'Нет предвычисленных дневных итогов', 'Высокая',
         'Каждый запрос должен агрегировать внутридневные бары'),
        ('2. Дельты', 'Нет хранимых Δpos, Δcnt', 'Средняя',
         'Нужно вычислять через LAG/Window функции'),
        ('3. Котировки 1day', 'Есть только 5min свечи', 'Низкая',
         'Можно агрегировать из 5min или загрузить отдельно'),
        ('4. OTC/РПС данные', 'Полностью отсутствуют', 'Высокая',
         'Нужен внешний источник или исключить из v1'),
        ('5. Лаг публикации', 'Неизвестен', 'Средняя',
         'Нужно проверить: данные T доступны в T+1?'),
        ('6. Сессии MOEX', 'Нет явного sess_id', 'Низкая',
         'Есть trade_session_date, можно использовать'),
        ('7. Качество данных', 'Не проверено', 'Высокая',
         'Нужны проверки: long==short, сходимость ΔOI'),
        ('8. Калибровка порогов', 'Не заданы A_min, k, σ', 'Высокая',
         'Нужна статистика по истории для каждого инструмента'),
    ]
    
    print(f'{"Пробел":30s} {"Описание":40s} {"Критичность":12s} {"Влияние":30s}')
    print('-'*112)
    for gap, desc, crit, impact in gaps:
        print(f'{gap:30s} {desc:40s} {crit:12s} {impact:30s}')
    
    # === ЧАСТЬ D: ПЛАН ===
    print('\n' + '='*78)
    print('ЧАСТЬ D: ПОШАГОВЫЙ ПЛАН (БЕЗ ПРАВОК КОДА ДО ПОДТВЕРЖДЕНИЯ)')
    print('='*78)
    
    plan = [
        ('1. Верификация данных', [
            'Проверить инвариант: Σpos_long == |Σpos_short| для каждого (symbol, tradedate, tradetime)',
            'Проверить сходимость: ΔΣpos_long == ΔΣpos_short',
            'Определить лаг публикации: данные за T доступны в T+1?',
            'Проверить наличие дублей в futoi_data за 01-03.12.2026',
        ]),
        ('2. Производная таблица futoi_daily_agg', [
            'Агрегировать внутридневные бары в дневные итоги',
            'Поля: symbol, tradedate, clgroup, pos_long_final, pos_short_final, cnt_long_final, cnt_short_final',
            'Добавить: Δpos_long, Δpos_short, Δcnt_long, Δcnt_short, avg_size (pos/cnt)',
            'Индексы: (symbol, tradedate), (tradedate)',
        ]),
        ('3. Производная таблица futoi_clusters', [
            'Кластеры юрлиц: непрерывные интервалы с постоянным знаком Δnet_jur',
            'Поля: symbol, start_date, end_date, side (long/short), net_volume, duration',
            'Пороги: |ΣΔ| >= V_min (калибровать из данных)',
        ]),
        ('4. Производная таблица futoi_signals', [
            'Детекция событий: "толпа открыла", "пик/выбивание", "скрытый юрик"',
            'Поля: symbol, tradedate, event_type, side, magnitude, confidence',
            'Калибровка: A_min = percentile(Δcnt, 75), k=2, σ из истории',
        ]),
        ('5. Проверка кейсов A/B', [
            'Кейс A: Δfiz≈+X AND Δjur_opposite≈+X AND Δoi≈+X',
            'Кейс B: Δfiz≈+X AND Δjur_same≈−X AND (Δoi≈0 OR Δoi<0)',
            'Пороги: X = percentile(|Δ|, 50) для каждого инструмента',
        ]),
        ('6. Валидация на датах из видео', [
            'Проверить: 08.10, 23.10, 29.10, 13.11, 16.11, 19.11, 07.12',
            'Сравнить с кадрами видео: числа, инструмент, направление',
            'Задокументировать расхождения',
        ]),
        ('7. Решение по OTC', [
            'Вариант A: исключить из v1, работать только с биржевыми данными',
            'Вариант B: найти внешний источник (MOEX API, сторонний провайдер)',
            'Вариант C: использовать как качественный индикатор (есть/нет)',
        ]),
    ]
    
    for i, (phase, steps) in enumerate(plan, 1):
        print(f'\n{phase}:')
        for step in steps:
            print(f'  • {step}')
    
    con.close()
    
    print('\n' + '='*78)
    print('РЕКОМЕНДАЦИЯ: начать с фазы 1 (верификация), затем последовательно.')
    print('Не писать код для фаз 2-7 до подтверждения результатов фазы 1.')
    print('='*78)

if __name__ == '__main__':
    analyze()
