# VolumeAnalyzeConfig.py — конфигурация подсистемы VolumeAnalyze.
# Создан: 2026-11-21. Только константы, никакой логики. Существующий код не трогает.

import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, 'futoi.db')          # та же БД, новые таблицы

WINDOW_SESSIONS = 60                                   # 60 торговых сессий MOEX
MIN_SUM_RUB = 60_000_000                               # фильтр: суммарный оборот > 60 млн руб.
SIGNAL_MULT = 1.7                                      # триггер: last_day >= 1.7 * avg

INITIAL_DAYS = 90                                      # разовое наполнение ~90 календарных дней
INCREMENTAL_OVERLAP_DAYS = 1                           # перезапрашиваем 1 день (правки MOEX)

MARKET_ARG = 'stocks'                                  # moexalgo.Market('stocks') - конструктор ОК
BOARD_FILTER = 'TQBR'                                  # целевая борда

RUN_AT_FULL_DAY = '00:05'                              # MSK - полный день
RUN_AT_RECHECK  = '10:05'                              # MSK - контрольный пересчёт

# [UPDATE 2026-11-21] FUTOI (юрлица по фьючерсам на акции)
FUTOI_ENABLED = True                    # включить сбор FUTOI в Collector
FUTOI_BUFFER_DAYS = 2                   # не собирать контракт, если до экспирации <= 2 дня
FUTOI_LOOKBACK_DAYS = 1                 # каждый прогон — только за 1 последнюю сессию
FUTOI_SERIES_URL = 'https://iss.moex.com/iss/statistics/engines/futures/markets/forts/series.json'

API_SLEEP_SEC = 0.15
API_RETRIES = 3
API_RETRY_SLEEP = 2.0

LOG_DIR = os.path.join(BASE_DIR, 'logs')

# [UPDATE 2026-11-21 v4] Глубина подсчёта серии дней с высоким объёмом.
# Для каждого дня считается СВОЁ скользящее среднее за WINDOW_SESSIONS сессий.
# Нужно истории: WINDOW_SESSIONS + STREAK_MAX_DAYS - 1 = 79 сессий (в БД 87).
STREAK_MAX_DAYS = 20

# [UPDATE v5] Считать только БУДНИЕ сессии (пн-пт). Выходные MOEX дают ~6%
# оборота и занижали avg_60d. Праздник 2026-11-04 оставлен сознательно (~1.4%).
EXCLUDE_WEEKENDS = True

# [UPDATE v9] Параметры сигналов на основе бэктеста 2026
RATIO_MIN = 2.5
RATIO_MAX = 6.5
PRICE_CHANGE_MIN_PCT = 1.0  # Строго рост цены в день сигнала
MIN_AVG_60D_RUB = 100_000_000  # Фильтр 1-2 эшелона
