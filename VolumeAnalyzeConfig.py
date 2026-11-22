# VolumeAnalyzeConfig.py — конфигурация подсистемы VolumeAnalyze.
# Создан: 2026-11-21. Только константы, никакой логики. Существующий код не трогает.

import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, 'futoi.db')          # та же БД, новые таблицы

WINDOW_SESSIONS = 60                                   # 60 торговых сессий MOEX
MIN_SUM_RUB = 60_000_000   # DEPRECATED: не используется в is_signal (заменён на avg)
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

# [UPDATE v12] Параметры приведены к спеке и к масштабу проведённых бэктестов.
# ВНИМАНИЕ: это маркер аномалии объёма, НЕ валидированный сигнал на покупку.
# Положительного матожидания для входа ни в одной конфигурации не найдено.
RATIO_MIN = 3.6            # спека: зона 3.6-6.5; 2.0-3.5 статистически хуже
RATIO_MAX = 6.5            # выше - зона "поздно"
PRICE_CHANGE_MIN_PCT = 1.0 # |движение| >= 1% (оба направления, см. abs() в Compute)
MIN_AVG_60D_RUB = 100_000_000  # протестировано (бакеты от 100 млн)
# MIN_AVG_60D_RUB = 60_000_000 # по спеке, но диапазон 60-100 млн НЕ тестировался

# [v12] База объёма считается по ВСЕМ барам, включая выходные.
# Причина: спека и все бэктесты считают avg по 60 барам подряд.
# Исключение выходных завышало avg в ~1.26 раза (измерено) и занижало ratio,
# из-за чего порог 3.6 в коде означал не то, что 3.6 в тестах.
# Сигнальный день при этом остаётся будним (last_date), чтобы не抓到
# низколиквидную субботнюю сессию.
VOLUME_BASELINE_ALL_BARS = True

# [v12] Порог стрика выровнен с порогом сигнала (было 1.7 при сигнале 2.5).
SIGNAL_MULT = RATIO_MIN
