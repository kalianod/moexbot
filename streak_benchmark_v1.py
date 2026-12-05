# -*- coding: utf-8 -*-
"""
streak_benchmark_v1.py
Проверка серий дневного роста против матчед-бенчмарка.

Скрипт ТОЛЬКО читает futoi.db и создаёт новые файлы с префиксом streak_.
База данных не изменяется, не очищается и не перезагружается.

Выход:
- streak_benchmark_events_v1.csv — события с excess return
- streak_daily_excess_v1.csv — дневные средние excess returns
- streak_benchmark_summary_v1.csv — итоговая статистика
- streak_benchmark_log_v1.txt — журнал выполнения
"""

import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from statistics import NormalDist

DB_PATH = Path("futoi.db")
BENCHMARK_EVENTS_CSV = Path("streak_benchmark_events_v1.csv")
DAILY_EXCESS_CSV = Path("streak_daily_excess_v1.csv")
SUMMARY_CSV = Path("streak_benchmark_summary_v1.csv")
LOG_TXT = Path("streak_benchmark_log_v1.txt")

# Индексы и ETF исключаем из сигнального universum.
EXCLUDED_SECIDS = {"IMOEX2", "MCFTR", "SMLT"}

# Порог подозрения на сплит/корректировку.
SPLIT_SUSPECT_PCT = 40.0

# Параметры гипотезы.
MAX_STREAK = 5
VOLUME_LOOKBACK = 20
VOLUME_RATIO_THRESHOLD = 1.5
STRONG_DAY_PCT = 3.0

# Минимум бумаг в ячейке матчед-бенчмарка.
MIN_BENCHMARK_CELL = 5

# Число заранее зафиксированных проверок для поправки Бонферрони.
NUMBER_OF_TESTS = 9


def log(message: str) -> None:
    print(message)
    with LOG_TXT.open("a", encoding="utf-8") as f:
        f.write(message + "\n")


def load_data() -> pd.DataFrame:
    """Читает дневные бары из SQLite."""
    con = sqlite3.connect(DB_PATH)
    try:
        df = pd.read_sql_query(
            """
            SELECT secid, tradedate, open, high, low, close,
                   value_rub, volume_shares
            FROM volume_analyze_daily
            ORDER BY secid, tradedate
            """,
            con,
        )
    finally:
        con.close()
    return df


def prepare_segments(df: pd.DataFrame) -> pd.DataFrame:
    """Фильтрует данные и разбивает ряды на непрерывные сегменты."""
    df = df.copy()
    df["tradedate"] = pd.to_datetime(df["tradedate"])

    df = df[~df["secid"].isin(EXCLUDED_SECIDS)].copy()
    df["weekday"] = df["tradedate"].dt.weekday
    df = df[df["weekday"] < 5].copy()

    df = df.sort_values(["secid", "tradedate"]).reset_index(drop=True)

    gap_days = (
        df.groupby("secid")["tradedate"]
        .diff()
        .dt.days
        .fillna(0)
    )
    df["segment"] = (gap_days > 10).astype(int)
    df["segment"] = df.groupby("secid")["segment"].cumsum()

    return df


def add_features(df: pd.DataFrame) -> pd.DataFrame:
    """Добавляет причинные признаки: без использования будущих данных."""
    df = df.copy()
    grouped = df.groupby(["secid", "segment"], sort=False)

    df["prev_close"] = grouped["close"].shift(1)
    df["ret_1d"] = df["close"] / df["prev_close"] - 1.0
    df["is_up_day"] = df["ret_1d"] > 0

    # Серия роста.
    streak = []
    current = 0
    prev_is_up = None
    prev_secid = None
    prev_segment = None

    for secid, segment, is_up in zip(
        df["secid"], df["segment"], df["is_up_day"]
    ):
        if secid != prev_secid or segment != prev_segment:
            current = 0
        elif prev_is_up:
            current += 1
        else:
            current = 0

        streak.append(current)
        prev_secid = secid
        prev_segment = segment
        prev_is_up = is_up

    df["up_streak"] = streak

    # Медианный оборот за предыдущие 20 баров.
    df["median_value_prev20"] = (
        grouped["value_rub"]
        .shift(1)
        .rolling(VOLUME_LOOKBACK, min_periods=VOLUME_LOOKBACK)
        .median()
        .reset_index(drop=True)
    )

    df["volume_ratio"] = np.where(
        df["median_value_prev20"] > 0,
        df["value_rub"] / df["median_value_prev20"],
        np.nan,
    )

    # Волатильность за предыдущие 20 баров.
    df["volatility_prev20"] = (
        grouped["ret_1d"]
        .shift(1)
        .rolling(VOLUME_LOOKBACK, min_periods=VOLUME_LOOKBACK)
        .std()
        .reset_index(drop=True)
    )

    # Подозрение на сплит/корректировку.
    df["split_suspect"] = (
        df["ret_1d"].abs() * 100.0 > SPLIT_SUSPECT_PCT
    )

    return df


def add_future_returns(df: pd.DataFrame) -> pd.DataFrame:
    """Добавляет будущую доходность только внутри того же сегмента."""
    df = df.copy()
    grouped = df.groupby(["secid", "segment"], sort=False)

    df["next_close"] = grouped["close"].shift(-1)
    df["fwd_close_to_close"] = df["next_close"] / df["close"] - 1.0

    df["next_open"] = grouped["open"].shift(-1)
    df["fwd_open_to_close"] = np.where(
        df["next_open"] > 0,
        df["next_close"] / df["next_open"] - 1.0,
        np.nan,
    )

    df["next_is_up"] = df["fwd_close_to_close"] > 0

    return df


def mark_events(df: pd.DataFrame) -> pd.DataFrame:
    """Помечает события, но не удаляет строки из общего пула."""
    df = df.copy()

    df["strong_day"] = df["ret_1d"] * 100.0 >= STRONG_DAY_PCT
    df["high_volume"] = df["volume_ratio"] >= VOLUME_RATIO_THRESHOLD

    df["condition"] = np.select(
        [
            df["strong_day"] & df["high_volume"],
            df["strong_day"] & ~df["high_volume"],
            ~df["strong_day"] & df["high_volume"],
        ],
        [
            "strong_day_high_volume",
            "strong_day_normal_volume",
            "normal_day_high_volume",
        ],
        default="normal_day_normal_volume",
    )

    # Отдельные гипотезы по длине серии.
    for streak in range(1, MAX_STREAK + 1):
        df[f"event_streak_{streak}"] = (
            (df["up_streak"] == streak)
            & df["fwd_close_to_close"].notna()
            & df["volume_shares"].notna()
            & (df["volume_shares"] > 0)
            & df["value_rub"].notna()
            & (df["value_rub"] > 0)
            & ~df["split_suspect"]
        )

    # Комбинированные гипотезы по силе дня и объёму.
    base_valid = (
        df["fwd_close_to_close"].notna()
        & df["volume_shares"].notna()
        & (df["volume_shares"] > 0)
        & df["value_rub"].notna()
        & (df["value_rub"] > 0)
        & ~df["split_suspect"]
    )

    df["event_strong_high_volume"] = (
        base_valid & df["strong_day"] & df["high_volume"]
    )
    df["event_strong_normal_volume"] = (
        base_valid & df["strong_day"] & ~df["high_volume"]
    )
    df["event_normal_high_volume"] = (
        base_valid & ~df["strong_day"] & df["high_volume"]
    )
    df["event_normal_normal_volume"] = (
        base_valid & ~df["strong_day"] & ~df["high_volume"]
    )

    return df


def build_matched_benchmark(df: pd.DataFrame) -> pd.DataFrame:
    """
    Для каждого события подбирает контрольную группу:
    та же дата, терциль волатильности и терциль ликвидности.

    События исключаются из собственного контрольного пула.
    """
    df = df.copy()

    # Базовый пул: валидные наблюдения с будущей доходностью.
    pool = df[
        df["fwd_close_to_close"].notna()
        & df["volatility_prev20"].notna()
        & df["median_value_prev20"].notna()
        & (df["median_value_prev20"] > 0)
        & ~df["split_suspect"]
    ].copy()

    # ИСПРАВЛЕНИЕ: исключаем даты с недостаточным числом бумаг.
    # Для трёх терцилей и минимальной контрольной ячейки из 5 бумаг
    # требуется минимум 15 наблюдений в дате.
    # Это предотвращает ошибку qcut на датах с 1-5 тикерами.
    date_sizes = pool.groupby("tradedate")["secid"].transform("size")
    dates_before = pool["tradedate"].nunique()
    pool = pool[date_sizes >= 15].copy()
    dates_after = pool["tradedate"].nunique()

    log(
        "Дат в контрольном пуле до фильтра: "
        f"{dates_before}; после фильтра: {dates_after}"
    )

    # Терцили внутри каждой даты.
    pool["vol_q"] = pool.groupby("tradedate")["volatility_prev20"].transform(
        lambda x: pd.qcut(x.rank(method="first"), 3, labels=False)
    )

    pool["liq_q"] = pool.groupby("tradedate")["median_value_prev20"].transform(
        lambda x: pd.qcut(x.rank(method="first"), 3, labels=False)
    )

    # Средний бенчмарк по ячейкам.
    benchmark = (
        pool.groupby(["tradedate", "vol_q", "liq_q"])[
            "fwd_close_to_close"
        ]
        .mean()
        .reset_index(name="benchmark_return")
    )

    benchmark = benchmark.rename(
        columns={
            "tradedate": "event_date",
            "vol_q": "event_vol_q",
            "liq_q": "event_liq_q",
        }
    )

    return pool, benchmark


def calculate_excess(df: pd.DataFrame, pool: pd.DataFrame, benchmark: pd.DataFrame) -> pd.DataFrame:
    """
    Считает excess return для каждого события.
    События исключаются из контрольного пула перед сопоставлением.
    """
    event_flags = [
        "event_streak_1",
        "event_streak_2",
        "event_streak_3",
        "event_streak_4",
        "event_streak_5",
        "event_strong_high_volume",
        "event_strong_normal_volume",
        "event_normal_high_volume",
        "event_normal_normal_volume",
    ]

    all_event_rows = []

    for flag in event_flags:
        events = df[df[flag]].copy()

        # ИСПРАВЛЕНИЕ: создаём event_date из tradedate.
        # События берутся из общего DataFrame, где дата называется tradedate,
        # а матчед-бенчмарк использует ключ event_date.
        events["event_date"] = events["tradedate"]

        if events.empty:
            continue

        # Копия контрольного пула без событий текущей гипотезы.
        control_pool = pool[~pool[flag]].copy()

        # ИСПРАВЛЕНИЕ: для матчинга требуем валидные волатильность и ликвидность.
        # Без них событие нельзя корректно отнести к контрольной ячейке.
        events = events[
            events["volatility_prev20"].notna()
            & events["median_value_prev20"].notna()
            & (events["median_value_prev20"] > 0)
        ].copy()

        # ИСПРАВЛЕНИЕ: границы терцилей берём из контрольного пула той же даты.
        # Это устойчивее, чем qcut по событиям, когда в дне мало сигналов.
        vol_bounds = (
            control_pool.groupby("tradedate")["volatility_prev20"]
            .quantile([1 / 3, 2 / 3])
            .unstack()
            .reset_index()
        )
        vol_bounds.columns = ["event_date", "vol_q1", "vol_q2"]

        liq_bounds = (
            control_pool.groupby("tradedate")["median_value_prev20"]
            .quantile([1 / 3, 2 / 3])
            .unstack()
            .reset_index()
        )
        liq_bounds.columns = ["event_date", "liq_q1", "liq_q2"]

        events = events.merge(
            vol_bounds,
            on="event_date",
            how="left",
        )

        events = events.merge(
            liq_bounds,
            on="event_date",
            how="left",
        )

        # ИСПРАВЛЕНИЕ: относим событие к терцилю по границам контрольного пула.
        events["event_vol_q"] = np.select(
            [
                events["volatility_prev20"] <= events["vol_q1"],
                events["volatility_prev20"] <= events["vol_q2"],
            ],
            [0, 1],
            default=2,
        )

        events["event_liq_q"] = np.select(
            [
                events["median_value_prev20"] <= events["liq_q1"],
                events["median_value_prev20"] <= events["liq_q2"],
            ],
            [0, 1],
            default=2,
        )

        # ИСПРАВЛЕНИЕ: бенчмарк строим из контрольного пула без событий
        # текущей гипотезы. Событие не должно попадать в собственный контроль.
        flag_benchmark = (
            control_pool.groupby(["tradedate", "vol_q", "liq_q"])[
                "fwd_close_to_close"
            ]
            .agg(
                benchmark_return="mean",
                benchmark_cell_size="size",
            )
            .reset_index()
            .rename(
                columns={
                    "tradedate": "event_date",
                    "vol_q": "event_vol_q",
                    "liq_q": "event_liq_q",
                }
            )
        )

        events = events.merge(
            flag_benchmark,
            on=["event_date", "event_vol_q", "event_liq_q"],
            how="left",
        )

        # Оставляем только события с достаточно наполненной контрольной ячейкой.
        events = events[
            events["benchmark_return"].notna()
            & (events["benchmark_cell_size"] >= MIN_BENCHMARK_CELL)
        ].copy()

        events["hypothesis"] = flag
        events["excess_close_to_close"] = (
            events["fwd_close_to_close"] - events["benchmark_return"]
        )

        all_event_rows.append(events)

    if not all_event_rows:
        return pd.DataFrame()

    return pd.concat(all_event_rows, ignore_index=True)


def daily_statistics(events: pd.DataFrame) -> pd.DataFrame:
    """
    Считает t-статистику по дневным средним excess returns.
    Это учитывает кластеризацию сигналов внутри одного дня.
    """
    daily = (
        events.groupby(["hypothesis", "event_date"])[
            "excess_close_to_close"
        ]
        .mean()
        .reset_index(name="daily_mean_excess")
    )

    stats = (
        daily.groupby("hypothesis")["daily_mean_excess"]
        .agg(
            days="count",
            mean_daily_excess="mean",
            std_daily_excess="std",
        )
        .reset_index()
    )

    stats["t_day"] = np.where(
        stats["std_daily_excess"] > 0,
        stats["mean_daily_excess"]
        / stats["std_daily_excess"]
        * np.sqrt(stats["days"]),
        np.nan,
    )

    # Поправка Бонферрони для двустороннего теста.
    alpha = 0.05
    corrected_alpha = alpha / NUMBER_OF_TESTS
    stats["bonferroni_threshold"] = NormalDist().inv_cdf(
        1 - corrected_alpha / 2
    )
    stats["significant_bonferroni"] = (
        stats["t_day"].abs() >= stats["bonferroni_threshold"]
    )

    return stats


def main() -> int:
    LOG_TXT.write_text("", encoding="utf-8")

    if not DB_PATH.exists():
        log(f"ОШИБКА: база не найдена: {DB_PATH.resolve()}")
        return 1

    log(f"Читаю базу: {DB_PATH.resolve()}")
    df = load_data()
    log(f"Загружено строк: {len(df)}")

    df = prepare_segments(df)
    log(f"После фильтра будних дней и исключения индексов/ETF: {len(df)} строк")

    df = add_features(df)
    df = add_future_returns(df)
    df = mark_events(df)

    pool, benchmark = build_matched_benchmark(df)
    log(f"Контрольный пул: {len(pool)} строк")
    log(f"Ячеек матчед-бенчмарка: {len(benchmark)}")

    events = calculate_excess(df, pool, benchmark)

    if events.empty:
        log("ОШИБКА: не удалось сформировать события с бенчмарком.")
        return 1

    log(f"Событий с валидным бенчмарком: {len(events)}")

    events.to_csv(
        BENCHMARK_EVENTS_CSV, index=False, encoding="utf-8-sig"
    )
    log(f"Сохранено: {BENCHMARK_EVENTS_CSV.resolve()}")

    daily = (
        events.groupby(["hypothesis", "event_date"])[
            "excess_close_to_close"
        ]
        .mean()
        .reset_index(name="daily_mean_excess")
    )
    daily.to_csv(DAILY_EXCESS_CSV, index=False, encoding="utf-8-sig")
    log(f"Сохранено: {DAILY_EXCESS_CSV.resolve()}")

    stats = daily_statistics(events)
    stats.to_csv(SUMMARY_CSV, index=False, encoding="utf-8-sig")
    log(f"Сохранено: {SUMMARY_CSV.resolve()}")

    log("Готово. База данных не изменялась.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
