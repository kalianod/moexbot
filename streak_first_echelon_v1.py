# -*- coding: utf-8 -*-
"""
streak_first_echelon_v1.py
Раздельный анализ гипотез серий роста и сильного дня
для каждой акции первого эшелона.

Скрипт читает futoi.db и создаёт новые файлы с префиксом streak_.
База данных не изменяется.
"""

import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd

DB_PATH = Path("futoi.db")
PER_TICKER_CSV = Path("streak_first_echelon_per_ticker_v1.csv")
SUMMARY_CSV = Path("streak_first_echelon_summary_v1.csv")
LOG_TXT = Path("streak_first_echelon_log_v1.txt")

# Подтверждённый список акций первого эшелона по ISS:
# LISTLEVEL = 1 и SECTYPE = 1 или 2.
FIRST_ECHELON = [
    "AFKS", "AFLT", "ALRS", "AQUA", "ASTR", "BELU", "BSPB", "CBOM",
    "CHMF", "CNRU", "DOMRF", "ELFV", "ENPG", "FEES", "FIXR", "FLOT",
    "GAZP", "GEMC", "GMKN", "HEAD", "HYDR", "IRAO", "LEAS", "LKOH",
    "LSRG", "MAGN", "MBNK", "MDMG", "MOEX", "MSNG", "MTLR", "MTLRP",
    "MTSS", "MVID", "NLMK", "NVTK", "OZON", "OZPH", "PHOR", "PIKK",
    "PLZL", "POSI", "RAGR", "RENI", "RNFT", "ROSN", "RTKM", "RTKMP",
    "RUAL", "SBER", "SBERP", "SELG", "SFIN", "SGZH", "SMLT", "SVCB",
    "T", "TATN", "TATNP", "TGKA", "TRNFP", "UPRO", "VKCO", "VSEH",
    "VTBR", "X5", "YDEX",
]

# SMLT — ETF, а не акция; исключаем из сигнального universum.
# LSRG уже находится в чёрном списке секторного бота.
EXCLUDED_TICKERS = {"SMLT", "LSRG"}

# Порог подозрения на сплит/корректировку.
SPLIT_SUSPECT_PCT = 40.0

# Параметры гипотез.
MAX_STREAK = 5
VOLUME_LOOKBACK = 20
VOLUME_RATIO_THRESHOLD = 1.5
STRONG_DAY_PCT = 3.0

# Минимум других бумаг первого эшелона для расчёта бенчмарка.
MIN_BENCHMARK_TICKERS = 5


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


def prepare_data(df: pd.DataFrame) -> pd.DataFrame:
    """Фильтрует universum, будние дни и разбивает ряды на сегменты."""
    df = df.copy()
    df["tradedate"] = pd.to_datetime(df["tradedate"])

    universe = set(FIRST_ECHELON) - EXCLUDED_TICKERS
    df = df[df["secid"].isin(universe)].copy()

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
    """Добавляет причинные признаки без использования будущих данных."""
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

    # Подозрение на сплит/корректировку.
    df["split_suspect"] = (
        df["ret_1d"].abs() * 100.0 > SPLIT_SUSPECT_PCT
    )

    return df


def add_future_returns(df: pd.DataFrame) -> pd.DataFrame:
    """Будущая доходность строго внутри того же сегмента."""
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
    """Помечает события по сериям и силе дня с объёмом."""
    df = df.copy()

    df["strong_day"] = df["ret_1d"] * 100.0 >= STRONG_DAY_PCT
    df["high_volume"] = df["volume_ratio"] >= VOLUME_RATIO_THRESHOLD

    base_valid = (
        df["fwd_close_to_close"].notna()
        & df["volume_shares"].notna()
        & (df["volume_shares"] > 0)
        & df["value_rub"].notna()
        & (df["value_rub"] > 0)
        & ~df["split_suspect"]
    )

    for streak in range(1, MAX_STREAK + 1):
        df[f"event_streak_{streak}"] = (
            base_valid & (df["up_streak"] == streak)
        )

    df["event_strong_high_volume"] = (
        base_valid & df["strong_day"] & df["high_volume"]
    )

    df["event_strong_normal_volume"] = (
        base_valid & df["strong_day"] & ~df["high_volume"]
    )

    return df


def add_cross_sectional_benchmark(df: pd.DataFrame) -> pd.DataFrame:
    """
    Для каждой бумаги и даты считает бенчмарк:
    среднюю доходность других акций первого эшелона в тот же день.

    Сама бумага исключается из собственного бенчмарка.
    """
    df = df.copy()

    valid = df[
        df["fwd_close_to_close"].notna()
        & ~df["split_suspect"]
    ].copy()

    benchmark = (
        valid.groupby("tradedate")["fwd_close_to_close"]
        .agg(
            benchmark_tickers="count",
            benchmark_mean_return="mean",
        )
        .reset_index()
    )

    df = df.merge(
        benchmark,
        on="tradedate",
        how="left",
    )

    # Исключаем саму бумагу из бенчмарка.
    df["benchmark_mean_return_ex_self"] = np.where(
        df["benchmark_tickers"] > 1,
        (
            df["benchmark_mean_return"] * df["benchmark_tickers"]
            - df["fwd_close_to_close"]
        )
        / (df["benchmark_tickers"] - 1),
        np.nan,
    )

    df["benchmark_others_count"] = df["benchmark_tickers"] - 1

    df["excess_close_to_close"] = np.where(
        df["benchmark_others_count"] >= MIN_BENCHMARK_TICKERS,
        df["fwd_close_to_close"]
        - df["benchmark_mean_return_ex_self"],
        np.nan,
    )

    return df


def build_per_ticker_results(df: pd.DataFrame) -> pd.DataFrame:
    """Считает статистику отдельно по каждому тикеру и гипотезе."""
    hypotheses = [
        "event_streak_1",
        "event_streak_2",
        "event_streak_3",
        "event_streak_4",
        "event_streak_5",
        "event_strong_high_volume",
        "event_strong_normal_volume",
    ]

    rows = []

    for ticker, ticker_df in df.groupby("secid"):
        for hypothesis in hypotheses:
            events = ticker_df[
                ticker_df[hypothesis]
                & ticker_df["excess_close_to_close"].notna()
            ].copy()

            if events.empty:
                continue

            daily = (
                events.groupby("tradedate")["excess_close_to_close"]
                .mean()
                .reset_index(name="daily_mean_excess")
            )

            days = len(daily)
            mean_excess = daily["daily_mean_excess"].mean()
            std_excess = daily["daily_mean_excess"].std()

            t_day = (
                mean_excess / std_excess * np.sqrt(days)
                if days > 1 and std_excess > 0
                else np.nan
            )

            rows.append(
                {
                    "secid": ticker,
                    "hypothesis": hypothesis,
                    "events": len(events),
                    "days": days,
                    "mean_excess_pct": mean_excess * 100.0,
                    "median_excess_pct": events[
                        "excess_close_to_close"
                    ].median()
                    * 100.0,
                    "up_rate_pct": events["next_is_up"].mean() * 100.0,
                    "mean_raw_fwd_pct": events[
                        "fwd_close_to_close"
                    ].mean()
                    * 100.0,
                    "t_day": t_day,
                    "first_event_date": events["tradedate"].min(),
                    "last_event_date": events["tradedate"].max(),
                }
            )

    return pd.DataFrame(rows)


def main() -> int:
    LOG_TXT.write_text("", encoding="utf-8")

    if not DB_PATH.exists():
        log(f"ОШИБКА: база не найдена: {DB_PATH.resolve()}")
        return 1

    log(f"Читаю базу: {DB_PATH.resolve()}")

    df = load_data()
    log(f"Загружено строк: {len(df)}")

    df = prepare_data(df)
    log(f"После фильтра первого эшелона и будних дней: {len(df)} строк")
    log(f"Тикеров в анализе: {df['secid'].nunique()}")

    df = add_features(df)
    df = add_future_returns(df)
    df = mark_events(df)
    df = add_cross_sectional_benchmark(df)

    results = build_per_ticker_results(df)

    if results.empty:
        log("ОШИБКА: не сформировано ни одного события с бенчмарком.")
        return 1

    results.to_csv(PER_TICKER_CSV, index=False, encoding="utf-8-sig")
    log(f"Сохранено: {PER_TICKER_CSV.resolve()}")

    # Сводка по гипотезам: агрегат по всем бумагам первого эшелона.
    summary = (
        results.groupby("hypothesis")
        .agg(
            tickers=("secid", "nunique"),
            events=("events", "sum"),
            days_total=("days", "sum"),
            median_ticker_mean_excess_pct=(
                "mean_excess_pct",
                "median",
            ),
            tickers_negative=("mean_excess_pct", lambda x: (x < 0).sum()),
            tickers_positive=("mean_excess_pct", lambda x: (x > 0).sum()),
        )
        .reset_index()
    )

    summary.to_csv(SUMMARY_CSV, index=False, encoding="utf-8-sig")
    log(f"Сохранено: {SUMMARY_CSV.resolve()}")

    log("Готово. База данных не изменялась.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
