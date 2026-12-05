# -*- coding: utf-8 -*-
"""
streak_build_events.py
Первичный event study гипотезы: продолжение после серий дневного роста.

Скрипт ТОЛЬКО читает futoi.db и создаёт новые CSV-файлы с префиксом streak_.
Он не изменяет, не удаляет и не перезагружает данные в базе.

Вход: таблица volume_analyze_daily.
Выход:
- streak_events_v1.csv — все события с признаками и будущей доходностью
- streak_summary_by_streak_v1.csv — агрегаты по длине серии
- streak_summary_strong_v1.csv — агрегаты по силе последнего дня и объёму
- streak_liquidity_distribution_v1.csv — распределение ликвидности
- streak_build_log_v1.txt — журнал выполнения
"""

import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd

DB_PATH = Path("futoi.db")
EVENTS_CSV = Path("streak_events_v1.csv")
SUMMARY_STREAK_CSV = Path("streak_summary_by_streak_v1.csv")
SUMMARY_STRONG_CSV = Path("streak_summary_strong_v1.csv")
LIQUIDITY_CSV = Path("streak_liquidity_distribution_v1.csv")
LOG_TXT = Path("streak_build_log_v1.txt")

# Индексы и ETF не включаем в сигнальный universum акций.
# MCFTR оставляем в данных как ориентир рынка, но не как торгуемую акцию.
EXCLUDED_SECIDS = {"IMOEX2", "MCFTR", "SMLT"}

# Порог подозрения на сплит, редомициляцию или ошибку данных.
# Это не утверждение, что это точно сплит: только флаг для исключения из расчёта.
SPLIT_SUSPECT_PCT = 40.0

# Длина серии роста, которую отдельно проверяем.
MAX_STREAK = 5

# Порог объёма относительно медианы предыдущих 20 торговых баров.
VOLUME_RATIO_THRESHOLD = 1.5

# Порог силы последнего дня роста.
STRONG_DAY_PCT = 3.0

# Минимальное число предыдущих баров для расчёта медианы объёма.
VOLUME_LOOKBACK = 20


def log(message: str) -> None:
    print(message)
    with LOG_TXT.open("a", encoding="utf-8") as f:
        f.write(message + "\n")


def load_data() -> pd.DataFrame:
    """Читает дневные бары из SQLite без изменения базы."""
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
    """
    Готовит данные:
    - исключает индексы/ETF из сигнального universum;
    - оставляет только будние даты;
    - режет ряд каждого тикера на непрерывные сегменты.
    """
    df = df.copy()
    df["tradedate"] = pd.to_datetime(df["tradedate"])

    # Исключаем индексы и ETF из сигналов.
    df = df[~df["secid"].isin(EXCLUDED_SECIDS)].copy()

    # Оставляем только будние дни: Пн-Пт.
    df["weekday"] = df["tradedate"].dt.weekday
    df = df[df["weekday"] < 5].copy()

    df = df.sort_values(["secid", "tradedate"]).reset_index(drop=True)

    # Сегмент = непрерывный участок истории тикера.
    # Разрыв более 10 календарных дней начинает новый сегмент.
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
    """
    Добавляет только причинные признаки:
    все скользящие величины считаются по предыдущим барам, без будущего.
    """
    df = df.copy()

    grouped = df.groupby(["secid", "segment"], sort=False)

    # Предыдущее закрытие внутри того же сегмента.
    df["prev_close"] = grouped["close"].shift(1)

    # Дневная доходность.
    df["ret_1d"] = df["close"] / df["prev_close"] - 1.0

    # Признак роста дня.
    df["is_up_day"] = df["ret_1d"] > 0

    # Длина текущей серии роста.
    # Если день не рост — серия обнуляется.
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

    # Причинное отношение объёма:
    # медиана value_rub за предыдущие 20 баров, без текущего дня.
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

    # Положение закрытия внутри дневного диапазона.
    price_range = df["high"] - df["low"]
    df["close_location"] = np.where(
        price_range > 0,
        (df["close"] - df["low"]) / price_range,
        np.nan,
    )

    # Флаг подозрения на сплит/корректировку внутри сегмента.
    df["split_suspect"] = (
        df["ret_1d"].abs() * 100.0 > SPLIT_SUSPECT_PCT
    )

    return df


def add_future_returns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Добавляет будущую доходность строго внутри того же сегмента.
    Это предотвращает фиктивные доходности через разрывы данных.
    """
    df = df.copy()
    grouped = df.groupby(["secid", "segment"], sort=False)

    # Доходность следующего торгового бара от close до close.
    df["next_close"] = grouped["close"].shift(-1)
    df["fwd_close_to_close"] = df["next_close"] / df["close"] - 1.0

    # Доходность следующего торгового бара от его открытия до закрытия.
    df["next_open"] = grouped["open"].shift(-1)
    df["fwd_open_to_close"] = np.where(
        df["next_open"] > 0,
        df["next_close"] / df["next_open"] - 1.0,
        np.nan,
    )

    # Следующий день является ростом или падением.
    df["next_is_up"] = df["fwd_close_to_close"] > 0

    return df


def make_events(df: pd.DataFrame) -> pd.DataFrame:
    """
    Формирует события:
    - только дни с достаточной историей для объёмного фильтра;
    - только дни, для которых есть следующий бар в том же сегменте;
    - исключает дни с некорректным объёмом;
    - исключает дни с подозрением на сплит/корректировку.
    """
    events = df[
        (df["up_streak"] >= 1)
        & (df["up_streak"] <= MAX_STREAK)
        & df["fwd_close_to_close"].notna()
        & df["volume_shares"].notna()
        & (df["volume_shares"] > 0)
        & df["value_rub"].notna()
        & (df["value_rub"] > 0)
        & ~df["split_suspect"]
    ].copy()

    events["streak_bucket"] = events["up_streak"].clip(upper=MAX_STREAK)

    events["strong_day"] = events["ret_1d"] * 100.0 >= STRONG_DAY_PCT
    events["high_volume"] = events["volume_ratio"] >= VOLUME_RATIO_THRESHOLD

    events["condition"] = np.select(
        [
            events["strong_day"] & events["high_volume"],
            events["strong_day"] & ~events["high_volume"],
            ~events["strong_day"] & events["high_volume"],
        ],
        [
            "strong_day_high_volume",
            "strong_day_normal_volume",
            "normal_day_high_volume",
        ],
        default="normal_day_normal_volume",
    )

    return events


def summarize(events: pd.DataFrame, group_cols: list[str]) -> pd.DataFrame:
    """Считает базовые агрегаты по группам событий."""
    result = (
        events.groupby(group_cols, dropna=False)
        .agg(
            events=("secid", "size"),
            tickers=("secid", "nunique"),
            dates=("tradedate", "nunique"),
            up_rate=("next_is_up", "mean"),
            mean_fwd_close_to_close=("fwd_close_to_close", "mean"),
            median_fwd_close_to_close=("fwd_close_to_close", "median"),
            mean_fwd_open_to_close=("fwd_open_to_close", "mean"),
            median_fwd_open_to_close=("fwd_open_to_close", "median"),
            mean_volume_ratio=("volume_ratio", "mean"),
            mean_ret_1d_pct=("ret_1d", lambda x: x.mean() * 100.0),
        )
        .reset_index()
    )

    result["up_rate_pct"] = result["up_rate"] * 100.0
    result["mean_fwd_close_to_close_pct"] = (
        result["mean_fwd_close_to_close"] * 100.0
    )
    result["median_fwd_close_to_close_pct"] = (
        result["median_fwd_close_to_close"] * 100.0
    )
    result["mean_fwd_open_to_close_pct"] = (
        result["mean_fwd_open_to_close"] * 100.0
    )
    result["median_fwd_open_to_close_pct"] = (
        result["median_fwd_open_to_close"] * 100.0
    )

    return result.drop(
        columns=[
            "up_rate",
            "mean_fwd_close_to_close",
            "median_fwd_close_to_close",
            "mean_fwd_open_to_close",
            "median_fwd_open_to_close",
        ]
    )


def main() -> int:
    # Начинаем новый журнал, а не дополняем старый.
    LOG_TXT.write_text("", encoding="utf-8")

    if not DB_PATH.exists():
        log(f"ОШИБКА: база не найдена: {DB_PATH.resolve()}")
        return 1

    log(f"Читаю базу: {DB_PATH.resolve()}")
    df = load_data()
    log(f"Загружено строк: {len(df)}")
    log(f"Уникальных secid: {df['secid'].nunique()}")

    df = prepare_segments(df)
    log(f"После фильтра будних дней и исключения индексов/ETF: {len(df)} строк")
    log(f"Сигнальных тикеров: {df['secid'].nunique()}")

    df = add_features(df)
    df = add_future_returns(df)

    events = make_events(df)
    log(f"Сформировано событий: {len(events)}")

    if events.empty:
        log("ОШИБКА: событий не сформировано. Дальнейший анализ невозможен.")
        return 1

    # Сохраняем события.
    events.to_csv(EVENTS_CSV, index=False, encoding="utf-8-sig")
    log(f"Сохранено: {EVENTS_CSV.resolve()}")

    # Агрегаты по длине серии.
    summary_streak = summarize(events, ["streak_bucket"])
    summary_streak.to_csv(
        SUMMARY_STREAK_CSV, index=False, encoding="utf-8-sig"
    )
    log(f"Сохранено: {SUMMARY_STREAK_CSV.resolve()}")

    # Агрегаты по силе дня и объёму.
    summary_strong = summarize(
        events, ["condition", "strong_day", "high_volume"]
    )
    summary_strong.to_csv(
        SUMMARY_STRONG_CSV, index=False, encoding="utf-8-sig"
    )
    log(f"Сохранено: {SUMMARY_STRONG_CSV.resolve()}")

    # Распределение ликвидности: помогает выбрать разумный фильтр позже.
    liquidity = (
        df[df["value_rub"] > 0]
        .groupby("secid")["value_rub"]
        .median()
        .reset_index(name="median_daily_value_rub")
        .sort_values("median_daily_value_rub", ascending=False)
    )
    liquidity.to_csv(LIQUIDITY_CSV, index=False, encoding="utf-8-sig")
    log(f"Сохранено: {LIQUIDITY_CSV.resolve()}")

    log("Готово. Файлы созданы, база не изменялась.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
