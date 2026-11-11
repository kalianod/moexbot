import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd


STEP = pd.Timedelta(minutes=5)


def parse_dt(values):
    values = values.astype("string").str.strip()

    result = pd.to_datetime(
        values,
        format="%Y-%m-%d %H:%M:%S.%f",
        errors="coerce",
    )

    missing = result.isna()
    if missing.any():
        result.loc[missing] = pd.to_datetime(
            values.loc[missing],
            format="%Y-%m-%d %H:%M:%S",
            errors="coerce",
        )

    if result.isna().any():
        sample = values.loc[result.isna()].head(10).to_list()
        raise ValueError(f"Неразобранные даты: {sample}")

    return result


def source_dt(df):
    return parse_dt(
        df["tradedate"].astype("string")
        + " "
        + df["tradetime"].astype("string")
    )


def save(df, folder, name):
    df.to_csv(folder / name, index=False)


def assert_unique(df, keys, label):
    duplicates = df[df.duplicated(keys, keep=False)]
    if not duplicates.empty:
        raise ValueError(
            f"{label}: дубли ключа {keys}. "
            f"Количество строк: {len(duplicates)}"
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--db",
        default="/home/kalian/moexbot/futoi.db",
    )
    parser.add_argument("--symbol", default="SiZ6")
    parser.add_argument("--start", default="2026-10-15")
    parser.add_argument("--end", default="2026-10-30")
    parser.add_argument("--timezone", default="UNCONFIRMED")
    args = parser.parse_args()

    start = pd.Timestamp(args.start).normalize()
    end = pd.Timestamp(args.end).normalize() + pd.Timedelta(days=1)

    if start >= end:
        raise ValueError("Некорректный диапазон дат")

    db = Path(args.db).resolve()
    if not db.is_file():
        raise FileNotFoundError(db)

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S_%fZ"
    )
    out = (
        Path(__file__).resolve().parent
        / "datasets"
        / run_id
    )
    out.mkdir(parents=True)

    # Запас нужен для предыдущего FUTOI-снимка
    # и сопоставления баров на границах диапазона.
    load_start = (start - pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    load_end = (end + pd.Timedelta(days=1)).strftime("%Y-%m-%d")

    uri = db.as_uri() + "?mode=ro"

    with sqlite3.connect(uri, uri=True, timeout=30) as conn:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")

        ts = pd.read_sql_query("""
            SELECT *
            FROM tradestats_data
            WHERE symbol=?
              AND tradedate >= ?
              AND tradedate < ?
        """, conn, params=[args.symbol, load_start, load_end])

        candles = pd.read_sql_query("""
            SELECT *
            FROM candles_cache
            WHERE symbol=?
              AND begin >= ?
              AND begin < ?
              AND period='5min'
        """, conn, params=[args.symbol, load_start, load_end])

        oi = pd.read_sql_query("""
            SELECT *
            FROM futoi_data
            WHERE symbol=?
              AND clgroup='YUR'
              AND tradedate >= ?
              AND tradedate < ?
        """, conn, params=[args.symbol, load_start, load_end])

        events = pd.read_sql_query("""
            SELECT *
            FROM yur_limit_absorption
            WHERE symbol=?
              AND bar_ts >= ?
              AND bar_ts < ?
            ORDER BY bar_ts
        """, conn, params=[
            args.symbol,
            start.strftime("%Y-%m-%d"),
            end.strftime("%Y-%m-%d"),
        ])

        conn.rollback()

    if ts.empty or candles.empty or oi.empty:
        raise ValueError("Один из основных источников пуст")

    ts["source_ts_time"] = source_dt(ts)
    ts["bar_end"] = ts["source_ts_time"]
    ts["bar_start"] = ts["bar_end"] - STEP

    candles["bar_start"] = parse_dt(candles["begin"])
    candles["bar_end"] = candles["bar_start"] + STEP

    oi["dt"] = source_dt(oi)

    assert_unique(ts, ["symbol", "bar_start"], "TradeStats")
    assert_unique(candles, ["symbol", "bar_start"], "Candles")

    keys = ["symbol", "clgroup", "dt"]
    payload = [
        col for col in [
            "ticker", "sess_id", "seqnum", "pos",
            "pos_long", "pos_short",
            "pos_long_num", "pos_short_num",
            "trade_session_date",
        ]
        if col in oi.columns
    ]

    duplicate_rows = oi[
        oi.duplicated(keys, keep=False)
    ].copy()
    save(duplicate_rows, out, "futoi_duplicate_rows.csv")

    if not duplicate_rows.empty:
        differences = (
            duplicate_rows.groupby(keys, dropna=False)[payload]
            .nunique(dropna=False)
        )
        conflicts = differences[
            differences.gt(1).any(axis=1)
        ]

        if not conflicts.empty:
            save(
                conflicts.reset_index(),
                out,
                "futoi_duplicate_conflicts.csv",
            )
            raise ValueError(
                "Есть конфликтующие дубли FUTOI. "
                f"Отчёт: {out}"
            )

    oi["source_copy_count"] = (
        oi.groupby(keys, dropna=False)["id"].transform("size")
    )

    oi = (
        oi.sort_values(["symbol", "clgroup", "dt", "systime", "id"])
        .drop_duplicates(keys, keep="first")
        .copy()
    )

    groups = oi.groupby(["symbol", "clgroup"], sort=False)

    oi["prev_dt"] = groups["dt"].shift()
    oi["prev_sess_id"] = groups["sess_id"].shift()

    oi["gap_minutes"] = (
        oi["dt"] - oi["prev_dt"]
    ).dt.total_seconds() / 60

    oi["same_session"] = (
        oi["sess_id"].notna()
        & oi["prev_sess_id"].notna()
        & oi["sess_id"].eq(oi["prev_sess_id"])
    )

    oi["valid_signs"] = (
        oi["pos_long"].notna()
        & oi["pos_short"].notna()
        & oi["pos_long"].ge(0)
        & oi["pos_short"].le(0)
    )

    oi["delta_long"] = groups["pos_long"].diff()
    oi["delta_short_raw"] = groups["pos_short"].diff()
    oi["delta_short"] = -oi["delta_short_raw"]
    oi["delta_gross"] = (
        oi["delta_long"] + oi["delta_short"]
    )
    oi["delta_net"] = (
        oi["delta_long"] - oi["delta_short"]
    )

    oi["exact_5m"] = (
        oi["gap_minutes"].eq(5)
        & oi["same_session"]
        & oi["valid_signs"]
    )

    oi["position_structure"] = np.select(
        [
            oi["delta_long"].gt(0) & oi["delta_short"].gt(0),
            oi["delta_long"].gt(0) & oi["delta_short"].lt(0),
            oi["delta_long"].lt(0) & oi["delta_short"].gt(0),
            oi["delta_long"].lt(0) & oi["delta_short"].lt(0),
        ],
        [
            "both_sides_expansion",
            "long_up_short_down",
            "long_down_short_up",
            "both_sides_contraction",
        ],
        default="mixed_or_unchanged",
    )
    oi.loc[
        ~oi["exact_5m"], "position_structure"
    ] = "nonstandard_interval"

    oi_in_range = oi[
        oi["dt"].ge(start) & oi["dt"].lt(end)
    ].copy()
    save(oi_in_range, out, "futoi_yur_intervals.csv")

    # Сохраняем исходные названия TradeStats с префиксом.
    ts_columns = [
        col for col in [
            "vol", "vol_b", "vol_s", "disb",
            "val_b", "val_s", "trades_b", "trades_s",
            "oi_open", "oi_close", "d_oi",
        ]
        if col in ts.columns
    ]
    ts_part = ts[
        ["symbol", "bar_start", "bar_end", "source_ts_time"]
        + ts_columns
    ].rename(columns={col: f"ts_{col}" for col in ts_columns})

    candle_part = candles[
        [
            "symbol", "bar_start", "bar_end",
            "open", "high", "low", "close", "volume",
        ]
    ].rename(columns={"volume": "candle_volume"})

    bars = ts_part.merge(
        candle_part,
        on=["symbol", "bar_start", "bar_end"],
        how="outer",
        validate="one_to_one",
        indicator="source_join",
    )

    bars = bars[
        bars["bar_start"].ge(start)
        & bars["bar_start"].lt(end)
    ].copy()

    bars["volume_match"] = (
        bars["source_join"].eq("both")
        & np.isclose(
            bars["ts_vol"],
            bars["candle_volume"],
            rtol=0,
            atol=0,
            equal_nan=False,
        )
    )

    bars["volume_arithmetic_ok"] = (
        bars[["ts_vol", "ts_vol_b", "ts_vol_s"]]
        .notna().all(axis=1)
        & bars[["ts_vol", "ts_vol_b", "ts_vol_s"]]
        .ge(0).all(axis=1)
        & bars["ts_vol"].eq(
            bars["ts_vol_b"] + bars["ts_vol_s"]
        )
    )

    bars["oi_arithmetic_ok"] = (
        bars[["ts_d_oi", "ts_oi_open", "ts_oi_close"]]
        .notna().all(axis=1)
        & bars["ts_d_oi"].eq(
            bars["ts_oi_close"] - bars["ts_oi_open"]
        )
    )

    bars["price_ok"] = (
        bars[["open", "high", "low", "close", "candle_volume"]]
        .notna().all(axis=1)
        & bars[["open", "high", "low", "close"]]
        .gt(0).all(axis=1)
        & bars["candle_volume"].ge(0)
        & bars["high"].ge(
            bars[["open", "close", "low"]].max(axis=1)
        )
        & bars["low"].le(
            bars[["open", "close", "high"]].min(axis=1)
        )
    )

    # Только точное совпадение границ интервала FUTOI.
    oi_part = oi[oi["exact_5m"]].copy()
    oi_part["bar_start"] = oi_part["prev_dt"]
    oi_part["bar_end"] = oi_part["dt"]

    oi_features = [
        "ticker", "delta_long", "delta_short_raw",
        "delta_short", "delta_gross", "delta_net",
        "position_structure", "gap_minutes",
        "source_copy_count", "systime",
    ]

    oi_part = oi_part[
        ["symbol", "bar_start", "bar_end"] + oi_features
    ].rename(columns={
        col: f"diagnostic_yur_{col}"
        for col in oi_features
    })

    bars = bars.merge(
        oi_part,
        on=["symbol", "bar_start", "bar_end"],
        how="left",
        validate="one_to_one",
        indicator="futoi_join",
    )

    bars["strict_features_ok"] = (
        bars["price_ok"]
        & bars["volume_match"]
        & bars["volume_arithmetic_ok"]
        & bars["oi_arithmetic_ok"]
        & bars["futoi_join"].eq("both")
    )

    bars["delta"] = bars["ts_vol_b"] - bars["ts_vol_s"]
    positive_volume = bars["ts_vol"].where(
        bars["ts_vol"].gt(0)
    )
    bars["delta_share_signed_pct"] = (
        100 * bars["delta"] / positive_volume
    )
    bars["bar_return_bp"] = (
        10000 * (bars["close"] / bars["open"] - 1)
    )

    bars = bars.sort_values(["symbol", "bar_start"]).copy()
    save(bars, out, "bars_normalized.csv")
    save(
        bars[~bars["strict_features_ok"]],
        out,
        "bars_quality_exceptions.csv",
    )

    if events.empty:
        event_result = events.copy()
    else:
        events["signal_time"] = parse_dt(events["bar_ts"])

        # Рабочие признаки не подменяем диагностическими.
        events = events.rename(columns={
            col: f"stored_{col}"
            for col in events.columns
            if col not in ["symbol", "signal_time"]
        })

        event_result = events.copy()

        attachments = [
            "bar_start", "bar_end",
            "open", "high", "low", "close",
            "ts_vol", "volume_match",
            "price_ok", "strict_features_ok",
        ]

        # Вариант 1: bar_ts сигнала обозначает конец бара.
        by_end = bars[
            ["symbol"] + attachments
        ].copy()
        by_end["signal_time"] = by_end["bar_end"]
        by_end = by_end.rename(columns={
            col: f"as_end_{col}" for col in attachments
        })

        event_result = event_result.merge(
            by_end,
            on=["symbol", "signal_time"],
            how="left",
            validate="many_to_one",
        )

        # Вариант 2: bar_ts сигнала обозначает начало бара.
        by_start = bars[
            ["symbol"] + attachments
        ].copy()
        by_start["signal_time"] = by_start["bar_start"]
        by_start = by_start.rename(columns={
            col: f"as_start_{col}" for col in attachments
        })

        event_result = event_result.merge(
            by_start,
            on=["symbol", "signal_time"],
            how="left",
            validate="many_to_one",
        )

        if "stored_volume" in event_result.columns:
            for mode in ["as_end", "as_start"]:
                event_result[f"{mode}_stored_volume_match"] = (
                    event_result["stored_volume"].notna()
                    & event_result[f"{mode}_ts_vol"].notna()
                    & np.isclose(
                        event_result["stored_volume"],
                        event_result[f"{mode}_ts_vol"],
                        rtol=0,
                        atol=0,
                        equal_nan=False,
                    )
                )

        if "stored_close_price" in event_result.columns:
            for mode in ["as_end", "as_start"]:
                event_result[f"{mode}_stored_close_match"] = (
                    event_result["stored_close_price"].notna()
                    & event_result[f"{mode}_close"].notna()
                    & np.isclose(
                        event_result["stored_close_price"],
                        event_result[f"{mode}_close"],
                        rtol=0,
                        atol=0,
                        equal_nan=False,
                    )
                )

    save(event_result, out, "events_existing.csv")

    manifest = {
        "run_id": run_id,
        "symbol": args.symbol,
        "start": str(start),
        "end_exclusive": str(end),
        "source_timezone": args.timezone,
        "tradestats_label": "bar_end",
        "candle_label": "bar_start",
        "tradestats_to_candle_shift_minutes": -5,
        "futoi_policy": "exact_5m_same_session_no_rounding",
        "duplicate_policy": (
            "collapse_only_identical_payload_earliest_systime"
        ),
        "signal_time_semantics": "UNCONFIRMED_BOTH_VARIANTS_SAVED",
        "signal_availability": "UNCONFIRMED",
        "source_database_modified": False,
        "bars": len(bars),
        "price_ok_bars": int(bars["price_ok"].sum()),
        "volume_match_bars": int(bars["volume_match"].sum()),
        "strict_features_ok_bars": int(
            bars["strict_features_ok"].sum()
        ),
        "existing_events": len(event_result),
    }

    (out / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print("\n=== НОРМАЛИЗОВАННЫЕ БАРЫ ===")
    print(f"Всего: {len(bars)}")
    print(f"Корректный OHLCV: {int(bars['price_ok'].sum())}")
    print(f"Совпадение объёмов: {int(bars['volume_match'].sum())}")
    print(f"Точный FUTOI: {int(bars['futoi_join'].eq('both').sum())}")
    print(
        "Строгий набор всех признаков: "
        f"{int(bars['strict_features_ok'].sum())}"
    )

    print("\n=== СОХРАНЁННЫЕ СОБЫТИЯ ===")
    print(f"Всего: {len(event_result)}")

    if not event_result.empty:
        comparison_cols = [
            col for col in event_result.columns
            if col.endswith("_stored_volume_match")
            or col.endswith("_stored_close_match")
        ]
        for col in comparison_cols:
            print(f"{col}: {int(event_result[col].sum())}")

    print("\n=== КОНТРОЛЬ: 16 ОКТЯБРЯ, БАР 16:50 ===")
    control = bars[
        bars["bar_start"].eq(pd.Timestamp("2026-10-16 16:50:00"))
    ]
    cols = [
        "bar_start", "bar_end",
        "open", "high", "low", "close",
        "ts_vol", "candle_volume", "ts_d_oi",
        "diagnostic_yur_delta_long",
        "diagnostic_yur_delta_short",
        "diagnostic_yur_delta_gross",
        "diagnostic_yur_delta_net",
        "strict_features_ok",
    ]
    print(control[cols].to_string(index=False))

    print(f"\nНабор сохранён: {out}")
    print("Рабочая БД и рабочие файлы не изменены.")


if __name__ == "__main__":
    main()
