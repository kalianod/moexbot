from pathlib import Path
import sqlite3

import numpy as np
import pandas as pd

DB_PATH = Path("/home/kalian/moexbot/futoi.db")
OUT = Path("/home/kalian/moexbot/audit_yur")
OUT.mkdir(parents=True, exist_ok=True)

STEP = pd.Timedelta(minutes=5)
SHIFTS = [-10, -5, 0, 5, 10]

pd.set_option("display.max_columns", None)
pd.set_option("display.width", 240)


def save(df, name):
    df.to_csv(OUT / name, index=False)


def parse_dt(date, time):
    values = (
        date.astype("string").str.strip()
        + " "
        + time.astype("string").str.strip()
    )

    result = pd.to_datetime(
        values,
        format="%Y-%m-%d %H:%M:%S.%f",
        errors="coerce"
    )

    missing = result.isna()
    if missing.any():
        result.loc[missing] = pd.to_datetime(
            values.loc[missing],
            format="%Y-%m-%d %H:%M:%S",
            errors="coerce"
        )

    return result


def compare_volumes(ts, candles, shift_minutes):
    left = ts[["symbol", "ts_time", "vol"]].copy()
    left["bar_start"] = (
        left["ts_time"] + pd.Timedelta(minutes=shift_minutes)
    )

    right = candles[["symbol", "bar_start", "volume"]]
    matched = left.merge(
        right,
        on=["symbol", "bar_start"],
        how="inner",
        validate="one_to_one"
    )

    matched["shift_minutes"] = shift_minutes
    matched["vol_match"] = np.isclose(
        matched["vol"],
        matched["volume"],
        rtol=0,
        atol=0,
        equal_nan=False
    )
    return matched


uri = DB_PATH.resolve().as_uri() + "?mode=ro"
with sqlite3.connect(uri, uri=True) as conn:
    ts = pd.read_sql_query("""
        SELECT symbol, tradedate, tradetime,
               vol, vol_b, vol_s, oi_open, oi_close, d_oi
        FROM tradestats_data
    """, conn)

    candles = pd.read_sql_query("""
        SELECT symbol, begin, open, high, low, close, volume, period
        FROM candles_cache
    """, conn)

    oi = pd.read_sql_query("""
        SELECT id, symbol, ticker, clgroup,
               tradedate, tradetime,
               trade_session_date, sess_id, seqnum,
               pos, pos_long, pos_short, systime
        FROM futoi_data
        WHERE clgroup='YUR'
    """, conn)

ts["ts_time"] = parse_dt(ts["tradedate"], ts["tradetime"])
candles["bar_start"] = pd.to_datetime(candles["begin"], errors="coerce")
oi["dt"] = parse_dt(oi["tradedate"], oi["tradetime"])

for name, df, field in [
    ("tradestats", ts, "ts_time"),
    ("candles", candles, "bar_start"),
    ("futoi", oi, "dt"),
]:
    invalid = df[df[field].isna()]
    save(invalid, f"{name}_invalid_time.csv")
    if not invalid.empty:
        raise SystemExit(
            f"{name}: найдены неразобранные даты. "
            f"Смотрите {OUT / (name + '_invalid_time.csv')}"
        )

excluded_candles = candles[
    ~candles["period"].eq("5min")
].copy()
save(excluded_candles, "candles_excluded_period.csv")
candles = candles[candles["period"].eq("5min")].copy()

for name, df, keys in [
    ("tradestats", ts, ["symbol", "ts_time"]),
    ("candles", candles, ["symbol", "bar_start"]),
    ("futoi", oi, ["symbol", "clgroup", "dt"]),
]:
    duplicate = df[df.duplicated(keys, keep=False)].sort_values(keys)
    save(duplicate, f"{name}_duplicates.csv")
    if not duplicate.empty:
        raise SystemExit(
            f"{name}: дубли ключей. Автоматически не удаляю. "
            f"Смотрите {OUT / (name + '_duplicates.csv')}"
        )

print("\n=== ОБЪЁМ ИСТОРИИ ===")
print(f"TradeStats: {len(ts)}")
print(f"Свечи 5min: {len(candles)}")
print(f"FUTOI YUR: {len(oi)}")

all_comparisons = [
    compare_volumes(ts, candles, shift)
    for shift in SHIFTS
]
comparison = pd.concat(all_comparisons, ignore_index=True)

summary = (
    comparison.groupby("shift_minutes", as_index=False)
    .agg(
        matched_rows=("vol_match", "size"),
        exact_volume_matches=("vol_match", "sum")
    )
)
summary["volume_match_pct"] = (
    100 * summary["exact_volume_matches"]
    / summary["matched_rows"]
)

print("\n=== ПРОВЕРКА СДВИГОВ ===")
print("bar_start = TradeStats time + shift_minutes")
print(summary.to_string(index=False))
save(summary, "shift_summary.csv")

comparison["date"] = comparison["bar_start"].dt.strftime("%Y-%m-%d")
daily = (
    comparison.groupby(
        ["symbol", "date", "shift_minutes"], as_index=False
    )
    .agg(
        matched_rows=("vol_match", "size"),
        exact_volume_matches=("vol_match", "sum")
    )
)
daily["volume_match_pct"] = (
    100 * daily["exact_volume_matches"] / daily["matched_rows"]
)
save(daily, "shift_by_symbol_day.csv")

# Нормализация-кандидат по установленному в примере сдвигу.
# До проверки отчёта это не глобально доказанное правило.
ts["bar_end"] = ts["ts_time"]
ts["bar_start"] = ts["bar_end"] - STEP

aligned = ts.merge(
    candles[[
        "symbol", "bar_start",
        "open", "high", "low", "close", "volume"
    ]],
    on=["symbol", "bar_start"],
    how="outer",
    validate="one_to_one",
    indicator="candle_join"
)
aligned["volume_match"] = (
    aligned["candle_join"].eq("both")
    & np.isclose(
        aligned["vol"],
        aligned["volume"],
        rtol=0,
        atol=0,
        equal_nan=False
    )
)

save(
    aligned[~aligned["volume_match"]],
    "volume_or_time_mismatches.csv"
)

oi = oi.sort_values(["symbol", "clgroup", "dt", "id"]).copy()
groups = oi.groupby(["symbol", "clgroup"], sort=False)

oi["prev_dt"] = groups["dt"].shift()
oi["prev_sess_id"] = groups["sess_id"].shift()
oi["gap_minutes"] = (oi["dt"] - oi["prev_dt"]).dt.total_seconds() / 60

oi["long_contracts"] = oi["pos_long"]
oi["short_contracts"] = -oi["pos_short"]
oi["gross_positions"] = oi["long_contracts"] + oi["short_contracts"]
oi["net_position"] = oi["long_contracts"] - oi["short_contracts"]

oi["delta_long"] = groups["pos_long"].diff()
oi["delta_short_raw"] = groups["pos_short"].diff()
oi["delta_short"] = -oi["delta_short_raw"]
oi["delta_gross"] = oi["delta_long"] + oi["delta_short"]
oi["delta_net"] = oi["delta_long"] - oi["delta_short"]

oi["valid_signs"] = oi["pos_long"].ge(0) & oi["pos_short"].le(0)
oi["valid_5m"] = oi["gap_minutes"].eq(5)
oi["same_session"] = (
    oi["sess_id"].notna()
    & oi["prev_sess_id"].notna()
    & oi["sess_id"].eq(oi["prev_sess_id"])
)
oi["valid_interval"] = (
    oi["valid_signs"] & oi["valid_5m"] & oi["same_session"]
)

oi["pos_residual"] = oi["pos"] - oi["net_position"]
save(oi, "futoi_yur_normalized.csv")
save(oi[~oi["valid_interval"]], "futoi_invalid_intervals.csv")
save(
    oi[oi["pos_residual"].notna() & oi["pos_residual"].ne(0)],
    "futoi_pos_residuals.csv"
)

oi["bar_start"] = oi["prev_dt"]
oi["bar_end"] = oi["dt"]

oi_cols = [
    "symbol", "bar_start", "bar_end", "ticker",
    "delta_long", "delta_short_raw", "delta_short",
    "delta_gross", "delta_net", "gap_minutes",
    "valid_interval", "pos_residual"
]

normalized = aligned.merge(
    oi[oi["valid_interval"]][oi_cols],
    on=["symbol", "bar_start", "bar_end"],
    how="left",
    validate="one_to_one",
    indicator="futoi_join"
)

normalized["data_ok"] = (
    normalized["volume_match"]
    & normalized["futoi_join"].eq("both")
)
normalized["delta"] = normalized["vol_b"] - normalized["vol_s"]
normalized["delta_share_pct"] = (
    100 * normalized["delta"]
    / normalized["vol"].where(normalized["vol"] > 0)
)
normalized["bar_return_bp"] = (
    10000 * (normalized["close"] / normalized["open"] - 1)
)

# Нейтральная классификация структуры изменения позиций.
normalized["position_structure"] = "unclassified"

conditions = [
    normalized["delta_long"].gt(0) & normalized["delta_short"].gt(0),
    normalized["delta_long"].gt(0) & normalized["delta_short"].lt(0),
    normalized["delta_long"].lt(0) & normalized["delta_short"].gt(0),
    normalized["delta_long"].lt(0) & normalized["delta_short"].lt(0),
]
labels = [
    "both_sides_expansion",
    "long_up_short_down",
    "long_down_short_up",
    "both_sides_contraction",
]

normalized["position_structure"] = np.select(
    conditions, labels, default="mixed_or_unchanged"
)
normalized.loc[
    ~normalized["data_ok"], "position_structure"
] = "invalid_data"

save(normalized, "normalized_history_candidate.csv")

print("\n=== КАЧЕСТВО НОРМАЛИЗАЦИИ-КАНДИДАТА ===")
print(f"Всего строк: {len(normalized)}")
print(f"Совпал объём свечи и TradeStats: {int(normalized['volume_match'].sum())}")
print(f"Есть корректный интервал FUTOI: {int(normalized['futoi_join'].eq('both').sum())}")
print(f"data_ok: {int(normalized['data_ok'].sum())}")

target = normalized[
    normalized["symbol"].eq("SiZ6")
    & normalized["bar_start"].between(
        "2026-10-16 16:30:00", "2026-10-16 17:10:00"
    )
].sort_values("bar_start")

cols = [
    "symbol", "bar_start", "bar_end",
    "open", "high", "low", "close",
    "vol", "volume", "volume_match",
    "delta", "d_oi",
    "delta_long", "delta_short", "delta_gross", "delta_net",
    "position_structure", "data_ok"
]

print("\n=== SiZ6: 16 ОКТЯБРЯ, КОНТРОЛЬНЫЙ УЧАСТОК ===")
print(target[cols].to_string(index=False))

print("\n=== СТРУКТУРА ПОЗИЦИЙ: ТОЛЬКО data_ok ===")
print(
    normalized.loc[normalized["data_ok"], "position_structure"]
    .value_counts()
    .to_string()
)

print(f"\nОтчёты сохранены: {OUT}")
print("SQLite не изменялась.")
