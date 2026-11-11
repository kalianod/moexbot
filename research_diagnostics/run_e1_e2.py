import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd


STEP = pd.Timedelta(minutes=5)

DIRECTIONS = {
    "YUR_SHORT_BUILD": -1,
    "YUR_LIMIT_BUY_ABSORPTION": 1,
}


def parse_time(values):
    return pd.to_datetime(
        values,
        format="ISO8601",
        errors="raise",
    )


def flag(value):
    if pd.isna(value):
        return False
    return str(value).lower() in {"true", "1", "1.0"}


def get_path(indexed, start, horizon_minutes):
    count = horizon_minutes // 5
    times = pd.date_range(start=start, periods=count, freq="5min")
    path = indexed.reindex(times)

    if path["bar_end"].isna().any():
        return None, "MISSING_BARS"

    if not path["price_ok"].map(flag).all():
        return None, "INVALID_PRICE"

    return path, "OK"


def classify_barrier(path, entry_price, distance, direction):
    upper = entry_price + distance
    lower = entry_price - distance

    for bar_start, row in path.iterrows():
        open_price = float(row["open"])

        # Открытие известно раньше внутрибара high/low.
        if open_price >= upper:
            outcome = "UP_FIRST"
            hit_time = bar_start
            time_resolution = "BAR_OPEN"
        elif open_price <= lower:
            outcome = "DOWN_FIRST"
            hit_time = bar_start
            time_resolution = "BAR_OPEN"
        else:
            hit_up = float(row["high"]) >= upper
            hit_down = float(row["low"]) <= lower

            if hit_up and hit_down:
                return {
                    "barrier_outcome": "AMBIGUOUS",
                    "directional_outcome": "AMBIGUOUS",
                    "hit_bar_start": bar_start,
                    "hit_time_resolution": "WITHIN_5M_UNKNOWN_ORDER",
                }

            if hit_up:
                outcome = "UP_FIRST"
            elif hit_down:
                outcome = "DOWN_FIRST"
            else:
                continue

            hit_time = bar_start
            time_resolution = "WITHIN_5M"

        favorable = (
            (direction == 1 and outcome == "UP_FIRST")
            or (direction == -1 and outcome == "DOWN_FIRST")
        )

        return {
            "barrier_outcome": outcome,
            "directional_outcome": (
                "FAVORABLE_FIRST" if favorable else "ADVERSE_FIRST"
            ),
            "hit_bar_start": hit_time,
            "hit_time_resolution": time_resolution,
        }

    return {
        "barrier_outcome": "TIMEOUT",
        "directional_outcome": "TIMEOUT",
        "hit_bar_start": pd.NaT,
        "hit_time_resolution": "NONE",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument(
        "--horizons", nargs="+", type=int,
        default=[5, 15, 30, 60],
    )
    parser.add_argument(
        "--barriers", nargs="+", type=float,
        default=[50, 100],
    )
    parser.add_argument("--entry-delay-minutes", type=int, default=10)
    args = parser.parse_args()

    if any(h <= 0 or h % 5 for h in args.horizons):
        raise ValueError("Горизонты должны быть положительными и кратными 5")

    if (
        args.entry_delay_minutes < 10
        or args.entry_delay_minutes % 5
    ):
        raise ValueError(
            "Для этого консервативного запуска задержка должна "
            "быть не меньше 10 минут и кратна 5."
        )

    if any(b <= 0 for b in args.barriers):
        raise ValueError("Границы должны быть положительными")

    source = Path(args.dataset).resolve()
    bars = pd.read_csv(source / "bars_normalized.csv")
    events = pd.read_csv(source / "events_existing.csv")

    if events.empty:
        raise SystemExit("В наборе нет событий")

    bars["bar_start"] = parse_time(bars["bar_start"])
    bars["bar_end"] = parse_time(bars["bar_end"])
    events["signal_time"] = parse_time(events["signal_time"])

    if bars.duplicated(["symbol", "bar_start"]).any():
        raise ValueError("Дубли баров")

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S_%fZ"
    )
    out = source / "evaluations" / run_id
    out.mkdir(parents=True)

    indexed = {
        symbol: group.set_index("bar_start").sort_index()
        for symbol, group in bars.groupby("symbol")
    }

    e1_rows = []
    e2_rows = []
    excluded = []

    for number, event in events.iterrows():
        signal_type = event["stored_signal_type"]
        direction = DIRECTIONS.get(signal_type)

        event_id = event.get("stored_id", number)
        symbol = event["symbol"]
        signal_time = event["signal_time"]

        if direction is None:
            excluded.append({
                "event_id": event_id,
                "signal_type": signal_type,
                "reason": "UNKNOWN_DIRECTION",
            })
            continue

        series = indexed.get(symbol)
        if series is None:
            excluded.append({
                "event_id": event_id,
                "signal_type": signal_type,
                "reason": "NO_SYMBOL_BARS",
            })
            continue

        scenarios = []

        reference_start = signal_time - STEP
        if reference_start in series.index:
            reference = series.loc[reference_start]
            if flag(reference["price_ok"]):
                scenarios.append({
                    "scenario": "DESCRIPTIVE_AT_SIGNAL",
                    "entry_time": signal_time,
                    "entry_price": float(reference["close"]),
                })

        entry_time = signal_time + pd.Timedelta(
            minutes=args.entry_delay_minutes
        )
        if entry_time in series.index:
            entry_bar = series.loc[entry_time]
            if flag(entry_bar["price_ok"]):
                scenarios.append({
                    "scenario": "DELAYED_OPEN_SCENARIO",
                    "entry_time": entry_time,
                    "entry_price": float(entry_bar["open"]),
                })

        present = {item["scenario"] for item in scenarios}
        for missing in {
            "DESCRIPTIVE_AT_SIGNAL",
            "DELAYED_OPEN_SCENARIO",
        } - present:
            excluded.append({
                "event_id": event_id,
                "signal_type": signal_type,
                "reason": f"ENTRY_UNAVAILABLE:{missing}",
            })

        for scenario in scenarios:
            entry_time = scenario["entry_time"]
            entry_price = scenario["entry_price"]

            base = {
                "event_id": event_id,
                "symbol": symbol,
                "signal_type": signal_type,
                "direction": direction,
                "signal_time": signal_time,
                "event_date": signal_time.strftime("%Y-%m-%d"),
                **scenario,
            }

            for horizon in args.horizons:
                path, status = get_path(series, entry_time, horizon)

                result = {
                    **base,
                    "horizon_minutes": horizon,
                    "evaluation_status": status,
                }

                if status != "OK":
                    e1_rows.append(result)
                    for distance in args.barriers:
                        e2_rows.append({
                            **result,
                            "barrier_points": distance,
                            "barrier_outcome": "INCOMPLETE_DATA",
                            "directional_outcome": "INCOMPLETE_DATA",
                        })
                    continue

                final_price = float(path.iloc[-1]["close"])
                max_high = float(path["high"].max())
                min_low = float(path["low"].min())

                raw_points = final_price - entry_price

                if direction == 1:
                    mfe = max(0.0, max_high - entry_price)
                    mae = max(0.0, entry_price - min_low)
                else:
                    mfe = max(0.0, entry_price - min_low)
                    mae = max(0.0, max_high - entry_price)

                result.update({
                    "exit_time": entry_time + pd.Timedelta(minutes=horizon),
                    "exit_price": final_price,
                    "return_points": raw_points,
                    "directional_return_points": direction * raw_points,
                    "return_bp": 10000 * raw_points / entry_price,
                    "directional_return_bp": (
                        10000 * direction * raw_points / entry_price
                    ),
                    "mfe_points": mfe,
                    "mae_points": mae,
                })
                e1_rows.append(result)

                for distance in args.barriers:
                    outcome = classify_barrier(
                        path, entry_price, distance, direction
                    )
                    e2_rows.append({
                        **base,
                        "horizon_minutes": horizon,
                        "evaluation_status": status,
                        "barrier_points": distance,
                        "upper_barrier": entry_price + distance,
                        "lower_barrier": entry_price - distance,
                        **outcome,
                    })

    e1 = pd.DataFrame(e1_rows)
    e2 = pd.DataFrame(e2_rows)
    exclusions = pd.DataFrame(excluded)

    e1.to_csv(out / "e1_events.csv", index=False)
    e2.to_csv(out / "e2_events.csv", index=False)
    exclusions.to_csv(out / "excluded_entries.csv", index=False)

    group_keys = ["scenario", "signal_type", "horizon_minutes"]

    if not e1.empty:
        good = e1[e1["evaluation_status"].eq("OK")].copy()

        if not good.empty:
            good["positive"] = good["directional_return_points"].gt(0)

            summary = (
                good.groupby(group_keys, as_index=False)
                .agg(
                    events=("event_id", "size"),
                    days=("event_date", "nunique"),
                    mean_directional_bp=("directional_return_bp", "mean"),
                    median_directional_bp=("directional_return_bp", "median"),
                    positive_share=("positive", "mean"),
                    mean_mfe_points=("mfe_points", "mean"),
                    mean_mae_points=("mae_points", "mean"),
                )
            )
            summary.to_csv(out / "e1_summary.csv", index=False)

            daily = (
                good.groupby(
                    group_keys + ["event_date"], as_index=False
                )
                .agg(
                    events=("event_id", "size"),
                    mean_directional_bp=("directional_return_bp", "mean"),
                    median_directional_bp=("directional_return_bp", "median"),
                )
            )
            daily.to_csv(out / "e1_by_day.csv", index=False)

            print("\n=== E1: ОТЛОЖЕННЫЙ ВХОД, 30 МИНУТ ===")
            print(
                summary[
                    summary["scenario"].eq("DELAYED_OPEN_SCENARIO")
                    & summary["horizon_minutes"].eq(30)
                ].to_string(index=False)
            )

        status_counts = (
            e1.groupby(
                group_keys + ["evaluation_status"],
                dropna=False,
            )
            .size()
            .reset_index(name="events")
        )
        status_counts.to_csv(out / "e1_status_counts.csv", index=False)

    if not e2.empty:
        barrier_counts = (
            e2.groupby(
                group_keys + [
                    "barrier_points", "directional_outcome"
                ],
                dropna=False,
            )
            .size()
            .reset_index(name="events")
        )
        barrier_counts.to_csv(out / "e2_outcome_counts.csv", index=False)

        print("\n=== E2: ОТЛОЖЕННЫЙ ВХОД, 30 МИНУТ ===")
        print(
            barrier_counts[
                barrier_counts["scenario"].eq("DELAYED_OPEN_SCENARIO")
                & barrier_counts["horizon_minutes"].eq(30)
            ].to_string(index=False)
        )

    manifest = {
        "dataset": str(source),
        "run_id": run_id,
        "horizons_minutes": args.horizons,
        "barriers_points": args.barriers,
        "entry_delay_minutes": args.entry_delay_minutes,
        "costs_included": False,
        "actual_signal_availability_confirmed": False,
        "session_policy": (
            "Require continuous 5-minute price bars; "
            "no exchange-session calendar applied."
        ),
        "barrier_time_resolution": (
            "Bar open if crossed at open; otherwise within 5-minute bar."
        ),
        "baseline_comparison_done": False,
        "episode_adjustment_done": False,
        "production_modified": False,
    }

    (out / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print(f"\nРезультаты: {out}")
    print("Издержки, базовые сценарии и эпизоды пока не учтены.")
    print("Рабочая БД и рабочий код не изменены.")


if __name__ == "__main__":
    main()
