import argparse
import json
from pathlib import Path
from datetime import datetime, timezone

import numpy as np
import pandas as pd


def as_bool(series):
    return series.astype(str).str.lower().isin(
        ["true", "1", "1.0"]
    )


def summarize(df, label):
    rows = []

    for signal_type, group in df.groupby("signal_type"):
        rows.append({
            "sample": label,
            "signal_type": signal_type,
            "events": len(group),
            "days": group["event_date"].nunique(),
            "mean_bp": group["directional_return_bp"].mean(),
            "median_bp": group["directional_return_bp"].median(),
            "positive_share": (
                group["directional_return_bp"].gt(0).mean()
            ),
        })

    return pd.DataFrame(rows)


def path_return(series, entry_time, direction, horizon):
    count = horizon // 5
    times = pd.date_range(
        entry_time, periods=count, freq="5min"
    )
    path = series.reindex(times)

    if path["bar_end"].isna().any():
        return np.nan

    if not as_bool(path["price_ok"]).all():
        return np.nan

    entry_price = float(path.iloc[0]["open"])
    exit_price = float(path.iloc[-1]["close"])

    if entry_price <= 0:
        return np.nan

    return (
        10000 * direction * (exit_price / entry_price - 1)
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--evaluation", required=True)
    parser.add_argument("--horizon", type=int, default=30)
    parser.add_argument("--episode-gap", type=int, default=10)
    args = parser.parse_args()

    if args.horizon <= 0 or args.horizon % 5:
        raise ValueError("Горизонт должен быть кратен 5 минутам")

    dataset = Path(args.dataset).resolve()
    evaluation = Path(args.evaluation).resolve()

    bars = pd.read_csv(dataset / "bars_normalized.csv")
    e1 = pd.read_csv(evaluation / "e1_events.csv")

    for col in ["bar_start", "bar_end"]:
        bars[col] = pd.to_datetime(
            bars[col], format="ISO8601"
        )

    for col in ["signal_time", "entry_time"]:
        e1[col] = pd.to_datetime(
            e1[col], format="ISO8601"
        )

    events = e1[
        e1["scenario"].eq("DELAYED_OPEN_SCENARIO")
        & e1["horizon_minutes"].eq(args.horizon)
        & e1["evaluation_status"].eq("OK")
    ].copy()

    if events.empty:
        raise SystemExit("Нет подходящих событий")

    events = events.sort_values(
        ["symbol", "signal_type", "signal_time", "event_id"]
    ).copy()

    keys = ["symbol", "signal_type", "event_date"]
    groups = events.groupby(keys, sort=False)

    events["previous_signal_time"] = (
        groups["signal_time"].shift()
    )
    events["signal_gap_minutes"] = (
        events["signal_time"] - events["previous_signal_time"]
    ).dt.total_seconds() / 60

    new_episode = (
        events["previous_signal_time"].isna()
        | events["signal_gap_minutes"].gt(args.episode_gap)
    )
    events["episode_id"] = new_episode.cumsum()

    first_episode_events = (
        events.groupby("episode_id", sort=False)
        .head(1)
        .copy()
    )

    # Отдельный вариант: не допускаем перекрытия
    # горизонтов внутри одного типа сигнала и дня.
    selected_indices = []

    for _, group in events.groupby(keys, sort=False):
        last_exit = None

        for index, row in group.sort_values("entry_time").iterrows():
            if last_exit is None or row["entry_time"] >= last_exit:
                selected_indices.append(index)
                last_exit = (
                    row["entry_time"]
                    + pd.Timedelta(minutes=args.horizon)
                )

    nonoverlap = events.loc[selected_indices].copy()

    summaries = pd.concat([
        summarize(events, "ALL_EVENTS"),
        summarize(first_episode_events, "FIRST_PER_EPISODE"),
        summarize(nonoverlap, "NONOVERLAPPING"),
    ], ignore_index=True)

    indexed = {
        symbol: group.set_index("bar_start").sort_index()
        for symbol, group in bars.groupby("symbol")
    }

    baseline_rows = []

    for _, event in first_episode_events.iterrows():
        series = indexed[event["symbol"]]
        entry_time = event["entry_time"]
        direction = int(event["direction"])

        # Контроль: такое же время суток на других датах.
        candidate_times = series.index[
            (series.index.hour == entry_time.hour)
            & (series.index.minute == entry_time.minute)
            & (series.index.date != entry_time.date())
        ]

        values = []

        for control_time in candidate_times:
            result = path_return(
                series,
                control_time,
                direction,
                args.horizon,
            )

            if pd.notna(result):
                values.append(result)
                baseline_rows.append({
                    "event_id": event["event_id"],
                    "signal_type": event["signal_type"],
                    "event_time": event["signal_time"],
                    "control_entry_time": control_time,
                    "control_return_bp": result,
                })

        baseline_mean = (
            float(np.mean(values)) if values else np.nan
        )

        events_index = first_episode_events.index[
            first_episode_events["event_id"].eq(event["event_id"])
            & first_episode_events["symbol"].eq(event["symbol"])
        ]

        first_episode_events.loc[
            events_index, "control_count"
        ] = len(values)
        first_episode_events.loc[
            events_index, "control_mean_bp"
        ] = baseline_mean
        first_episode_events.loc[
            events_index, "excess_vs_time_baseline_bp"
        ] = (
            event["directional_return_bp"] - baseline_mean
        )

    comparison = (
        first_episode_events.groupby(
            "signal_type", as_index=False
        )
        .agg(
            episodes=("event_id", "size"),
            days=("event_date", "nunique"),
            events_with_controls=("control_mean_bp", "count"),
            mean_signal_bp=("directional_return_bp", "mean"),
            mean_time_baseline_bp=("control_mean_bp", "mean"),
            mean_excess_bp=("excess_vs_time_baseline_bp", "mean"),
            median_excess_bp=("excess_vs_time_baseline_bp", "median"),
        )
    )

    # Оценка результата по дням с одинаковым весом каждого дня.
    daily = (
        first_episode_events.groupby(
            ["signal_type", "event_date"], as_index=False
        )
        .agg(
            episodes=("event_id", "size"),
            mean_signal_bp=("directional_return_bp", "mean"),
            mean_excess_bp=("excess_vs_time_baseline_bp", "mean"),
        )
    )

    day_weighted = (
        daily.groupby("signal_type", as_index=False)
        .agg(
            days=("event_date", "nunique"),
            equal_day_mean_signal_bp=("mean_signal_bp", "mean"),
            equal_day_mean_excess_bp=("mean_excess_bp", "mean"),
        )
    )

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S_%fZ"
    )
    out = evaluation / "step5" / run_id
    out.mkdir(parents=True)

    events.to_csv(out / "events_with_episodes.csv", index=False)
    first_episode_events.to_csv(
        out / "first_episode_events.csv", index=False
    )
    nonoverlap.to_csv(
        out / "nonoverlapping_events.csv", index=False
    )
    summaries.to_csv(out / "sample_summary.csv", index=False)
    pd.DataFrame(baseline_rows).to_csv(
        out / "time_baseline_controls.csv", index=False
    )
    comparison.to_csv(
        out / "time_baseline_comparison.csv", index=False
    )
    daily.to_csv(out / "episode_results_by_day.csv", index=False)
    day_weighted.to_csv(
        out / "equal_day_summary.csv", index=False
    )

    manifest = {
        "dataset": str(dataset),
        "evaluation": str(evaluation),
        "horizon_minutes": args.horizon,
        "episode_gap_minutes": args.episode_gap,
        "episode_representative": "first_event",
        "baseline": "same_time_of_day_other_dates",
        "baseline_is_signal_free": False,
        "baseline_matching_volatility": False,
        "baseline_is_out_of_sample": False,
        "costs_included": False,
        "production_modified": False,
    }

    (out / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print("\n=== ВСЕ ТОЧКИ / ЭПИЗОДЫ / БЕЗ ПЕРЕКРЫТИЯ ===")
    print(summaries.to_string(index=False))

    print("\n=== ЭПИЗОДЫ ПРОТИВ ВРЕМЕННОЙ БАЗЫ ===")
    print(comparison.to_string(index=False))

    print("\n=== ОДИНАКОВЫЙ ВЕС КАЖДОГО ДНЯ ===")
    print(day_weighted.to_string(index=False))

    print(f"\nРезультаты: {out}")
    print(
        "База описательная: другие даты того же набора, "
        "не независимый тест."
    )
    print(
        "Контрольные моменты могут содержать сигналы. "
        "Это база обычного рынка, не signal-free база."
    )
    print("Рабочие данные и код не изменены.")


if __name__ == "__main__":
    main()
