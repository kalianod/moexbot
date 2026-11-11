import argparse
import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd


STEP = pd.Timedelta(minutes=5)


def load_helpers():
    path = Path(__file__).with_name("run_momentum_open_drive.py")
    if not path.is_file():
        raise FileNotFoundError(path)

    spec = importlib.util.spec_from_file_location("momentum_helpers", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def summarize(df, keys):
    rows = []

    for key, group in df.groupby(keys, dropna=False):
        if not isinstance(key, tuple):
            key = (key,)

        row = dict(zip(keys, key))
        ok = group[group["status"].eq("OK")]

        row.update({
            "events_total": len(group),
            "events_ok": len(ok),
            "days": ok["event_date"].nunique(),
            "mean_bp": ok["directional_bp"].mean(),
            "median_bp": ok["directional_bp"].median(),
            "positive_share": (
                ok["directional_bp"].gt(0).mean()
                if len(ok) else np.nan
            ),
        })

        for distance in [50, 100]:
            counts = ok[f"barrier_{distance}"].value_counts()
            favorable = int(counts.get("FAVORABLE_FIRST", 0))
            adverse = int(counts.get("ADVERSE_FIRST", 0))

            row[f"b{distance}_favorable"] = favorable
            row[f"b{distance}_adverse"] = adverse
            row[f"b{distance}_timeout"] = int(
                counts.get("TIMEOUT", 0)
            )
            row[f"b{distance}_ambiguous"] = int(
                counts.get("AMBIGUOUS", 0)
            )
            row[f"b{distance}_resolved_share"] = (
                favorable / (favorable + adverse)
                if favorable + adverse else np.nan
            )

        rows.append(row)

    return pd.DataFrame(rows)


def add_calendar(df):
    df = df.copy()
    dates = pd.to_datetime(df["event_date"])

    df["weekday"] = dates.dt.day_name()
    df["is_thursday"] = dates.dt.dayofweek.eq(3)
    df["calendar_group"] = np.where(
        df["is_thursday"], "THURSDAY", "OTHER_DAYS"
    )
    return df


def calendar_reports(df, keys, prefix, out):
    summary = summarize(df, keys)
    summary.to_csv(out / f"{prefix}_summary.csv", index=False)

    calendar = summarize(df, keys + ["calendar_group"])
    calendar.to_csv(out / f"{prefix}_calendar.csv", index=False)

    daily = summarize(df, keys + ["event_date"])
    daily.to_csv(out / f"{prefix}_by_day.csv", index=False)

    subsets = []

    for label, excluded in [
        ("ALL", None),
        ("WITHOUT_2026_10_29", "2026-10-29"),
        ("WITHOUT_2026_10_30", "2026-10-30"),
        ("WITHOUT_THURSDAYS", "THURSDAY"),
    ]:
        if excluded is None:
            part = df
        elif excluded == "THURSDAY":
            part = df[~df["is_thursday"]]
        else:
            part = df[~df["event_date"].eq(excluded)]

        if part.empty:
            continue

        result = summarize(part, keys)
        result["subset"] = label
        subsets.append(result)

    if subsets:
        pd.concat(subsets, ignore_index=True).to_csv(
            out / f"{prefix}_subsets.csv", index=False
        )

    loo_rows = []

    for day in sorted(df["event_date"].unique()):
        part = df[~df["event_date"].eq(day)]
        if part.empty:
            continue

        result = summarize(part, keys)
        result["excluded_day"] = day
        loo_rows.append(result)

    if loo_rows:
        pd.concat(loo_rows, ignore_index=True).to_csv(
            out / f"{prefix}_leave_one_day_out.csv", index=False
        )

    good = df[df["status"].eq("OK")]

    if not good.empty:
        day_means = (
            good.groupby(keys + ["event_date"], as_index=False)
            ["directional_bp"].mean()
        )
        equal_day = (
            day_means.groupby(keys, as_index=False)
            .agg(
                days=("event_date", "nunique"),
                equal_day_mean_bp=("directional_bp", "mean"),
            )
        )
        equal_day.to_csv(
            out / f"{prefix}_equal_day.csv", index=False
        )

    return summary, calendar


def detect_b(helpers, series, start, direction):
    first = helpers.valid_path(series, start, 1)
    if first is None:
        return None, "MISSING_FIRST_BAR"

    r0 = first.iloc[0]
    midpoint = (r0["high"] + r0["low"]) / 2

    # Следующие пять баров: подтверждение закрытием.
    for k in range(1, 6):
        ts = start + STEP * k
        one = helpers.valid_path(series, ts, 1)

        if one is None:
            return None, "MISSING_FOLLOWING_BAR"

        r = one.iloc[0]

        # Консервативная отмена при нарушении середины.
        if direction == 1:
            if r["low"] < midpoint:
                return None, "MIDPOINT_BROKEN"
            breakout = r["close"] > r0["high"]
        else:
            if r["high"] > midpoint:
                return None, "MIDPOINT_BROKEN"
            breakout = r["close"] < r0["low"]

        if breakout:
            return {
                "decision_time": ts + STEP,
                "confirm_bar_start": ts,
                "reference_high": r0["high"],
                "reference_low": r0["low"],
            }, "CONFIRMED"

    return None, "NO_BREAKOUT"


def detect_c(helpers, series, start):
    opening = helpers.valid_path(series, start, 3)

    if opening is None:
        return None, None, "MISSING_OPENING_RANGE"

    high = opening["high"].max()
    low = opening["low"].min()

    if high <= low:
        return None, None, "ZERO_OPENING_RANGE"

    # Пробой диапазона первых 15 минут:
    # шесть следующих баров, направление определяется пробоем.
    for k in range(3, 9):
        ts = start + STEP * k
        one = helpers.valid_path(series, ts, 1)

        if one is None:
            return None, None, "MISSING_FOLLOWING_BAR"

        r = one.iloc[0]

        if r["close"] > high:
            direction = 1
        elif r["close"] < low:
            direction = -1
        else:
            continue

        return {
            "decision_time": ts + STEP,
            "confirm_bar_start": ts,
            "reference_high": high,
            "reference_low": low,
        }, direction, "CONFIRMED"

    return None, None, "NO_BREAKOUT"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--previous-run", default=None)
    parser.add_argument(
        "--openings", nargs="+", default=["07:00", "10:00"]
    )
    parser.add_argument("--session-end", default="18:45")
    args = parser.parse_args()

    helpers = load_helpers()
    root = Path(args.dataset).resolve()
    previous = (
        Path(args.previous_run).resolve()
        if args.previous_run else None
    )

    bars = pd.read_csv(root / "bars_normalized.csv")
    for col in ["bar_start", "bar_end"]:
        bars[col] = pd.to_datetime(bars[col], format="ISO8601")

    if bars.duplicated(["symbol", "bar_start"]).any():
        raise ValueError("Дубли баров")

    end_clock = datetime.strptime(args.session_end, "%H:%M").time()
    opening_clocks = {
        value: datetime.strptime(value, "%H:%M").time()
        for value in args.openings
    }

    for clock in opening_clocks.values():
        if clock >= end_clock:
            raise ValueError("Открытие должно предшествовать концу окна")

    series_by_symbol = {
        symbol: group.set_index("bar_start").sort_index()
        for symbol, group in bars.groupby("symbol")
    }

    events = []
    diagnostics = []

    for symbol, group in bars.groupby("symbol"):
        series = series_by_symbol[symbol]
        days = sorted(group["bar_start"].dt.normalize().unique())

        for opening_label, clock in opening_clocks.items():
            for day in days:
                day = pd.Timestamp(day)
                start = pd.Timestamp.combine(day.date(), clock)
                session_end = pd.Timestamp.combine(
                    day.date(), end_clock
                )

                first = helpers.valid_path(series, start, 1)

                for variant in ["A_STRICT", "B_EARLY_DRIVE", "C_OR15"]:
                    found = None
                    direction = None

                    if variant == "C_OR15":
                        found, direction, reason = detect_c(
                            helpers, series, start
                        )
                    elif first is None:
                        reason = "MISSING_FIRST_BAR"
                    else:
                        r = first.iloc[0]
                        direction = int(np.sign(r["close"] - r["open"]))

                        if not direction or not helpers.shape_ok(
                            r, direction, 0.60, 0.80
                        ):
                            reason = "FIRST_BAR_SHAPE_FAILED"

                        elif variant == "A_STRICT":
                            found = helpers.confirm_pattern(
                                series, start, direction, 2, 3
                            )
                            reason = (
                                "CONFIRMED" if found
                                else "STRICT_PATTERN_FAILED"
                            )

                        else:
                            found, reason = detect_b(
                                helpers, series, start, direction
                            )

                    diagnostics.append({
                        "symbol": symbol,
                        "event_date": str(day.date()),
                        "opening": opening_label,
                        "variant": variant,
                        "reason": reason,
                    })

                    if found:
                        events.append({
                            "symbol": symbol,
                            "event_date": str(day.date()),
                            "opening": opening_label,
                            "variant": variant,
                            "direction": direction,
                            "pattern_start": start,
                            "session_end": session_end,
                            "entry_time": found["decision_time"] + STEP,
                            **found,
                        })

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S_%fZ"
    )
    out = root / "open_drive_variants" / run_id
    out.mkdir(parents=True)

    diag = pd.DataFrame(diagnostics)
    diag.to_csv(out / "diagnostics.csv", index=False)

    event_df = pd.DataFrame(events)
    event_df.to_csv(out / "events.csv", index=False)

    result_rows = []

    for event_id, event in enumerate(events):
        series = series_by_symbol[event["symbol"]]

        for horizon in [15, 30, 60]:
            result = {
                **event,
                "event_id": event_id,
                "horizon_minutes": horizon,
                "status": "OK",
                "directional_bp": np.nan,
                "barrier_50": "INCOMPLETE_DATA",
                "barrier_100": "INCOMPLETE_DATA",
            }

            if event["entry_time"] + pd.Timedelta(
                minutes=horizon
            ) > event["session_end"]:
                result["status"] = "CROSSES_SESSION_END"
                result_rows.append(result)
                continue

            path = helpers.valid_path(
                series, event["entry_time"], horizon // 5
            )

            if path is None:
                result["status"] = "INCOMPLETE_PRICE_DATA"
                result_rows.append(result)
                continue

            entry = float(path.iloc[0]["open"])
            exit_price = float(path.iloc[-1]["close"])
            direction = int(event["direction"])

            result["entry_price"] = entry
            result["exit_price"] = exit_price
            result["directional_bp"] = (
                10000 * direction * (exit_price / entry - 1)
            )

            for distance in [50, 100]:
                result[f"barrier_{distance}"] = helpers.barrier_result(
                    path, entry, distance, direction
                )

            result_rows.append(result)

    results = pd.DataFrame(result_rows)

    print("\n=== ПРИЧИНЫ И КОЛИЧЕСТВО ОТКРЫТИЙ ===")
    print(
        diag.groupby(["opening", "variant", "reason"])
        .size().reset_index(name="days")
        .to_string(index=False)
    )

    if not results.empty:
        results = add_calendar(results)
        results.to_csv(out / "outcomes.csv", index=False)

        summary, calendar = calendar_reports(
            results,
            ["opening", "variant", "direction", "horizon_minutes"],
            "open_drive",
            out,
        )

        print("\n=== OPEN DRIVE / OR15: 30 МИНУТ ===")
        print(
            summary[summary["horizon_minutes"].eq(30)]
            .to_string(index=False)
        )

        print("\n=== ЧЕТВЕРГИ / ОСТАЛЬНЫЕ: 30 МИНУТ ===")
        print(
            calendar[calendar["horizon_minutes"].eq(30)]
            .to_string(index=False)
        )

    # Повторно не обнаруживаем рабочие точки:
    # анализируем исходы предыдущего прогона.
    prior = (
        pd.read_csv(previous / "outcomes.csv")
        if previous is not None
        else pd.DataFrame(columns=[
            "family", "first_in_episode", "event_date"
        ])
    )
    prior = prior[
        prior["family"].isin([
            "YUR_SHORT_BUILD",
            "YUR_LIMIT_BUY_ABSORPTION",
        ])
        & prior["first_in_episode"].astype(str).str.lower().isin(
            ["true", "1", "1.0"]
        )
    ].copy()

    if not prior.empty:
        prior = add_calendar(prior)

        prior_keys = ["family", "direction", "horizon_minutes"]
        _, prior_calendar = calendar_reports(
            prior, prior_keys, "existing_signals", out
        )

        # Режимы моментума и чувствительность к конкретным дням.
        regime_rows = []

        for label, excluded_day in [
            ("ALL", None),
            ("WITHOUT_2026_10_29", "2026-10-29"),
            ("WITHOUT_2026_10_30", "2026-10-30"),
        ]:
            part = prior if excluded_day is None else prior[
                ~prior["event_date"].eq(excluded_day)
            ]

            if part.empty:
                continue

            s = summarize(
                part, prior_keys + ["mom30_regime"]
            )
            s["subset"] = label
            regime_rows.append(s)

        if regime_rows:
            regime_report = pd.concat(regime_rows, ignore_index=True)
            regime_report.to_csv(
                out / "existing_momentum_sensitivity.csv",
                index=False
            )

        print("\n=== РАБОЧИЕ СИГНАЛЫ: ЧЕТВЕРГИ / ОСТАЛЬНЫЕ, 30 МИНУТ ===")
        print(
            prior_calendar[
                prior_calendar["horizon_minutes"].eq(30)
            ].to_string(index=False)
        )

    config = {
        **vars(args),
        "first_bar_body_min": 0.60,
        "first_bar_close_location_min": 0.80,
        "A": "strict_internal_pause_2_then_confirmation_3",
        "B": "first_close_breakout_with_midpoint_hold_next_5_bars",
        "C": "opening_range_15min_breakout_next_6_bars",
        "new_setup_entry_delay_after_confirmation_minutes": 5,
        "thursday_is_confirmed_expiry_calendar": False,
        "costs_included": False,
        "independent_test": False,
        "parameter_optimization": False,
        "production_modified": False,
        "timezone": "same_as_source_dataset_unconfirmed",
    }

    (out / "config.json").write_text(
        json.dumps(config, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    print(f"\nРезультаты: {out}")
    print("Рабочая БД и рабочие файлы не изменены.")
    print("THURSDAY — календарный признак, не подтверждённая экспирация.")
    print("OR15 — отдельный сетап, а не переименование Open Drive.")
    print("Сравнение исследовательское, без выбора лучшего варианта автоматически.")


if __name__ == "__main__":
    main()
