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


def bool_series(s):
    return s.astype(str).str.lower().isin(["true", "1", "1.0"])


def valid_path(indexed, start, count):
    times = pd.date_range(start, periods=count, freq="5min")
    p = indexed.reindex(times)

    if p["bar_end"].isna().any():
        return None

    if not bool_series(p["price_ok"]).all():
        return None

    return p


def barrier_result(path, entry, distance, direction):
    upper = entry + distance
    lower = entry - distance

    for _, r in path.iterrows():
        if r["open"] >= upper:
            move = 1
        elif r["open"] <= lower:
            move = -1
        else:
            up = r["high"] >= upper
            down = r["low"] <= lower

            if up and down:
                return "AMBIGUOUS"
            if not up and not down:
                continue

            move = 1 if up else -1

        return (
            "FAVORABLE_FIRST"
            if move == direction else "ADVERSE_FIRST"
        )

    return "TIMEOUT"


def add_momentum(event, indexed):
    t = event["decision_time"]

    for minutes in [15, 30]:
        n = minutes // 5
        p = valid_path(indexed, t - pd.Timedelta(minutes=minutes), n)

        prefix = f"mom{minutes}"
        event[f"{prefix}_price_bp"] = np.nan
        event[f"{prefix}_delta"] = np.nan
        event[f"{prefix}_regime"] = "MISSING"

        if p is None:
            continue

        price_move = 10000 * (
            p.iloc[-1]["close"] / p.iloc[0]["open"] - 1
        )
        event[f"{prefix}_price_bp"] = price_move

        # Для суммы дельты используем только согласованные
        # по цене/объёму строки TradeStats.
        if not bool_series(p["volume_match"]).all():
            continue

        d = p["delta"]
        if d.isna().any():
            continue

        delta_sum = float(d.sum())
        event[f"{prefix}_delta"] = delta_sum

        price_side = (
            "PRICE_UP" if price_move > 0
            else "PRICE_DOWN" if price_move < 0
            else "PRICE_FLAT"
        )
        delta_side = (
            "DELTA_BUY" if delta_sum > 0
            else "DELTA_SELL" if delta_sum < 0
            else "DELTA_FLAT"
        )
        event[f"{prefix}_regime"] = price_side + "__" + delta_side

    return event


def shape_ok(row, direction, body_min, close_location_min):
    span = row["high"] - row["low"]

    if span <= 0:
        return False

    body_fraction = abs(row["close"] - row["open"]) / span

    if direction == 1:
        close_location = (row["close"] - row["low"]) / span
    else:
        close_location = (row["high"] - row["close"]) / span

    return (
        body_fraction >= body_min
        and close_location >= close_location_min
    )


def confirm_pattern(
    indexed, first_start, direction,
    pause_bars, confirm_bars
):
    count = 1 + pause_bars + confirm_bars
    p = valid_path(indexed, first_start, count)

    # Не требуем наличие всех будущих баров заранее.
    # Подтверждение может быть найдено на доступном префиксе.
    first = valid_path(indexed, first_start, 1)
    if first is None:
        return None

    first_row = first.iloc[0]
    high = first_row["high"]
    low = first_row["low"]
    midpoint = (high + low) / 2

    pause = valid_path(
        indexed, first_start + STEP, pause_bars
    )
    if pause is None:
        return None

    # Пауза строго внутри диапазона начального бара.
    if pause["high"].max() > high or pause["low"].min() < low:
        return None

    if direction == 1 and pause["low"].min() < midpoint:
        return None

    if direction == -1 and pause["high"].max() > midpoint:
        return None

    for k in range(confirm_bars):
        bar_start = first_start + STEP * (1 + pause_bars + k)
        one = valid_path(indexed, bar_start, 1)

        if one is None:
            return None

        r = one.iloc[0]

        # Консервативно считаем нарушенную середину отменой,
        # даже если бар затем закрылся за границей.
        if direction == 1:
            if r["low"] < midpoint:
                return None
            confirmed = r["close"] > high
        else:
            if r["high"] > midpoint:
                return None
            confirmed = r["close"] < low

        if confirmed:
            return {
                "decision_time": bar_start + STEP,
                "pattern_start": first_start,
                "pattern_high": high,
                "pattern_low": low,
                "confirm_bar_start": bar_start,
            }

    return None


def summarize(results, extra_keys=None):
    keys = ["family", "direction", "horizon_minutes"]
    if extra_keys:
        keys += extra_keys

    rows = []

    for key, g in results.groupby(keys, dropna=False):
        if not isinstance(key, tuple):
            key = (key,)

        row = dict(zip(keys, key))
        ok = g[g["status"].eq("OK")]

        row.update({
            "events_total": len(g),
            "events_ok": len(ok),
            "days": ok["event_date"].nunique(),
            "mean_bp": ok["directional_bp"].mean(),
            "median_bp": ok["directional_bp"].median(),
            "positive_share": (
                ok["directional_bp"].gt(0).mean()
                if len(ok) else np.nan
            ),
            "mean_mfe_points": ok["mfe_points"].mean(),
            "mean_mae_points": ok["mae_points"].mean(),
        })

        for distance in [50, 100]:
            col = f"barrier_{distance}"
            counts = ok[col].value_counts()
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
            row[f"b{distance}_resolved_win_share"] = (
                favorable / (favorable + adverse)
                if favorable + adverse else np.nan
            )

        rows.append(row)

    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--session-start", required=True)
    ap.add_argument("--session-end", required=True)
    ap.add_argument("--horizons", nargs="+", type=int, default=[15, 30, 60])
    ap.add_argument("--body-min", type=float, default=0.60)
    ap.add_argument("--close-location-min", type=float, default=0.80)
    ap.add_argument("--range-multiplier", type=float, default=1.50)
    ap.add_argument("--pause-bars", type=int, default=2)
    ap.add_argument("--confirm-bars", type=int, default=3)
    args = ap.parse_args()

    if any(h <= 0 or h % 5 for h in args.horizons):
        raise ValueError("Горизонты должны быть кратны 5 минутам")
    if args.pause_bars < 1 or args.confirm_bars < 1:
        raise ValueError("Число баров должно быть положительным")
    if not 0 < args.body_min <= 1:
        raise ValueError("body-min должен быть в (0, 1]")
    if not 0 < args.close_location_min <= 1:
        raise ValueError("close-location-min должен быть в (0, 1]")

    session_start = datetime.strptime(
        args.session_start, "%H:%M"
    ).time()
    session_end = datetime.strptime(
        args.session_end, "%H:%M"
    ).time()

    if session_end <= session_start:
        raise ValueError(
            "В этой версии поддерживается сессия внутри одного дня"
        )
    if session_start.minute % 5 or session_end.minute % 5:
        raise ValueError("Границы сессии должны быть кратны 5 минутам")

    root = Path(args.dataset).resolve()
    bars = pd.read_csv(root / "bars_normalized.csv")
    stored = pd.read_csv(root / "events_existing.csv")

    for c in ["bar_start", "bar_end"]:
        bars[c] = pd.to_datetime(bars[c], format="ISO8601")

    stored["signal_time"] = pd.to_datetime(
        stored["signal_time"], format="ISO8601"
    )

    if bars.duplicated(["symbol", "bar_start"]).any():
        raise ValueError("Дубли нормализованных баров")

    events = []
    diagnostics = []
    counters = {}

    for symbol, b in bars.groupby("symbol"):
        b = b.sort_values("bar_start").copy()
        b["range_points"] = b["high"] - b["low"]
        indexed = b.set_index("bar_start").sort_index()

        days = sorted(set(b["bar_start"].dt.normalize()))
        previous_open_volumes = []
        intraday_candidate_count = 0

        for day in days:
            start = pd.Timestamp.combine(day.date(), session_start)
            end = pd.Timestamp.combine(day.date(), session_end)

            first = valid_path(indexed, start, 1)
            if first is None:
                diagnostics.append({
                    "symbol": symbol,
                    "date": str(day.date()),
                    "check": "OPEN_DRIVE",
                    "status": "MISSING_FIRST_BAR",
                })
                continue

            r = first.iloc[0]
            opening_volume = float(r["candle_volume"])
            historical_median = (
                float(np.median(previous_open_volumes[-20:]))
                if len(previous_open_volumes) >= 5
                else np.nan
            )
            volume_ratio = (
                opening_volume / historical_median
                if pd.notna(historical_median)
                and historical_median > 0 else np.nan
            )

            direction = int(np.sign(r["close"] - r["open"]))
            confirmed = None

            if direction and shape_ok(
                r, direction,
                args.body_min, args.close_location_min
            ):
                confirmed = confirm_pattern(
                    indexed, start, direction,
                    args.pause_bars, args.confirm_bars
                )

            diagnostics.append({
                "symbol": symbol,
                "date": str(day.date()),
                "check": "OPEN_DRIVE",
                "status": (
                    "CONFIRMED" if confirmed else "NO_CONFIRMATION"
                ),
                "opening_volume_ratio": volume_ratio,
                "prior_opening_samples": len(previous_open_volumes),
            })

            if confirmed and confirmed["decision_time"] < end:
                events.append({
                    "symbol": symbol,
                    "family": "OPEN_DRIVE",
                    "direction": direction,
                    "event_time": start,
                    "entry_time": confirmed["decision_time"] + STEP,
                    "session_end": end,
                    "opening_volume_ratio": volume_ratio,
                    **confirmed,
                })

            previous_open_volumes.append(opening_volume)

            # Внутридневной импульс: только прошлые
            # 20 непрерывных баров этой выбранной сессии.
            day_bars = b[
                b["bar_start"].ge(start + STEP * 20)
                & b["bar_start"].lt(end)
            ]

            for _, impulse in day_bars.iterrows():
                t = impulse["bar_start"]
                history = valid_path(indexed, t - STEP * 20, 20)
                if history is None:
                    continue

                if not bool_series(
                    pd.Series([impulse["price_ok"]])
                ).iloc[0]:
                    continue

                median_range = (
                    history["high"] - history["low"]
                ).median()

                if median_range <= 0:
                    continue

                if impulse["range_points"] < (
                    args.range_multiplier * median_range
                ):
                    continue

                d = int(np.sign(impulse["close"] - impulse["open"]))
                if not d or not shape_ok(
                    impulse, d,
                    args.body_min, args.close_location_min
                ):
                    continue

                intraday_candidate_count += 1

                confirmed = confirm_pattern(
                    indexed, t, d,
                    args.pause_bars, args.confirm_bars
                )

                if confirmed and confirmed["decision_time"] < end:
                    events.append({
                        "symbol": symbol,
                        "family": "IMPULSE_PAUSE_BREAKOUT",
                        "direction": d,
                        "event_time": t,
                        "entry_time": confirmed["decision_time"] + STEP,
                        "session_end": end,
                        "impulse_range_ratio": (
                            impulse["range_points"] / median_range
                        ),
                        **confirmed,
                    })

        counters[symbol] = {
            "intraday_shape_candidates": intraday_candidate_count
        }

        # Существующие сигналы: никаких изменений классификации.
        local = stored[stored["symbol"].eq(symbol)]

        for _, row in local.iterrows():
            signal_type = row["stored_signal_type"]
            d = DIRECTIONS.get(signal_type)
            if d is None:
                continue

            t = row["signal_time"]
            day = t.normalize()
            start = pd.Timestamp.combine(day.date(), session_start)
            end = pd.Timestamp.combine(day.date(), session_end)

            if not start <= t < end:
                continue

            events.append({
                "symbol": symbol,
                "family": signal_type,
                "direction": d,
                "event_time": t,
                "decision_time": t,
                "entry_time": t + pd.Timedelta(minutes=10),
                "session_end": end,
                "source_event_id": row.get("stored_id", np.nan),
            })

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S_%fZ"
    )
    out = root / "momentum_open_drive" / run_id
    out.mkdir(parents=True)

    pd.DataFrame(diagnostics).to_csv(
        out / "setup_diagnostics.csv", index=False
    )

    if not events:
        (out / "config.json").write_text(
            json.dumps(vars(args), ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        print("Нет событий. Смотрите setup_diagnostics.csv")
        print(out)
        return

    ev = pd.DataFrame(events).sort_values(
        ["symbol", "family", "direction", "decision_time"]
    )
    ev["event_date"] = ev["decision_time"].dt.strftime("%Y-%m-%d")

    indexed_by_symbol = {
        s: g.set_index("bar_start").sort_index()
        for s, g in bars.groupby("symbol")
    }

    enriched = []
    for _, row in ev.iterrows():
        enriched.append(add_momentum(
            row.to_dict(), indexed_by_symbol[row["symbol"]]
        ))
    ev = pd.DataFrame(enriched)

    # Первое событие цепочки: правило задано до анализа исходов.
    grouping = ["symbol", "family", "direction", "event_date"]
    prev = ev.groupby(grouping)["decision_time"].shift()
    new_episode = (
        prev.isna()
        | (ev["decision_time"] - prev).gt(
            pd.Timedelta(minutes=10)
        )
    )
    ev["episode_id"] = new_episode.cumsum()
    ev["first_in_episode"] = ~ev["episode_id"].duplicated()

    results = []

    for event_id, row in ev.reset_index(drop=True).iterrows():
        series = indexed_by_symbol[row["symbol"]]
        base = row.to_dict()
        base["event_id"] = event_id

        for horizon in args.horizons:
            result = {
                **base,
                "horizon_minutes": horizon,
                "status": "OK",
                "directional_bp": np.nan,
                "mfe_points": np.nan,
                "mae_points": np.nan,
                "barrier_50": "INCOMPLETE_DATA",
                "barrier_100": "INCOMPLETE_DATA",
            }

            if row["entry_time"] + pd.Timedelta(
                minutes=horizon
            ) > row["session_end"]:
                result["status"] = "CROSSES_SESSION_END"
                results.append(result)
                continue

            p = valid_path(
                series, row["entry_time"], horizon // 5
            )
            if p is None:
                result["status"] = "INCOMPLETE_PRICE_DATA"
                results.append(result)
                continue

            entry = float(p.iloc[0]["open"])
            exit_price = float(p.iloc[-1]["close"])
            d = int(row["direction"])

            result["entry_price"] = entry
            result["exit_price"] = exit_price
            result["directional_bp"] = (
                10000 * d * (exit_price / entry - 1)
            )

            if d == 1:
                result["mfe_points"] = max(
                    0, p["high"].max() - entry
                )
                result["mae_points"] = max(
                    0, entry - p["low"].min()
                )
            else:
                result["mfe_points"] = max(
                    0, entry - p["low"].min()
                )
                result["mae_points"] = max(
                    0, p["high"].max() - entry
                )

            for distance in [50, 100]:
                result[f"barrier_{distance}"] = barrier_result(
                    p, entry, distance, d
                )

            results.append(result)

    res = pd.DataFrame(results)

    ev.to_csv(out / "events.csv", index=False)
    res.to_csv(out / "outcomes.csv", index=False)

    all_summary = summarize(res)
    first = res[res["first_in_episode"]].copy()
    first_summary = summarize(first)

    all_summary.to_csv(out / "summary_all.csv", index=False)
    first_summary.to_csv(
        out / "summary_first_episode.csv", index=False
    )

    for minutes in [15, 30]:
        regimes = summarize(
            first, [f"mom{minutes}_regime"]
        )
        regimes.to_csv(
            out / f"summary_momentum_{minutes}.csv",
            index=False
        )

    daily = (
        first[first["status"].eq("OK")]
        .groupby(
            ["family", "direction", "horizon_minutes", "event_date"],
            as_index=False
        )
        .agg(
            events=("event_id", "size"),
            mean_bp=("directional_bp", "mean"),
            median_bp=("directional_bp", "median"),
        )
    )
    daily.to_csv(out / "results_by_day.csv", index=False)

    config = {
        **vars(args),
        "production_modified": False,
        "costs_included": False,
        "baseline_comparison_done": False,
        "out_of_sample": False,
        "actual_signal_availability_confirmed": False,
        "session_timezone": (
            "Same naive clock as source dataset; must be confirmed"
        ),
        "new_setup_entry": "decision_time_plus_5min_open",
        "existing_signal_entry": "signal_time_plus_10min_open",
        "opening_volume_filter": False,
        "counters": counters,
    }
    (out / "config.json").write_text(
        json.dumps(config, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    print("\n=== КОЛИЧЕСТВО ОБНАРУЖЕННЫХ СОБЫТИЙ ===")
    print(
        ev.groupby(["family", "direction"])
        .size().reset_index(name="events")
        .to_string(index=False)
    )

    print("\n=== ПЕРВЫЕ ТОЧКИ ЭПИЗОДОВ: 30 МИНУТ ===")
    print(
        first_summary[
            first_summary["horizon_minutes"].eq(30)
        ].to_string(index=False)
    )

    print("\n=== РАБОЧИЕ СИГНАЛЫ ПО МОМЕНТУМУ 30 МИНУТ ===")
    regimes = summarize(first, ["mom30_regime"])
    print(
        regimes[
            regimes["horizon_minutes"].eq(30)
            & regimes["family"].isin(DIRECTIONS)
        ].to_string(index=False)
    )

    print(f"\nРезультаты: {out}")
    print("SQLite и рабочие файлы не изменены.")
    print("Нет издержек, независимого теста и базового сравнения.")
    print("Малое число событий не является ошибкой скрипта.")


if __name__ == "__main__":
    main()
