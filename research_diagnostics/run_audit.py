import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd


TABLES = [
    "yur_limit_absorption",
    "tradestats_data",
    "futoi_data",
    "candles_cache",
]

SHIFTS = [-10, -5, 0, 5, 10]


def parse_datetime(values):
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

    return result


def combine_datetime(df):
    return parse_datetime(
        df["tradedate"].astype("string")
        + " "
        + df["tradetime"].astype("string")
    )


def write_csv(df, path):
    df.to_csv(path, index=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--db",
        default="/home/kalian/moexbot/futoi.db",
    )
    parser.add_argument("--symbol", default="SiZ6")
    parser.add_argument("--start", default=None)
    parser.add_argument("--end", default=None)
    parser.add_argument("--timezone", default="UNCONFIRMED")
    args = parser.parse_args()

    db = Path(args.db).resolve()
    if not db.is_file():
        raise SystemExit(f"База не найдена: {db}")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    out = Path(__file__).resolve().parent / "results" / run_id
    out.mkdir(parents=True)

    manifest = {
        "run_id": run_id,
        "stage": "source_and_time_audit",
        "db_path": str(db),
        "symbol": args.symbol,
        "start": args.start,
        "end": args.end,
        "source_timezone": args.timezone,
        "pandas_version": pd.__version__,
        "sqlite_version": sqlite3.sqlite_version,
        "database_modified": False,
        "snapshot_mode": "sqlite_read_transaction",
    }

    uri = db.as_uri() + "?mode=ro"
    loaded = {}
    issues = []

    with sqlite3.connect(uri, uri=True, timeout=30) as conn:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")

        present = pd.read_sql_query("""
            SELECT name, sql
            FROM sqlite_master
            WHERE type='table'
            ORDER BY name
        """, conn)
        write_csv(present, out / "tables.csv")
        names = set(present["name"])

        for table in TABLES:
            if table not in names:
                issues.append({
                    "source": table,
                    "issue": "missing_table",
                    "count": 1,
                })
                continue

            schema = pd.read_sql_query(
                f'PRAGMA table_info("{table}")',
                conn,
            )
            write_csv(schema, out / f"{table}_schema.csv")

            columns = set(schema["name"])
            date_col = (
                "bar_ts" if table == "yur_limit_absorption"
                else "begin" if table == "candles_cache"
                else "tradedate"
            )

            required = {"symbol", date_col}
            if not required.issubset(columns):
                issues.append({
                    "source": table,
                    "issue": "missing_required_columns",
                    "count": len(required - columns),
                })
                continue

            where = ["symbol=?"]
            params = [args.symbol]

            if args.start:
                where.append(f'"{date_col}" >= ?')
                params.append(args.start)

            if args.end:
                end_exclusive = (
                    pd.Timestamp(args.end) + pd.Timedelta(days=1)
                ).strftime("%Y-%m-%d")
                where.append(f'"{date_col}" < ?')
                params.append(end_exclusive)

            df = pd.read_sql_query(
                f'SELECT * FROM "{table}" WHERE '
                + " AND ".join(where),
                conn,
                params=params,
            )
            loaded[table] = df

        conn.rollback()

    summary = []

    for table, df in loaded.items():
        if table in {"tradestats_data", "futoi_data"}:
            df["dt"] = combine_datetime(df)
        else:
            column = (
                "bar_ts" if table == "yur_limit_absorption"
                else "begin"
            )
            df["dt"] = parse_datetime(df[column])

        invalid = df[df["dt"].isna()].copy()
        write_csv(invalid, out / f"{table}_invalid_time.csv")

        if not invalid.empty:
            issues.append({
                "source": table,
                "issue": "invalid_datetime",
                "count": len(invalid),
            })

        valid = df[df["dt"].notna()].copy()

        summary.append({
            "table": table,
            "rows": len(df),
            "valid_time_rows": len(valid),
            "first_time": valid["dt"].min(),
            "last_time": valid["dt"].max(),
        })

        if not valid.empty:
            valid["audit_date"] = valid["dt"].dt.strftime("%Y-%m-%d")
            group_cols = ["audit_date"]

            if table == "futoi_data":
                group_cols.append("clgroup")

            coverage = (
                valid.groupby(group_cols, dropna=False)
                .size()
                .reset_index(name="rows")
            )
            write_csv(coverage, out / f"{table}_coverage.csv")

        loaded[table] = valid

    summary_df = pd.DataFrame(summary)
    write_csv(summary_df, out / "source_summary.csv")

    duplicate_sources = set()

    for table, df in loaded.items():
        keys = ["symbol", "dt"]

        if table == "futoi_data":
            keys.append("clgroup")
        elif table == "candles_cache" and "period" in df.columns:
            keys.append("period")
        elif table == "yur_limit_absorption":
            keys.append("signal_type")

        duplicates = df[
            df.duplicated(keys, keep=False)
        ].sort_values(keys)

        write_csv(duplicates, out / f"{table}_duplicates.csv")

        if not duplicates.empty:
            duplicate_sources.add(table)
            issues.append({
                "source": table,
                "issue": "duplicate_time_key",
                "count": len(duplicates),
            })

    ts = loaded.get("tradestats_data", pd.DataFrame())
    candles = loaded.get("candles_cache", pd.DataFrame())
    oi = loaded.get("futoi_data", pd.DataFrame())
    signals = loaded.get("yur_limit_absorption", pd.DataFrame())

    if not ts.empty:
        checks = ts.copy()
        checks["volume_residual"] = (
            checks["vol"] - checks["vol_b"] - checks["vol_s"]
        )
        checks["oi_residual"] = (
            checks["d_oi"]
            - (checks["oi_close"] - checks["oi_open"])
        )

        bad_volume = (
            checks[["vol", "vol_b", "vol_s"]].isna().any(axis=1)
            | checks[["vol", "vol_b", "vol_s"]].lt(0).any(axis=1)
            | checks["volume_residual"].ne(0)
        )
        bad_oi = (
            checks[["d_oi", "oi_open", "oi_close"]].isna().any(axis=1)
            | checks["oi_residual"].ne(0)
        )

        write_csv(
            checks[bad_volume],
            out / "tradestats_volume_issues.csv",
        )
        write_csv(
            checks[bad_oi],
            out / "tradestats_oi_issues.csv",
        )

        issues.extend([
            {
                "source": "tradestats_data",
                "issue": "volume_consistency",
                "count": int(bad_volume.sum()),
            },
            {
                "source": "tradestats_data",
                "issue": "oi_consistency",
                "count": int(bad_oi.sum()),
            },
        ])

    if not candles.empty:
        if "period" in candles.columns:
            write_csv(
                candles[~candles["period"].eq("5min")],
                out / "candles_other_periods.csv",
            )
            candles = candles[
                candles["period"].eq("5min")
            ].copy()

        bad_candles = (
            candles[["open", "high", "low", "close", "volume"]]
            .isna().any(axis=1)
            | candles["volume"].lt(0)
            | candles["high"].lt(
                candles[["open", "close", "low"]].max(axis=1)
            )
            | candles["low"].gt(
                candles[["open", "close", "high"]].min(axis=1)
            )
        )
        write_csv(
            candles[bad_candles],
            out / "candles_ohlcv_issues.csv",
        )
        issues.append({
            "source": "candles_cache",
            "issue": "ohlcv_consistency",
            "count": int(bad_candles.sum()),
        })

    shift_summary = []

    if (
        not ts.empty
        and not candles.empty
        and "tradestats_data" not in duplicate_sources
        and not candles.duplicated(["symbol", "dt"]).any()
    ):
        candle_right = candles[
            ["symbol", "dt", "volume"]
        ].rename(columns={"dt": "candle_time"})

        daily_rows = []

        for shift in SHIFTS:
            left = ts[["symbol", "dt", "vol"]].copy()
            left["candle_time"] = (
                left["dt"] + pd.Timedelta(minutes=shift)
            )

            merged = left.merge(
                candle_right,
                on=["symbol", "candle_time"],
                how="left",
                validate="one_to_one",
                indicator=True,
            )

            matched = merged["_merge"].eq("both")
            merged["exact_match"] = matched & np.isclose(
                merged["vol"],
                merged["volume"],
                rtol=0,
                atol=0,
                equal_nan=False,
            )

            matched_n = int(matched.sum())
            exact_n = int(merged["exact_match"].sum())

            shift_summary.append({
                "shift_minutes": shift,
                "ts_rows": len(left),
                "matched_rows": matched_n,
                "exact_matches": exact_n,
                "exact_pct_of_matched": (
                    100 * exact_n / matched_n
                    if matched_n else np.nan
                ),
                "exact_pct_of_all_ts": (
                    100 * exact_n / len(left)
                    if len(left) else np.nan
                ),
            })

            merged["date"] = merged["dt"].dt.strftime("%Y-%m-%d")
            merged["time_matched"] = matched

            daily = (
                merged.groupby("date", as_index=False)
                .agg(
                    ts_rows=("dt", "size"),
                    matched_rows=("time_matched", "sum"),
                    exact_matches=("exact_match", "sum"),
                )
            )
            daily["shift_minutes"] = shift
            daily_rows.append(daily)

            write_csv(
                merged[~merged["exact_match"]],
                out / f"shift_{shift:+d}_mismatches.csv",
            )

        write_csv(
            pd.concat(daily_rows, ignore_index=True),
            out / "shift_by_day.csv",
        )
    else:
        issues.append({
            "source": "time_alignment",
            "issue": "comparison_skipped_empty_or_duplicate_source",
            "count": 1,
        })

    shift_df = pd.DataFrame(shift_summary)
    write_csv(shift_df, out / "shift_summary.csv")

    if not oi.empty:
        oi = oi.sort_values(
            ["symbol", "clgroup", "dt", "id"]
        ).copy()

        groups = oi.groupby(
            ["symbol", "clgroup"],
            sort=False,
        )

        oi["prev_dt"] = groups["dt"].shift()
        oi["prev_sess_id"] = groups["sess_id"].shift()
        oi["gap_minutes"] = (
            oi["dt"] - oi["prev_dt"]
        ).dt.total_seconds() / 60

        oi["delta_long"] = groups["pos_long"].diff()
        oi["delta_short_raw"] = groups["pos_short"].diff()
        oi["delta_short"] = -oi["delta_short_raw"]
        oi["delta_gross"] = (
            oi["delta_long"] + oi["delta_short"]
        )
        oi["delta_net"] = (
            oi["delta_long"] - oi["delta_short"]
        )

        oi["same_session"] = (
            oi["sess_id"].notna()
            & oi["prev_sess_id"].notna()
            & oi["sess_id"].eq(oi["prev_sess_id"])
        )
        oi["exact_5m"] = (
            oi["gap_minutes"].eq(5)
            & oi["same_session"]
        )

        write_csv(
            oi[~oi["exact_5m"]],
            out / "futoi_interval_issues.csv",
        )

        gap_counts = (
            oi.groupby(
                ["clgroup", "gap_minutes", "same_session"],
                dropna=False,
            )
            .size()
            .reset_index(name="rows")
        )
        write_csv(gap_counts, out / "futoi_gap_counts.csv")

        bad_signs = (
            oi[["pos_long", "pos_short"]].isna().any(axis=1)
            | oi["pos_long"].lt(0)
            | oi["pos_short"].gt(0)
        )
        write_csv(
            oi[bad_signs],
            out / "futoi_sign_issues.csv",
        )

        if "trade_session_date" in oi.columns:
            different_dates = (
                oi["trade_session_date"].notna()
                & oi["tradedate"].astype(str).ne(
                    oi["trade_session_date"].astype(str)
                )
            )
            write_csv(
                oi[different_dates],
                out / "futoi_session_date_differences.csv",
            )

        if "pos" in oi.columns:
            oi["pos_residual"] = (
                oi["pos"] - (oi["pos_long"] + oi["pos_short"])
            )
            write_csv(
                oi[oi["pos_residual"].ne(0)],
                out / "futoi_pos_residuals.csv",
            )

        manifest["futoi_exact_5m_rows"] = int(
            oi["exact_5m"].sum()
        )
        manifest["futoi_nonstandard_rows"] = int(
            (~oi["exact_5m"]).sum()
        )

    if not signals.empty:
        signals["date"] = signals["dt"].dt.strftime("%Y-%m-%d")
        signal_counts = (
            signals.groupby(
                ["date", "signal_type"],
                dropna=False,
            )
            .size()
            .reset_index(name="events")
        )
        write_csv(signal_counts, out / "signal_counts.csv")

        availability_cols = [
            col for col in signals.columns
            if any(
                token in col.lower()
                for token in ["created", "updated", "available", "received"]
            )
        ]
        manifest["signal_availability_candidate_columns"] = (
            availability_cols
        )
        manifest["signal_availability_confirmed"] = False

    issue_df = pd.DataFrame(
        issues,
        columns=["source", "issue", "count"],
    )
    write_csv(issue_df, out / "issues_summary.csv")

    manifest["finished_at_utc"] = datetime.now(
        timezone.utc
    ).isoformat()
    manifest["alignment_selected_automatically"] = False

    (out / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print("\n=== ПОКРЫТИЕ ИСТОЧНИКОВ ===")
    print(summary_df.to_string(index=False))

    print("\n=== СОПОСТАВЛЕНИЕ СВЕЧЕЙ И TRADESTATS ===")
    print("candle_time = tradestats_time + shift_minutes")
    if shift_df.empty:
        print("Проверка не выполнена. Смотрите issues_summary.csv")
    else:
        print(shift_df.to_string(index=False))

    print("\n=== ПРОБЛЕМЫ И ПРОВЕРКИ ===")
    print(issue_df.to_string(index=False))

    print("\n=== ОГРАНИЧЕНИЯ ===")
    print(f"Часовой пояс источника: {args.timezone}")
    print("Время реальной доступности рабочих сигналов не подтверждено.")
    print("Сдвиг времени автоматически не выбран.")
    print("Рабочая БД и рабочие файлы не изменены.")

    print(f"\nОтчёты: {out}")


if __name__ == "__main__":
    main()
