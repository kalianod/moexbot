# -*- coding: utf-8 -*-
"""
streak_bounce_check_v1.py
Проверка: не является ли "разворот после сильного дня" микроструктурным
bid-ask bounce / дискретностью шага цены, а не торгуемым эффектом.

Только чтение: futoi.db, streak_moex_echelons_v1.csv,
streak_benchmark_events_v1.csv. Ничего существующего не перезаписывает.

Выход:
- streak_bounce_by_price_v1.csv
- streak_bounce_by_turnover_v1.csv
- streak_bounce_by_range_v1.csv
- streak_bounce_by_echelon_v1.csv
- streak_bounce_legs_v1.csv
- streak_bounce_log_v1.txt
"""

import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd

DB_PATH = Path("futoi.db")
ECH_CSV = Path("streak_moex_echelons_v1.csv")
EVENTS_CSV = Path("streak_benchmark_events_v1.csv")
LOG_TXT = Path("streak_bounce_log_v1.txt")

HYPOTHESES = ["event_strong_high_volume", "event_strong_normal_volume"]
# Эти 4 гипотезы разбивают всю валидную выборку -> из них собираем рыночный пул.
POOL_FLAGS = ["event_strong_high_volume", "event_strong_normal_volume",
              "event_normal_high_volume", "event_normal_normal_volume"]
BONF_T = 2.772921294608662
TURNLOOK = 20


def log(m):
    print(m)
    with LOG_TXT.open("a", encoding="utf-8") as f:
        f.write(str(m) + "\n")


def clust(frame, col="excess_close_to_close"):
    """Среднее по дням и t с кластеризацией по дате."""
    if frame.empty or col not in frame:
        return dict(days=0, mean_bp=np.nan, median_bp=np.nan, t_day=np.nan)
    d = frame.groupby("event_date")[col].mean()
    n = len(d); m = d.mean()
    s = d.std(ddof=1) if n > 1 else np.nan
    t = m / s * np.sqrt(n) if (n > 1 and s and s > 0) else np.nan
    return dict(days=n, mean_bp=m * 10000,
                median_bp=frame[col].median() * 10000, t_day=t)


def bucket_table(frame, key):
    rows = []
    for h in HYPOTHESES:
        sub_h = frame[frame["hypothesis"] == h]
        for b, sub in sub_h.groupby(key, observed=True):
            st = clust(sub)
            st.update(hypothesis=h, bucket=str(b), events=len(sub),
                      tickers=sub["secid"].nunique(),
                      significant=abs(st["t_day"]) >= BONF_T if pd.notna(st["t_day"]) else False)
            rows.append(st)
    return pd.DataFrame(rows)


def main() -> int:
    LOG_TXT.write_text("", encoding="utf-8")
    for p in (DB_PATH, ECH_CSV, EVENTS_CSV):
        if not p.exists():
            log(f"ОШИБКА: нет файла {p.resolve()}")
            return 1

    have = list(pd.read_csv(EVENTS_CSV, nrows=1).columns)
    log(f"Колонок в файле событий: {len(have)}")
    log(f"Есть fwd_open_to_close: {'fwd_open_to_close' in have}")

    need = ["secid", "event_date", "hypothesis", "excess_close_to_close", "fwd_close_to_close"]
    miss = [c for c in need if c not in have]
    if miss:
        log(f"ОШИБКА: нет обязательных колонок {miss}")
        return 1
    use = [c for c in need + ["fwd_open_to_close", "ret_1d", "benchmark_return"] if c in have]
    ev = pd.read_csv(EVENTS_CSV, usecols=use, parse_dates=["event_date"])
    log(f"Загружено событий: {len(ev)}")

    # --- цены и обороты берём из базы: схема известна, не угадываем ---
    con = sqlite3.connect(DB_PATH)
    try:
        d = pd.read_sql_query(
            "SELECT secid, tradedate, close, high, low, value_rub "
            "FROM volume_analyze_daily ORDER BY secid, tradedate", con)
    finally:
        con.close()
    d["event_date"] = pd.to_datetime(d["tradedate"])
    d = d.sort_values(["secid", "event_date"]).reset_index(drop=True)
    # Причинный медианный оборот за 20 предыдущих баров (без текущего дня).
    d["turn20"] = (d.groupby("secid", sort=False)["value_rub"].shift(1)
                    .rolling(TURNLOOK, min_periods=TURNLOOK).median()
                    .reset_index(drop=True))
    d["rel_range"] = np.where(d["close"] > 0, (d["high"] - d["low"]) / d["close"], np.nan)

    ech = pd.read_csv(ECH_CSV)
    ech["is_share"] = ech["is_share"].astype(str).str.lower().isin(["true", "1"])

    ev = ev.merge(d[["secid", "event_date", "close", "turn20", "rel_range"]],
                  on=["secid", "event_date"], how="left")
    ev = ev.merge(ech[["symbol", "iss_listlevel", "is_share"]],
                  left_on="secid", right_on="symbol", how="left")
    log(f"Событий с ценой: {ev['close'].notna().sum()} из {len(ev)}")
    ev = ev[ev["is_share"] == True].copy()

    ev["price_bucket"] = pd.cut(ev["close"], [0, 1, 10, 100, np.inf],
                                labels=["<1R", "1-10R", "10-100R", ">100R"])
    ev["turn_bucket"] = pd.qcut(ev["turn20"].rank(method="first"), 3,
                                labels=["T1_thin", "T2_mid", "T3_thick"])
    ev["range_bucket"] = pd.qcut(ev["rel_range"].rank(method="first"), 3,
                                 labels=["R1_narrow", "R2_mid", "R3_wide"])
    ev["echelon"] = ev["iss_listlevel"].map({1: "L1", 2: "L2", 3: "L3"})

    for key, path in [("price_bucket", "streak_bounce_by_price_v1.csv"),
                      ("turn_bucket", "streak_bounce_by_turnover_v1.csv"),
                      ("range_bucket", "streak_bounce_by_range_v1.csv"),
                      ("echelon", "streak_bounce_by_echelon_v1.csv")]:
        t = bucket_table(ev, key)
        t.to_csv(path, index=False, encoding="utf-8-sig")
        log(f"\n=== Разрез: {key} ===")
        log(t[["hypothesis", "bucket", "events", "tickers", "days",
               "mean_bp", "median_bp", "t_day", "significant"]].round(3).to_string(index=False))

    # --- разложение на overnight и intraday ---
    if "fwd_open_to_close" not in ev.columns:
        log("\nРазложение на ноги невозможно: нет fwd_open_to_close.")
        return 0

    ev["leg_overnight"] = (1 + ev["fwd_close_to_close"]) / (1 + ev["fwd_open_to_close"]) - 1
    ev["leg_intraday"] = ev["fwd_open_to_close"]

    # Рыночный пул той же даты = объединение 4 condition-гипотез.
    pool = ev[ev["hypothesis"].isin(POOL_FLAGS)].copy()
    agg = (pool.groupby("event_date")[["leg_overnight", "leg_intraday"]]
              .agg(["sum", "count"]))
    # Плоские имена колонок: join с MultiIndex не допускается.
    agg.columns = [f"{a}__{b}" for a, b in agg.columns]
    agg = agg.reset_index()
    legs = []
    for h in HYPOTHESES:
        sub = ev[ev["hypothesis"] == h].copy()
        j = sub.merge(agg, on="event_date", how="left")
        for leg in ["leg_overnight", "leg_intraday"]:
            s = j[f"{leg}__sum"] - j[leg]
            n = j[f"{leg}__count"] - 1
            # Бенчмарк: средний рынок той же даты БЕЗ самой бумаги.
            j[f"{leg}_excess"] = np.where(n > 0, j[leg] - s / n, np.nan)
        rows = []
        for key in ["price_bucket", "turn_bucket", "echelon"]:
            for b, g in j.groupby(key, observed=True):
                r = dict(hypothesis=h, cut=key, bucket=str(b), events=len(g))
                for leg in ["leg_overnight", "leg_intraday"]:
                    st = clust(g, f"{leg}_excess")
                    r[f"{leg}_bp"] = st["mean_bp"]
                    r[f"{leg}_t"] = st["t_day"]
                rows.append(r)
        legs.extend(rows)
    lt = pd.DataFrame(legs)
    lt.to_csv("streak_bounce_legs_v1.csv", index=False, encoding="utf-8-sig")
    log("\n=== ДВЕ НОГИ: overnight (взять нельзя) vs intraday (взять можно) ===")
    log("Бенчмарк здесь = средний рынок той же даты без самой бумаги (не матчед).")
    log(lt.round(2).to_string(index=False))
    log("\nГотово. База и существующие CSV не изменялись.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
