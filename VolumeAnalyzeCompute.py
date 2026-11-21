#!/usr/bin/env python3
# VolumeAnalyzeCompute.py - расчёт сигналов по 60-сессионному окну.
# Создан: 2026-11-21. Существующий функционал не меняет.
# Логика:
#   - окно = 60 последних tradedate из volume_analyze_daily (единый MOEX-календарь)
#   - для каждой акции: sum_60d, avg_60d = sum/60, last_day = value последней сессии
#   - ratio = last_day / avg_60d
#   - is_signal = 1, если ratio >= 1.7 И sum_60d > 60 млн руб.
#   - бумаги с <60 сессиями в окне - исключаются из сигналов (по требованию)
# Идемпотентно: INSERT OR REPLACE по (secid, tradedate) в volume_analyze_signals.

import os, sys, sqlite3, datetime as dt
from VolumeAnalyzeConfig import (
    DB_PATH, WINDOW_SESSIONS, MIN_SUM_RUB, SIGNAL_MULT,
)


def init_schema(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS volume_analyze_signals (
            secid       TEXT NOT NULL,
            tradedate   TEXT NOT NULL,
            sessions    INTEGER,
            sum_60d_rub REAL,
            avg_60d_rub REAL,
            last_day_rub REAL,
            ratio       REAL,
            is_signal   INTEGER DEFAULT 0,
            computed_at TEXT DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (secid, tradedate)
        )
    """)
    con.commit()


def main():
    con = sqlite3.connect(DB_PATH)
    init_schema(con)

    dates = [r[0] for r in con.execute(
        "SELECT DISTINCT tradedate FROM volume_analyze_daily "
        "ORDER BY tradedate DESC LIMIT ?", (WINDOW_SESSIONS,)
    ).fetchall()]
    if len(dates) < WINDOW_SESSIONS:
        print(f"[SKIP] сессий в окне {len(dates)} < {WINDOW_SESSIONS} - пропускаю")
        con.close(); return

    last_date = dates[0]
    placeholders = ",".join("?" * len(dates))

    secids = [r[0] for r in con.execute(
        "SELECT DISTINCT secid FROM volume_analyze_daily"
    ).fetchall()]

    n_total = 0
    n_with_60 = 0
    n_signals = 0
    for secid in secids:
        rows = con.execute(
            f"SELECT tradedate, value_rub FROM volume_analyze_daily "
            f"WHERE secid=? AND tradedate IN ({placeholders})",
            (secid, *dates)
        ).fetchall()
        n_total += 1
        if len(rows) < WINDOW_SESSIONS:
            continue
        n_with_60 += 1
        sum_rub = sum(r[1] for r in rows if r[1] is not None)
        avg = sum_rub / WINDOW_SESSIONS
        last_day = next((r[1] for r in rows if r[0] == last_date), 0.0) or 0.0
        ratio = (last_day / avg) if avg > 0 else 0.0
        # [UPDATE 2026-11-21] Фильтр по СРЕДНЕМУ обороту (avg), а не по сумме.
        # Раньше: sum_rub > MIN_SUM_RUB. Теперь: avg > MIN_SUM_RUB.
        # Смысл: сигнал только для ликвидных бумаг (средний дневной оборот > 60 млн ₽).
        is_signal = 1 if (ratio >= SIGNAL_MULT and avg > MIN_SUM_RUB) else 0
        n_signals += is_signal
        con.execute(
            "INSERT OR REPLACE INTO volume_analyze_signals "
            "(secid,tradedate,sessions,sum_60d_rub,avg_60d_rub,last_day_rub,ratio,is_signal) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (secid, last_date, len(rows), sum_rub, avg, last_day, ratio, is_signal)
        )
    con.commit()

    print(f"[OK] last_date={last_date} sessions_in_window={len(dates)}")
    print(f"[OK] secids_total={n_total} secids_with_60sessions={n_with_60} signals={n_signals}")

    print("\n[TOP RATIO - все бумаги с 60+ сессиями (сигнал = avg>60M и ratio>=1.7), топ-10]")
    for row in con.execute(
        "SELECT secid, ratio, last_day_rub, avg_60d_rub, sum_60d_rub, is_signal "
        "FROM volume_analyze_signals WHERE tradedate=? "
        "ORDER BY ratio DESC LIMIT 10", (last_date,)
    ):
        s, r, ld, av, sum_rub, sig = row
        flag = "FIRE" if sig else "    "
        print(f"  {flag} {s:8s} ratio={r:5.2f} last_day={ld/1e6:8.1f}M avg={av/1e6:7.1f}M sum={sum_rub/1e6:7.0f}M")

    con.close()


if __name__ == "__main__":
    main()
