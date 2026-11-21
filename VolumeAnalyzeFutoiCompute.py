#!/usr/bin/env python3
# VolumeAnalyzeFutoiCompute.py - расчёт Net YUR % по данным FUTOI.
# Создан: 2026-11-21. Существующий функционал не меняет.
# Читает:  volume_analyze_futoi (наполняется Collector-ом)
# Пишет:   volume_analyze_futoi_signals (новая таблица)
#
# Метрика Net YUR %:
#   sum_long  = SUM(pos_long) WHERE clgroup='YUR'
#   sum_short = SUM(pos_short) WHERE clgroup='YUR' (обычно отрицательные)
#   net_yur_pct = (sum_long - |sum_short|) / (sum_long + |sum_short|) * 100
#   >0 — перевес лонгов юрлиц, <0 — перевес шортов, 0 — паритет.
# Идемпотентно: INSERT OR REPLACE по (secid, tradedate).

import sqlite3, sys
from VolumeAnalyzeConfig import DB_PATH


def init_schema(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS volume_analyze_futoi_signals (
            secid           TEXT NOT NULL,
            futures_ticker  TEXT NOT NULL,
            tradedate       TEXT NOT NULL,
            sum_long_yur    REAL,
            sum_short_yur   REAL,
            net_yur_pct     REAL,
            computed_at     TEXT DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (secid, tradedate)
        )
    """)
    con.commit()


def main():
    con = sqlite3.connect(DB_PATH)
    init_schema(con)

    last_date = con.execute(
        "SELECT MAX(tradedate) FROM volume_analyze_futoi"
    ).fetchone()[0]
    if not last_date:
        print("[SKIP] volume_analyze_futoi пуста - нечего считать")
        con.close(); return

    # Берём последний снимок по каждой паре (secid, futures_ticker) на last_date.
    # FUTOI за день содержит несколько 5-минутных срезов; для Net YUR % берём
    # срез с максимальным tradetime (конец сессии) — итоговая картина дня.
    rows = con.execute("""
        SELECT f.secid, f.futures_ticker,
               SUM(CASE WHEN f.clgroup='YUR' THEN f.pos_long  ELSE 0 END) AS sum_long_yur,
               SUM(CASE WHEN f.clgroup='YUR' THEN f.pos_short ELSE 0 END) AS sum_short_yur
        FROM volume_analyze_futoi f
        INNER JOIN (
            SELECT secid, futures_ticker, MAX(tradetime) AS mt
            FROM volume_analyze_futoi
            WHERE tradedate = ?
            GROUP BY secid, futures_ticker
        ) last ON last.secid = f.secid
              AND last.futures_ticker = f.futures_ticker
              AND last.mt = f.tradetime
        WHERE f.tradedate = ?
        GROUP BY f.secid, f.futures_ticker
    """, (last_date, last_date)).fetchall()

    if not rows:
        print(f"[SKIP] на {last_date} нет строк для расчёта")
        con.close(); return

    n_written = 0
    n_positive = 0
    n_negative = 0
    for secid, fut, sum_long, sum_short in rows:
        sum_long = float(sum_long or 0.0)
        sum_short = float(sum_short or 0.0)
        denom = sum_long + abs(sum_short)
        net_pct = ((sum_long - abs(sum_short)) / denom * 100.0) if denom > 0 else 0.0
        if net_pct > 0: n_positive += 1
        elif net_pct < 0: n_negative += 1
        con.execute(
            "INSERT OR REPLACE INTO volume_analyze_futoi_signals "
            "(secid, futures_ticker, tradedate, sum_long_yur, sum_short_yur, net_yur_pct) "
            "VALUES (?,?,?,?,?,?)",
            (secid, fut, last_date, sum_long, sum_short, net_pct)
        )
        n_written += 1
    con.commit()

    print(f"[OK] last_date={last_date} secids={n_written} "
          f"(лонг-перевес: {n_positive}, шорт-перевес: {n_negative})")

    # Топ-5 в лонг и топ-5 в шорт
    print("\n[TOP 5 LONG YUR]")
    for r in con.execute(
        "SELECT secid, futures_ticker, net_yur_pct FROM volume_analyze_futoi_signals "
        "WHERE tradedate=? ORDER BY net_yur_pct DESC LIMIT 5", (last_date,)
    ):
        print(f"  {r[0]:8s} {r[1]:8s}  {r[2]:+6.1f}%")
    print("[TOP 5 SHORT YUR]")
    for r in con.execute(
        "SELECT secid, futures_ticker, net_yur_pct FROM volume_analyze_futoi_signals "
        "WHERE tradedate=? ORDER BY net_yur_pct ASC LIMIT 5", (last_date,)
    ):
        print(f"  {r[0]:8s} {r[1]:8s}  {r[2]:+6.1f}%")

    con.close()


if __name__ == '__main__':
    main()
