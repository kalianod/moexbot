#!/usr/bin/env python3
# VolumeAnalyzeCompute.py - расчёт сигналов по 60-сессионному окну.
# Создан: 2026-11-21. Существующий функционал не меняет.
# Логика:
#   - окно = 60 последних tradedate из volume_analyze_daily (единый MOEX-календарь)
#   - для каждой акции: sum_60d, avg_60d = sum/60, last_day = value последней сессии
#   - ratio = last_day / avg_60d
#   - is_signal: см. актуальные пороги в VolumeAnalyzeConfig (v12).
#     Это МАРКЕР аномалии, не валидированный сигнал на покупку.
#   - бумаги с <60 сессиями в окне - исключаются из сигналов (по требованию)
# Идемпотентно: INSERT OR REPLACE по (secid, tradedate) в volume_analyze_signals.
#
# [UPDATE v4] ДОПОЛНЕНИЯ (исходная логика выше не изменена):
#   consecutive_high_volume_days - серия дней ratio>=1.7, у каждого дня
#                                  СВОЁ скользящее среднее за 60 сессий
#   last_day_change_pct          - (close-open)/open*100 строго за last_date
#   avg_60d_abs_change_pct       - средний РАЗМЕР движения за 60 сессий

import os, sys, sqlite3, datetime as dt
from VolumeAnalyzeConfig import (
    RATIO_MIN, RATIO_MAX, PRICE_CHANGE_MIN_PCT, MIN_AVG_60D_RUB,
    DB_PATH, WINDOW_SESSIONS, MIN_SUM_RUB, SIGNAL_MULT, EXCLUDE_WEEKENDS,
    VOLUME_BASELINE_ALL_BARS,
)

# [UPDATE v5] только будние сессии; праздник 2026-11-04 оставлен сознательно
_WD_FILTER = " AND strftime('%w',tradedate) NOT IN ('0','6')" if EXCLUDE_WEEKENDS else ""

# [UPDATE v4] глубина серии: нужно 60+20-1=79 сессий истории (в БД 87)
STREAK_MAX_DAYS = 20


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
    # [UPDATE v4] только ДОБАВЛЕНИЕ колонок; существующие не меняются
    for col, typ in (('consecutive_high_volume_days', 'INTEGER'),
                     ('last_day_change_pct', 'REAL'),
                     ('avg_60d_abs_change_pct', 'REAL')):
        try:
            con.execute(f"ALTER TABLE volume_analyze_signals ADD COLUMN {col} {typ}")
        except sqlite3.OperationalError:
            pass   # колонка уже существует
    con.commit()


def compute_streak_days(con, secid, streak_dates):
    """[UPDATE v4] Серия дней подряд с ratio >= SIGNAL_MULT.
    Для каждого дня берётся СВОЁ среднее за WINDOW_SESSIONS сессий,
    заканчивающееся этим днём (скользящее окно, не фиксированная база).
    """
    if len(streak_dates) < WINDOW_SESSIONS:
        return 0
    ph = ",".join("?" * len(streak_dates))
    vals = dict(con.execute(
        f"SELECT tradedate, value_rub FROM volume_analyze_daily "
        f"WHERE secid=? AND tradedate IN ({ph})", (secid, *streak_dates)
    ).fetchall())
    streak = 0
    limit = min(STREAK_MAX_DAYS, len(streak_dates) - WINDOW_SESSIONS + 1)
    for i in range(limit):
        win = streak_dates[i:i + WINDOW_SESSIONS]
        if any(vals.get(d) is None for d in win):
            break
        avg_i = sum(vals[d] for d in win) / WINDOW_SESSIONS
        if avg_i <= 0:
            break
        if (vals[streak_dates[i]] / avg_i) >= SIGNAL_MULT:
            streak += 1
        else:
            break
    return streak


def compute_price_metrics(con, secid, dates, last_date):
    """[UPDATE v4] Движение свечи последней сессии и средний РАЗМЕР движения.
    Возвращает (last_day_change_pct, avg_60d_abs_change_pct).
    День берётся ЯВНЫМ сравнением d == last_date (не первая строка выборки).
    """
    ph = ",".join("?" * len(dates))
    rows = con.execute(
        f"SELECT tradedate, open, close FROM volume_analyze_daily "
        f"WHERE secid=? AND tradedate IN ({ph})", (secid, *dates)
    ).fetchall()
    last_chg = 0.0
    abs_list = []
    for d, o, c in rows:
        if o is None or c is None or o <= 0:
            continue
        chg = (c - o) / o * 100.0
        abs_list.append(abs(chg))
        if d == last_date:
            last_chg = chg
    avg_abs = (sum(abs_list) / len(abs_list)) if abs_list else 0.0
    return last_chg, avg_abs


def main():
    con = sqlite3.connect(DB_PATH)
    init_schema(con)

    dates = [r[0] for r in con.execute(
        "SELECT DISTINCT tradedate FROM volume_analyze_daily WHERE 1=1" + _WD_FILTER + " "
        "ORDER BY tradedate DESC LIMIT ?", (WINDOW_SESSIONS,)
    ).fetchall()]
    if len(dates) < WINDOW_SESSIONS:
        print(f"[SKIP] сессий в окне {len(dates)} < {WINDOW_SESSIONS} - пропускаю")
        con.close(); return

    last_date = dates[0]
    placeholders = ",".join("?" * len(dates))

    # [v12] База объёма - ВСЕ бары (вкл. выходные), сигнальный день остаётся будним.
    if VOLUME_BASELINE_ALL_BARS:
        vol_dates = [r[0] for r in con.execute(
            "SELECT DISTINCT tradedate FROM volume_analyze_daily "
            "ORDER BY tradedate DESC LIMIT ?", (WINDOW_SESSIONS,)
        ).fetchall()]
    else:
        vol_dates = dates
    if len(vol_dates) < WINDOW_SESSIONS:
        print(f"[SKIP] баров для базы объёма {len(vol_dates)} < {WINDOW_SESSIONS}")
        con.close(); return
    vol_ph = ",".join("?" * len(vol_dates))

    # [UPDATE v4] удлинённый список дат для скользящего среднего серии
    streak_dates = [r[0] for r in con.execute(
        "SELECT DISTINCT tradedate FROM volume_analyze_daily WHERE 1=1" + ("" if VOLUME_BASELINE_ALL_BARS else _WD_FILTER) + " "
        "ORDER BY tradedate DESC LIMIT ?", (WINDOW_SESSIONS + STREAK_MAX_DAYS - 1,)
    ).fetchall()]

    secids = [r[0] for r in con.execute(
        "SELECT DISTINCT secid FROM volume_analyze_daily"
    ).fetchall()]

    n_total = 0
    n_with_60 = 0
    n_signals = 0
    for secid in secids:
        rows = con.execute(
            f"SELECT tradedate, value_rub FROM volume_analyze_daily "
            f"WHERE secid=? AND tradedate IN ({vol_ph})",
            (secid, *vol_dates)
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
        # [UPDATE v9] Строгая фильтрация на основе бэктеста 2026
        # [UPDATE v9] Считаем метрики цены ДО проверки is_signal
        last_day_change_pct, avg_60d_abs_change_pct = compute_price_metrics(con, secid, dates, last_date)

        # [UPDATE v10] Ловим и рост, и падение с симметричным порогом
        is_signal = 1 if (
            ratio >= RATIO_MIN and
            ratio <= RATIO_MAX and
            avg >= MIN_AVG_60D_RUB and
            abs(last_day_change_pct) >= PRICE_CHANGE_MIN_PCT
        ) else 0
        
        signal_type = None
        if is_signal:
            signal_type = 'Рост' if last_day_change_pct > 0 else 'Падение'
        n_signals += is_signal

        # [UPDATE v4] серия дней; исходный расчёт выше не изменён
        streak = compute_streak_days(con, secid, streak_dates)

        con.execute(
            "INSERT OR REPLACE INTO volume_analyze_signals "
            "(secid,tradedate,sessions,sum_60d_rub,avg_60d_rub,last_day_rub,ratio,is_signal,"
            "consecutive_high_volume_days,last_day_change_pct,avg_60d_abs_change_pct,signal_type) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (secid, last_date, len(rows), sum_rub, avg, last_day, ratio, is_signal,
             streak, last_day_change_pct, avg_60d_abs_change_pct, signal_type)
        )
        con.commit()

    print(f"[OK] last_date={last_date} sessions_in_window={len(dates)}")
    print(f"[OK] secids_total={n_total} secids_with_60sessions={n_with_60} signals={n_signals}")

    print("\n[TOP RATIO - все бумаги с 60+ сессиями; FIRE = маркер по порогам Config, топ-10]")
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
