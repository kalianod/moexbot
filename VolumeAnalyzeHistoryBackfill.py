#!/usr/bin/env python3
"""
VolumeAnalyzeHistoryBackfill.py - точечная дозагрузка РАННЕГО периода
в volume_analyze_daily, чтобы будних сессий хватило на скользящее окно.
Создан 2026-11-21. Существующие скрипты НЕ изменяет.
Переиспользует VolumeAnalyzeCollector.fetch_one с датой отсчёта в прошлом.
Использование: python3 VolumeAnalyzeHistoryBackfill.py 2026-08-22 28
"""
import sys, sqlite3, datetime as dt, time
import VolumeAnalyzeCollector as C
from VolumeAnalyzeConfig import DB_PATH, API_SLEEP_SEC


def main():
    if len(sys.argv) < 3:
        print("Использование: python3 VolumeAnalyzeHistoryBackfill.py END_DATE DAYS")
        sys.exit(1)
    end = dt.date.fromisoformat(sys.argv[1])
    days = int(sys.argv[2])
    con = sqlite3.connect(DB_PATH)
    q = "SELECT COUNT(DISTINCT tradedate) FROM volume_analyze_daily"
    before = con.execute(q).fetchone()[0]
    secids = [r[0] for r in con.execute(
        "SELECT DISTINCT secid FROM volume_analyze_daily").fetchall()]
    print(f"[INFO] окно {(end - dt.timedelta(days=days))} .. {end} (сам {end} исключён)")
    print(f"[INFO] бумаг: {len(secids)} | сессий до: {before}")
    total = 0
    for i, s in enumerate(secids, 1):
        n = C.fetch_one(con, s, end, days_override=days)
        total += n
        if i % 25 == 0:
            print(f"  [{i}/{len(secids)}] накоплено строк: {total}")
        time.sleep(API_SLEEP_SEC)
    con.commit()
    after = con.execute(q).fetchone()[0]
    wd = con.execute(q + " WHERE strftime('%w',tradedate) NOT IN ('0','6')").fetchone()[0]
    print(f"[OK] строк добавлено/обновлено: {total}")
    print(f"[OK] сессий всего: {before} -> {after} | будних: {wd} (нужно 79)")
    con.close()


if __name__ == '__main__':
    main()
