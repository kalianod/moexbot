#!/usr/bin/env python3
"""
VolumeAnalyzeOtcPipeline.py - сбор 5-мин данных ТОЛЬКО по бумагам с сигналом
и ТОЛЬКО за недостающие сессии, затем расчёт OTC.
Создан 2026-11-21. Существующие скрипты НЕ изменяет.
Кэш отрицательных ответов: контракты без FUTOI не опрашиваются NEG_TTL_DAYS дней.
Запуск: python3 VolumeAnalyzeOtcPipeline.py
"""
import os, sqlite3, datetime as dt, time
import VolumeAnalyzeOtcBackfill as B
import VolumeAnalyzeOtcCompute as C

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, 'futoi.db')
NEG_TTL_DAYS = 7
NEG = 'volume_analyze_otc_unavailable'


def init_neg(con):
    con.execute(f"""CREATE TABLE IF NOT EXISTS {NEG}(
        futures_ticker TEXT PRIMARY KEY, reason TEXT,
        checked_at TEXT DEFAULT CURRENT_TIMESTAMP)""")
    con.commit()


def neg_cached(con, fut):
    r = con.execute(f"SELECT checked_at FROM {NEG} WHERE futures_ticker=?", (fut,)).fetchone()
    if not r:
        return False
    try:
        age = (dt.datetime.now() - dt.datetime.fromisoformat(r[0])).days
    except Exception:
        return False
    return age < NEG_TTL_DAYS


def mark_neg(con, fut, reason):
    con.execute(f"INSERT OR REPLACE INTO {NEG} (futures_ticker,reason,checked_at) "
                "VALUES (?,?,CURRENT_TIMESTAMP)", (fut, reason))
    con.commit()


def missing(con, table, sym, dates):
    ph = ','.join('?' * len(dates))
    have = {r[0] for r in con.execute(
        f"SELECT DISTINCT tradedate FROM {table} WHERE symbol=? AND tradedate IN ({ph})",
        (sym, *dates))}
    return [d for d in dates if d not in have]


def main():
    con = sqlite3.connect(DB)
    init_neg(con)
    last = con.execute("SELECT MAX(tradedate) FROM volume_analyze_signals").fetchone()[0]
    dates = [r[0] for r in con.execute(
        "SELECT DISTINCT tradedate FROM volume_analyze_daily "
        "WHERE strftime('%w',tradedate) NOT IN ('0','6') "
        "ORDER BY tradedate DESC LIMIT ?", (C.LOOKBACK,)).fetchall()]
    sig = [r[0] for r in con.execute(
        "SELECT secid FROM volume_analyze_signals WHERE tradedate=? AND is_signal=1 "
        "ORDER BY ratio DESC", (last,))]
    print(f"[INFO] last={last} sessions={len(dates)} signals={len(sig)}")
    n_req = 0
    for secid in sig:
        cands = [r[0] for r in con.execute(
            "SELECT futures_ticker FROM volume_analyze_futures_map "
            "WHERE secid=? AND expiration_date >= date('now') ORDER BY expiration_date",
            (secid,)).fetchall()]
        if not cands:
            print(f"  {secid}: no_futures")
            continue
        done = False
        for fut in cands:
            if neg_cached(con, fut):
                continue
            mf = missing(con, 'futoi_data', fut, dates)
            mb = missing(con, 'bar_stats', fut, dates)
            todo = sorted(set(mf) | set(mb))
            if not todo:
                print(f"  {secid} ({fut}): complete, 0 запросов")
                done = True
                break
            gf = gb = 0
            for ds in todo:
                d = dt.date.fromisoformat(ds)
                if ds in mf:
                    gf += B.backfill_futoi(fut, d, d)
                if ds in mb:
                    gb += B.bbs.backfill_range(fut, d, d)
                n_req += 1
                time.sleep(0.2)
            if gf == 0 and mf:
                mark_neg(con, fut, 'no_futoi')
                print(f"  {secid} ({fut}): FUTOI пуст -> в кэш на {NEG_TTL_DAYS} дн")
                continue
            print(f"  {secid} ({fut}): +{gf} futoi, +{gb} bars, дней {len(todo)}")
            done = True
            break
        if not done:
            print(f"  {secid}: рабочего контракта нет")
    con.close()
    print(f"[INFO] символо-дней опрошено: {n_req}")
    C.main()


if __name__ == '__main__':
    main()
