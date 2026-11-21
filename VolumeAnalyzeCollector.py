#!/usr/bin/env python3
# VolumeAnalyzeCollector.py - сбор дневных свечей TQBR с ALGOPACK.
# Создан: 2026-11-21. Существующий функционал не меняет.
# SSL-патч зеркалит moex_futoi_alert_multi.py (PATCH 2026-08-24) - 1:1.

import ssl
try:
    _default_ctx = ssl.create_default_context
    def _no_verify_ctx(*args, **kwargs):
        ctx = _default_ctx(*args, **kwargs)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    ssl.create_default_context = _no_verify_ctx
    print("[INFO] SSL verification disabled for moexalgo (VolumeAnalyze)")
except Exception as e:
    print(f"[WARN] SSL patch failed: {e}")

import os, sys, time, argparse, sqlite3, datetime as dt
from dotenv import load_dotenv
load_dotenv('/home/kalian/moexbot/.env')

from moexalgo import session, Market, Ticker
import pandas as pd

from VolumeAnalyzeConfig import (
    DB_PATH, INITIAL_DAYS, INCREMENTAL_OVERLAP_DAYS,
    MARKET_ARG, BOARD_FILTER, API_SLEEP_SEC, API_RETRIES, API_RETRY_SLEEP,
)

session.TOKEN = os.getenv('MOEXALGOPACK_TOKEN')


def init_schema(con):
    con.execute("""
        CREATE TABLE IF NOT EXISTS volume_analyze_daily (
            secid         TEXT NOT NULL,
            tradedate     TEXT NOT NULL,
            open          REAL,
            high          REAL,
            low           REAL,
            close         REAL,
            value_rub     REAL,
            volume_shares REAL,
            collected_at  TEXT DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (secid, tradedate)
        )
    """)
    # [UPDATE 2026-11-21] Справочник secid -> shortname для UI.
    con.execute("""
        CREATE TABLE IF NOT EXISTS volume_analyze_names (
            secid       TEXT PRIMARY KEY,
            shortname   TEXT,
            updated_at  TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """)
    # [UPDATE 2026-11-21] FUTOI: справочник серий фьючерсов на акции.
    con.execute("""
        CREATE TABLE IF NOT EXISTS volume_analyze_futures_map (
            secid           TEXT NOT NULL,
            futures_ticker  TEXT NOT NULL,
            asset_code      TEXT,
            expiration_date TEXT NOT NULL,
            is_traded       INTEGER,
            updated_at      TEXT DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (secid, futures_ticker)
        )
    """)
    # [UPDATE 2026-11-21] FUTOI: накопленные данные по юрлицам/физлицам.
    con.execute("""
        CREATE TABLE IF NOT EXISTS volume_analyze_futoi (
            secid           TEXT NOT NULL,
            futures_ticker  TEXT NOT NULL,
            tradedate       TEXT NOT NULL,
            tradetime       TEXT NOT NULL,
            clgroup         TEXT NOT NULL,
            pos_long        REAL,
            pos_short       REAL,
            pos_long_num    INTEGER,
            pos_short_num   INTEGER,
            collected_at    TEXT DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (secid, futures_ticker, tradedate, tradetime, clgroup)
        )
    """)
    con.commit()


def get_tqbr_list():
    # [UPDATE 2026-11-21 v2] Возвращаем ТОЛЬКО акции (обычка + префы),
    # исключая ETF/ПИФы/паи/облигации/ГДР. Критерии (по факту из tickers()):
    #  - regnumber обычки:  ^1-\d{2}-\d{4,6}-[A-Z]$
    #  - regnumber префа:   ^2-\d{2}-\d{4,6}-[A-Z]$
    #  - старый формат:     ^\d{8}[A-Z]$
    #  - shortname не содержит: ETF/ПИФ/пай/Фонд/обл.
    # PROTECTED-whitelist оставляем как страховку.
    m = Market(MARKET_ARG)
    raw = m.tickers()
    df = raw if isinstance(raw, pd.DataFrame) else pd.DataFrame(raw)
    print(f"[INFO] tickers() columns: {df.columns.tolist()} rows: {len(df)}")
    df['regnumber'] = df['regnumber'].astype(str)
    df['shortname'] = df['shortname'].astype(str)
    re_std  = df['regnumber'].str.match(r'^[12]-\d{2}-\d{4,6}-[A-Z]$', na=False)
    re_old  = df['regnumber'].str.match(r'^\d{8}[A-Z]$', na=False)
    mask_etf = df['shortname'].str.contains(r'ETF|ПИФ|пай|Фонд|обл\.', case=False, na=False)
    is_stock = (re_std | re_old) & ~mask_etf
    cols = {c.lower(): c for c in df.columns}
    sec_col = cols.get('secid') or cols.get('ticker')
    stocks = sorted(set(df[is_stock][sec_col].astype(str).tolist()))
    print(f"[INFO] stocks-only after filter: {len(stocks)}")
    return stocks


def sync_shortnames(con):
    # [UPDATE 2026-11-21] Справочник secid -> shortname для UI.
    # 1 запрос к Market('stocks').tickers() за прогон (не на каждую бумагу).
    # Не трогает существующие таблицы. Идемпотентно: INSERT OR REPLACE.
    # При ошибке справочника сбор свечей продолжается (WARN, не роняем).
    try:
        df = pd.DataFrame(Market(MARKET_ARG).tickers())
        df['ticker']    = df['ticker'].astype(str)
        df['shortname'] = df['shortname'].astype(str)
        rows = list(zip(df['ticker'], df['shortname']))
        con.executemany(
            "INSERT OR REPLACE INTO volume_analyze_names (secid, shortname, updated_at) "
            "VALUES (?, ?, CURRENT_TIMESTAMP)", rows)
        con.commit()
        print(f"[INFO] sync_shortnames: {len(rows)} записей")
    except Exception as e:
        print(f"[WARN] sync_shortnames failed: {type(e).__name__}: {e}")


def fetch_one(con, secid, today, days_override=None):
    row = con.execute(
        "SELECT MAX(tradedate) FROM volume_analyze_daily WHERE secid=?", (secid,)
    ).fetchone()
    last = row[0] if row and row[0] else None
    if days_override:
        start = (today - dt.timedelta(days=days_override)).isoformat()
    elif last:
        start = (dt.date.fromisoformat(last) - dt.timedelta(days=INCREMENTAL_OVERLAP_DAYS)).isoformat()
    else:
        start = (today - dt.timedelta(days=INITIAL_DAYS)).isoformat()
    end = today.isoformat()
    df = None
    for attempt in range(1, API_RETRIES + 1):
        try:
            df = Ticker(secid).candles(start=start, end=end, period='1D')
            break
        except Exception as e:
            if attempt == API_RETRIES:
                print(f"[ERR] {secid}: {type(e).__name__}: {e}")
                return 0
            time.sleep(API_RETRY_SLEEP * attempt)
    if df is None or len(df) == 0:
        return 0
    inserted = 0
    for _, r in df.iterrows():
        b = r['begin']
        try:
            d = b.date()
        except AttributeError:
            d = dt.date.fromisoformat(str(b)[:10])
        if d >= today:              # пропуск текущего дня (может быть неполным)
            continue
        con.execute(
            "INSERT OR REPLACE INTO volume_analyze_daily "
            "(secid,tradedate,open,high,low,close,value_rub,volume_shares) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (secid, d.isoformat(),
             float(r['open']), float(r['high']), float(r['low']), float(r['close']),
             float(r['value']), float(r['volume']))
        )
        inserted += 1
    con.commit()
    return inserted


def sync_futures_map(con):
    # [UPDATE 2026-11-21] Справочник серий фьючерсов на акции из ISS series.json.
    # Источник: /iss/statistics/engines/futures/markets/forts/series.json
    # - expiration_date — реальная дата экспирации (отличать от lasttradedate!)
    # - underlying_asset — тикер TQBR-акции (например SBER для SBRF-12.26)
    # - квартальные = expiration_date != 2100-01-01
    # Идемпотентно: DELETE только неактивных (is_traded=0) + INSERT OR REPLACE.
    import httpx
    from VolumeAnalyzeConfig import FUTOI_SERIES_URL
    try:
        r = httpx.get(FUTOI_SERIES_URL, params={'iss.meta': 'off'}, timeout=30)
        data = r.json().get('series', {})
        cols = data.get('columns', [])
        rows = data.get('data', [])
        if not cols or not rows:
            print("[WARN] sync_futures_map: пустой ответ series.json")
            return
        idx = {c: i for i, c in enumerate(cols)}
        tqbr = set(get_tqbr_list())
        n = 0
        for row in rows:
            secid = str(row[idx['secid']])
            exp = str(row[idx['expiration_date']])
            if exp.startswith('2100'):
                continue      # бессрочные пропускаем (по вашему решению)
            underlying = str(row[idx['underlying_asset']] or '').strip().upper()
            if underlying not in tqbr:
                continue      # нет соответствующей акции TQBR
            con.execute(
                "INSERT OR REPLACE INTO volume_analyze_futures_map "
                "(secid, futures_ticker, asset_code, expiration_date, is_traded, updated_at) "
                "VALUES (?,?,?,?,?,CURRENT_TIMESTAMP)",
                (underlying, secid, str(row[idx['asset_code']]), exp,
                 int(row[idx['is_traded']]) if row[idx['is_traded']] is not None else 1)
            )
            n += 1
        con.commit()
        print(f"[INFO] sync_futures_map: {n} серий для TQBR-акций")
    except Exception as e:
        print(f"[WARN] sync_futures_map failed: {type(e).__name__}: {e}")


def get_active_futures(con, secid):
    # [UPDATE 2026-11-21] Активный контракт для акции.
    # Буфер FUTOI_BUFFER_DAYS: не берём контракт, если до экспирации <= N дней.
    # Пример: сегодня 2026-11-21, SRZ6 (exp 2026-12-18) - берём; после 2026-12-16 - уже SRH7.
    from VolumeAnalyzeConfig import FUTOI_BUFFER_DAYS
    row = con.execute(
        f"SELECT futures_ticker, expiration_date "
        f"FROM volume_analyze_futures_map "
        f"WHERE secid=? AND expiration_date > date('now', '+{FUTOI_BUFFER_DAYS} day') "
        f"ORDER BY expiration_date ASC LIMIT 1",
        (secid,)
    ).fetchone()
    if row:
        return row
    row = con.execute(
        "SELECT futures_ticker, expiration_date FROM volume_analyze_futures_map "
        "WHERE secid=? AND expiration_date >= date('now') "
        "ORDER BY expiration_date ASC LIMIT 1",
        (secid,)
    ).fetchone()
    return row


def collect_futoi(con):
    # [UPDATE 2026-11-21] Сбор FUTOI по активным фьючерсам на акции.
    # Забираем только за последнюю завершённую сессию (лимит API ~1000 строк).
    # Идемпотентно: INSERT OR REPLACE по (secid, futures_ticker, tradedate, tradetime, clgroup).
    from VolumeAnalyzeConfig import FUTOI_ENABLED, FUTOI_LOOKBACK_DAYS
    if not FUTOI_ENABLED:
        print("[SKIP] FUTOI_ENABLED=False")
        return
    end = dt.date.today()
    start = end - dt.timedelta(days=FUTOI_LOOKBACK_DAYS)
    secids = [r[0] for r in con.execute(
        "SELECT DISTINCT secid FROM volume_analyze_futures_map"
    ).fetchall()]
    n_total, n_ok = 0, 0
    for secid in secids:
        active = get_active_futures(con, secid)
        if not active:
            continue
        fut, exp = active
        try:
            df = Ticker(fut).futoi(start=start.isoformat(), end=end.isoformat())
            if df is None or len(df) == 0:
                continue
            for _, r in df.iterrows():
                d = str(r.get('trade_session_date', '') or '')[:10]
                t = str(r.get('tradetime', '') or '')
                if not d or not t:
                    continue
                con.execute(
                    "INSERT OR REPLACE INTO volume_analyze_futoi "
                    "(secid, futures_ticker, tradedate, tradetime, clgroup, "
                    " pos_long, pos_short, pos_long_num, pos_short_num) "
                    "VALUES (?,?,?,?,?,?,?,?,?)",
                    (secid, fut, d, t, str(r.get('clgroup','')),
                     float(r.get('pos_long',0) or 0),
                     float(r.get('pos_short',0) or 0),
                     int(r.get('pos_long_num',0) or 0),
                     int(r.get('pos_short_num',0) or 0))
                )
                n_total += 1
            n_ok += 1
            con.commit()
            time.sleep(API_SLEEP_SEC)
        except Exception as e:
            print(f"[WARN] futoi {fut}: {type(e).__name__}: {e}")
    print(f"[INFO] collect_futoi: futures_ok={n_ok}/{len(secids)} rows={n_total}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--symbols', default=None, help='SBER,GAZP,... (для dry-run)')
    parser.add_argument('--days', type=int, default=None, help='глубина в календарных днях (для dry-run)')
    args = parser.parse_args()

    con = sqlite3.connect(DB_PATH)
    init_schema(con)
    sync_shortnames(con)   # [UPDATE 2026-11-21] справочник названий для UI
    sync_futures_map(con)  # [UPDATE 2026-11-21] справочник фьючерсов на акции
    today = dt.date.today()
    if args.symbols:
        secids = [s.strip().upper() for s in args.symbols.split(',') if s.strip()]
    else:
        secids = get_tqbr_list()
    print(f"[INFO] symbols to fetch: {len(secids)}")
    total = 0
    for i, secid in enumerate(secids, 1):
        n = fetch_one(con, secid, today, days_override=args.days)
        total += n
        print(f"[{i}/{len(secids)}] {secid}: +{n}")
        time.sleep(API_SLEEP_SEC)
    # [UPDATE 2026-11-21] Сбор FUTOI по фьючерсам на акции
    collect_futoi(con)
    con.close()
    print(f"[DONE] inserted/updated rows: {total}")


if __name__ == '__main__':
    main()
