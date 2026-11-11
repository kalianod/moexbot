#!/usr/bin/env python3
"""
download_history.py — Шаг 1 бэктеста 2026.
Загружает дневные свечи по акциям 1-2 уровня листинга из sectors_config.json
за период 2024-12-01 … 2026-11-05 в backtest_2026.db (таблица daily_candles).

Запуск:  cd ~/moexbot && ./venv/bin/python download_history.py
"""
import ssl, os, json, sqlite3, time, sys
from datetime import datetime
from pathlib import Path

# SSL-patch ДО импорта moexalgo/requests (по образцу hedgebot.py)
_dc = ssl.create_default_context
def _no_verify(*a, **k):
    ctx = _dc(*a, **k)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx
ssl.create_default_context = _no_verify

import requests
from dotenv import load_dotenv
from moexalgo import Ticker, session

# ---------- Настройки ----------
BASE_DIR = Path(__file__).resolve().parent
SECTORS_FILE = BASE_DIR / 'sectors_config.json'
DB_FILE      = BASE_DIR / 'backtest_2026.db'
START_DATE   = '2024-12-01'
END_DATE     = '2026-11-05'
ALLOWED_LISTLEVELS = {1, 2}
REQUEST_PAUSE = 0.3
# ------------------------------

def log(msg: str):
    print(f"{datetime.now():%H:%M:%S} {msg}", flush=True)

def get_allowed_tickers() -> dict:
    """Возвращает {SECID: listlevel} только для акций (SECTYPE=1) 1-2 уровня с TQBR."""
    url = "https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities.json"
    params = {
        'iss.meta': 'off',
        'iss.only': 'securities',
        'securities.columns': 'SECID,SHORTNAME,LISTLEVEL,SECTYPE',
    }
    r = requests.get(url, params=params, timeout=30, verify=False)
    r.raise_for_status()
    data = r.json()['securities']
    idx = {c: i for i, c in enumerate(data['columns'])}
    allowed = {}
    for row in data['data']:
        secid     = row[idx['SECID']]
        listlevel = row[idx['LISTLEVEL']]
        sectype   = row[idx['SECTYPE']]
        # [v4 2026-11-05] Разрешены обыкновенные (SECTYPE='1') и привилегированные ('2').
        # Префы торгуются на TQBR, но с SECTYPE='2' — раньше отсекались.
        if str(sectype) in ('1', '2'):
            allowed[secid] = listlevel
    return allowed

def load_tickers_from_config() -> list:
    # [v4 2026-11-05] Маппинги переименованных тикеров + исключения тикеров без данных.
    TICKER_MAP = {
        'YNDX': 'YDEX',  # Яндекс ребрендинг
        'TCSG': 'T',     # Тинькофф -> Т-Банк
    }
    EXCLUDE = {'MGNZ', 'GAZAP'}  # нет данных в moexalgo / исключены по решению
    with open(SECTORS_FILE, 'r', encoding='utf-8') as f:
        cfg = json.load(f)
    seen, uniq = set(), []
    for sector_name, sector_data in cfg.get('sectors', {}).items():
        for stock in sector_data.get('stocks', []):
            t = (stock.get('Ticker') or '').upper()
            if not t:
                continue
            if t in EXCLUDE:
                continue
            t = TICKER_MAP.get(t, t)
            if t not in seen:
                seen.add(t); uniq.append(t)
    return uniq

def ensure_schema(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS daily_candles (
            symbol TEXT NOT NULL,
            date   TEXT NOT NULL,
            open REAL, high REAL, low REAL, close REAL, volume REAL,
            PRIMARY KEY (symbol, date)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_daily_symbol_date ON daily_candles(symbol, date)")
    # [v3 2026-11-05] Метаданные тикеров (listlevel) для фильтрации наборов A/B в бэктесте
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ticker_meta (
            symbol TEXT PRIMARY KEY,
            listlevel INTEGER
        )
    """)
    conn.commit()

def fetch_candles(symbol: str):
    """Возвращает список кортежей (symbol,date,open,high,low,close,volume) или None при ошибке."""
    try:
        t = Ticker(symbol)
        df = t.candles(start=START_DATE, end=END_DATE, period='1d')
    except Exception as e:
        log(f"   [ERR] {symbol}: {e}")
        return None
    if df is None or len(df) == 0:
        return []
    rows = []
    for _, r in df.iterrows():
        date_str = str(r['begin'])[:10]
        try:
            rows.append((symbol, date_str,
                         float(r['open']), float(r['high']),
                         float(r['low']),  float(r['close']),
                         float(r['volume'])))
        except (TypeError, ValueError):
            continue
    return rows

def main():
    log("=== download_history.py (Шаг 1: загрузка) ===")
    load_dotenv(BASE_DIR / '.env')
    token = os.getenv('MOEXALGOPACK_TOKEN')
    if not token:
        log("❌ MOEXALGOPACK_TOKEN не найден в .env")
        sys.exit(1)
    session.TOKEN = token

    log("Запрос LISTLEVEL из MOEX ISS...")
    try:
        allowed = get_allowed_tickers()
    except Exception as e:
        log(f"❌ ISS LISTLEVEL error: {e}")
        sys.exit(2)
    log(f"Акций 1-2 ур. на TQBR: {len(allowed)}")

    config_tickers = load_tickers_from_config()
    log(f"Тикеров в sectors_config.json: {len(config_tickers)}")

    to_load          = [t for t in config_tickers if t in allowed]
    skipped_no_level = [t for t in config_tickers if t not in allowed]
    log(f"К загрузке: {len(to_load)}")
    log(f"Пропущено (нет в TQBR 1-2 ур., ETF или иной board): {len(skipped_no_level)}")
    if skipped_no_level:
        head = skipped_no_level[:30]
        log(f"   Пропущенные (первые 30): {head}{' ...' if len(skipped_no_level) > 30 else ''}")

    if not to_load:
        log("❌ Нечего загружать")
        sys.exit(3)

    conn = sqlite3.connect(DB_FILE)
    ensure_schema(conn)

    # [v3 2026-11-05] Сохраняем метаданные (listlevel) для бэктеста
    conn.executemany(
        "INSERT OR REPLACE INTO ticker_meta(symbol, listlevel) VALUES (?, ?)",
        list(allowed.items())
    )
    conn.commit()

    loaded, empty, errors = 0, 0, 0
    t0 = time.time()
    for i, sym in enumerate(to_load, 1):
        rows = fetch_candles(sym)
        if rows is None:
            errors += 1
            log(f"[{i:>3}/{len(to_load)}] {sym:<6} ERR")
        elif len(rows) == 0:
            empty += 1
            log(f"[{i:>3}/{len(to_load)}] {sym:<6} EMPTY")
        else:
            conn.executemany(
                "INSERT OR REPLACE INTO daily_candles"
                "(symbol,date,open,high,low,close,volume) VALUES (?,?,?,?,?,?,?)",
                rows
            )
            conn.commit()
            loaded += 1
            log(f"[{i:>3}/{len(to_load)}] {sym:<6} OK ({len(rows)} rows)")
        time.sleep(REQUEST_PAUSE)

    # Финальная сводка по БД
    cur = conn.execute("SELECT COUNT(DISTINCT symbol), COUNT(*) FROM daily_candles")
    n_symbols, n_rows = cur.fetchone()
    cur = conn.execute("SELECT MIN(date), MAX(date) FROM daily_candles")
    min_d, max_d = cur.fetchone()
    conn.close()

    log("=== Итог ===")
    log(f"Загружено: {loaded}, пусто: {empty}, ошибок: {errors}, время: {time.time()-t0:.1f} с")
    log(f"В БД daily_candles: тикеров {n_symbols}, строк {n_rows}, период {min_d} … {max_d}")
    log(f"Файл: {DB_FILE}")

if __name__ == '__main__':
    main()
