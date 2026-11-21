#!/usr/bin/env python3
"""
VolumeAnalyzeOtcCompute.py - OTC-подозрение по фьючерсам на подсвеченные акции.
Формула 1:1 из compute_otc_suspect.py (оригинал НЕ изменён):
  OI = SUM(MAX(pos_long)) по FIZ+YUR на снапшот; dOI = diff внутри tradedate;
  flag = vol >= 50 И |dOI|/vol > 2 (strict > 4). Направление по знаку суммарной dOI.
Окно: последние 10 будних сессий. Агрегат на бумагу -> volume_analyze_otc_signals.
"""
import os, sqlite3
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, 'futoi.db')
# [UPDATE v6] MIN_VOLUME снижен 50->1: шум отсекается по размеру dOI, а не объёма.
# Параметр сохранён. Новый MIN_ABS_DELTA_OI фильтрует микро-движения OI (<=15 контрактов).
K_MAIN, K_STRICT, MIN_VOLUME, LOOKBACK = 2.0, 4.0, 1, 10
MIN_ABS_DELTA_OI = 50
TABLE = 'volume_analyze_otc_signals'


def init_schema(con):
    con.execute(f"""CREATE TABLE IF NOT EXISTS {TABLE}(
        secid TEXT NOT NULL, tradedate TEXT NOT NULL, futures_ticker TEXT,
        sessions INTEGER, bars_total INTEGER, otc_bars INTEGER,
        otc_strict_bars INTEGER, otc_volume REAL, otc_delta_oi REAL,
        otc_open_bars INTEGER, otc_close_bars INTEGER,
        computed_at TEXT DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(secid, tradedate))""")
    try:
        con.execute(f"ALTER TABLE {TABLE} ADD COLUMN status TEXT")
    except sqlite3.OperationalError:
        pass
    con.commit()


def pick_futures(con, secid, dates):
    ph = ','.join('?' * len(dates))
    for (f,) in con.execute(
            "SELECT futures_ticker FROM volume_analyze_futures_map "
            "WHERE secid=? AND expiration_date >= date('now') "
            "ORDER BY expiration_date", (secid,)).fetchall():
        n = con.execute(
            f"SELECT COUNT(*) FROM futoi_data WHERE symbol=? AND tradedate IN ({ph})",
            (f, *dates)).fetchone()[0]
        if n > 0:
            return f
    return None


def compute_symbol(con, sym, dates):
    ph = ','.join('?' * len(dates))
    oi = pd.read_sql_query(
        f"SELECT tradedate, tradetime, SUM(max_pos) AS oi_total FROM ("
        f" SELECT tradedate, tradetime, clgroup, MAX(pos_long) AS max_pos"
        f" FROM futoi_data WHERE symbol=? AND tradedate IN ({ph})"
        f" GROUP BY tradedate, tradetime, clgroup)"
        f" GROUP BY tradedate, tradetime ORDER BY tradedate, tradetime",
        con, params=[sym, *dates])
    if oi.empty:
        return None
    oi['dt'] = pd.to_datetime(oi['tradedate'] + ' ' + oi['tradetime'])
    oi = oi.sort_values('dt').reset_index(drop=True)
    oi['delta_oi'] = oi.groupby('tradedate')['oi_total'].diff()
    bs = pd.read_sql_query(
        f"SELECT tradedate, tradetime, vol FROM bar_stats "
        f"WHERE symbol=? AND tradedate IN ({ph})", con, params=[sym, *dates])
    if bs.empty:
        return None
    bs['dt'] = pd.to_datetime(bs['tradedate'] + ' ' + bs['tradetime'])
    m = oi.merge(bs[['dt', 'vol']], on='dt', how='left')
    m['ratio'] = m['delta_oi'].abs() / m['vol'].replace(0, pd.NA)
    _big = m['delta_oi'].abs() >= MIN_ABS_DELTA_OI
    m['f2'] = ((m['vol'] >= MIN_VOLUME) & (m['ratio'] > K_MAIN) & _big).astype(int)
    m['f4'] = ((m['vol'] >= MIN_VOLUME) & (m['ratio'] > K_STRICT) & _big).astype(int)
    m = m[m['delta_oi'].notna()]
    h = m[m['f2'] == 1]
    return (len(m), int(m['f2'].sum()), int(m['f4'].sum()),
            float(h['vol'].sum()), float(h['delta_oi'].abs().sum()),
            int((h['delta_oi'] > 0).sum()), int((h['delta_oi'] < 0).sum()))


def main():
    con = sqlite3.connect(DB)
    init_schema(con)
    last = con.execute("SELECT MAX(tradedate) FROM volume_analyze_signals").fetchone()[0]
    dates = [r[0] for r in con.execute(
        "SELECT DISTINCT tradedate FROM volume_analyze_daily "
        "WHERE strftime('%w',tradedate) NOT IN ('0','6') "
        "ORDER BY tradedate DESC LIMIT ?", (LOOKBACK,)).fetchall()]
    sig = con.execute(
        "SELECT secid FROM volume_analyze_signals WHERE tradedate=? AND is_signal=1 "
        "ORDER BY ratio DESC",
        (last,)).fetchall()
    print(f"[INFO] last={last} сессий={len(dates)} сигналов={len(sig)}")
    n = 0
    for (secid,) in sig:
        cands = [r[0] for r in con.execute(
            "SELECT futures_ticker FROM volume_analyze_futures_map "
            "WHERE secid=? AND expiration_date >= date('now') "
            "ORDER BY expiration_date", (secid,)).fetchall()]
        fut = pick_futures(con, secid, dates)
        if not cands:
            st, r = 'no_futures', None
        elif not fut:
            st, r = 'no_futoi', None
        else:
            r = compute_symbol(con, fut, dates)
            st = 'ok' if r else 'no_futoi'
        if r:
            bars, n2, n4, vol, doi, nop, ncl = r
        else:
            bars = n2 = n4 = nop = ncl = 0
            vol = doi = 0.0
        con.execute(
            f"INSERT OR REPLACE INTO {TABLE} (secid,tradedate,futures_ticker,"
            "sessions,bars_total,otc_bars,otc_strict_bars,otc_volume,otc_delta_oi,"
            "otc_open_bars,otc_close_bars,status) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (secid, last, fut or (cands[0] if cands else None), len(dates),
             bars, n2, n4, vol, doi, nop, ncl, st))
        con.commit()
        n += 1
        print(f"  {secid} ({fut or '-'}): {st} bars={bars} OTC={n2} strict={n4} vol={vol:.0f}")
    print(f"[OK] записано бумаг: {n}")
    con.close()


if __name__ == '__main__':
    main()
