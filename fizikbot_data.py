"""fizikbot_data.py — свечи CRH7: UTC, только завершённые бары, объём в контрактах."""
import sqlite3
from datetime import datetime, timedelta, timezone
import requests
import fizikbot_config as C

CANDLES_URL = "https://be.broker.ru/trade-api-market-data-connector/api/v1/candles-chart"
MSK = timezone(timedelta(hours=3))          # кэш candles_cache хранит MSK (проверено)

def fetch_bars(client, hours=3, symbol=None):
    now = datetime.now(timezone.utc)
    p = {"classCode": C.CLASS_CODE, "ticker": symbol or C.SYMBOL, "timeFrame": "M5",
         "startDate": (now - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ"),
         "endDate": now.strftime("%Y-%m-%dT%H:%M:%SZ")}
    r = requests.get(CANDLES_URL, params=p, headers=client.get_headers(), timeout=15)
    r.raise_for_status()
    out = []
    for b in r.json().get("bars", []):
        px = float(b["close"]); vr = float(b.get("volume") or 0.0)
        out.append({"begin_utc": datetime.fromisoformat(b["time"].replace("Z", "+00:00")),
                    "open": float(b["open"]), "high": float(b["high"]),
                    "low": float(b["low"]), "close": px, "volume_rub": vr,
                    "volume_contracts": int(round(vr / (px * C.LOT_SIZE))) if px else 0})
    out.sort(key=lambda x: x["begin_utc"])   # API отдаёт новейшими вперёд — не полагаться
    return out

def completed(bars, now=None):
    now = now or datetime.now(timezone.utc)
    return [b for b in bars if b["begin_utc"] + timedelta(seconds=C.BAR_SECONDS) <= now]

def last_closed(client, hours=3):
    b = completed(fetch_bars(client, hours))
    return b[-1] if b else None

def is_fresh(bar, now=None):
    if not bar: return False
    now = now or datetime.now(timezone.utc)
    closed_at = bar["begin_utc"] + timedelta(seconds=C.BAR_SECONDS)
    return (now - closed_at).total_seconds() <= C.MAX_BAR_AGE_SEC

def db_bars(limit=5):
    con = sqlite3.connect(C.CANDLES_DB)
    rows = con.execute("SELECT begin,open,high,low,close,volume FROM candles_cache "
                       "WHERE symbol=? AND period=? ORDER BY begin DESC LIMIT ?",
                       (C.SYMBOL, C.BAR_PERIOD, limit)).fetchall()
    con.close()
    return [{"begin_utc": datetime.strptime(r[0], "%Y-%m-%d %H:%M:%S").replace(tzinfo=MSK).astimezone(timezone.utc),
             "open": r[1], "high": r[2], "low": r[3], "close": r[4], "volume_contracts": r[5]} for r in rows]

if __name__ == "__main__":
    import sys, logging
    sys.path.insert(0, str(C.BASE)); logging.disable(logging.WARNING)
    from dotenv import load_dotenv; load_dotenv(C.BASE / ".env")
    from moex_gridbot_execution import BCSClient
    c = BCSClient(); now = datetime.now(timezone.utc)
    allb = fetch_bars(c); cb = completed(allb)
    print("now UTC", now.strftime("%H:%M:%S"), "| всего баров", len(allb), "| завершённых", len(cb))
    print("отброшен незавершённый:", allb[-1]["begin_utc"].strftime("%H:%M") if allb else "-")
    for b in cb[-3:]:
        print("  closed", b["begin_utc"].strftime("%H:%M"), "C", b["close"], "contracts", b["volume_contracts"])
    lc = last_closed(c)
    print("last_closed", lc["begin_utc"].strftime("%H:%M"), "| is_fresh", is_fresh(lc))
    idx = {b["begin_utc"]: b for b in cb}
    ok = 0; cmp = 0
    for d in db_bars(5):
        a = idx.get(d["begin_utc"])
        if a:
            cmp += 1
            same = abs(a["close"] - d["close"]) < 1e-9 and abs(a["open"] - d["open"]) < 1e-9
            ok += same
            print("  сверка", d["begin_utc"].strftime("%H:%M"), "API", a["close"], "DB", d["close"], "OK" if same else "DIFF")
    print("SELFTEST_OK" if cmp and ok == cmp and is_fresh(lc) else "SELFTEST_CHECK")
