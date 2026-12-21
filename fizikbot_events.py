"""fizikbot_events.py — причинный флаг §5 и раннер §6. READ-ONLY к futoi.db."""
import sqlite3
import numpy as np
import pandas as pd

DB = "file:/home/kalian/moexbot/futoi.db?mode=ro"
YURDOM, PCT_Y, WARM, GAP = 1.0, 0.95, 60, 0

def _con(): return sqlite3.connect(DB, uri=True)

def load_bars(symbol):
    con = _con()
    f = pd.read_sql_query(
        "SELECT tradedate,tradetime,clgroup,MAX(pos_long) pl,MIN(pos_short) ps,"
        "MAX(pos_long_num) pln,MAX(pos_short_num) psn FROM futoi_data "
        "WHERE symbol=? GROUP BY tradedate,tradetime,clgroup", con, params=(symbol,))
    c = pd.read_sql_query(
        "SELECT begin,open,high,low,close,volume FROM candles_cache "
        "WHERE symbol=? AND period='5min' ORDER BY begin", con, params=(symbol,))
    sess = pd.read_sql_query(
        "SELECT DISTINCT tradedate,trade_session_date FROM futoi_data WHERE symbol=?",
        con, params=(symbol,))
    con.close()
    f["ps"] = f["ps"].abs(); f["psn"] = f["psn"].abs()
    f["dt"] = pd.to_datetime(f["tradedate"] + " " + f["tradetime"], format="mixed")
    piv = f.pivot_table(index="dt", columns="clgroup", values=["pl","ps","pln","psn"], aggfunc="max")
    piv.columns = ["%s_%s" % (a, b) for a, b in piv.columns]
    piv = piv.sort_index()
    piv["tradedate"] = piv.index.strftime("%Y-%m-%d")
    smap = dict(zip(sess.tradedate, sess.trade_session_date))
    c["dt"] = pd.to_datetime(c["begin"], format="mixed")
    c["tradedate"] = c["dt"].dt.strftime("%Y-%m-%d")
    c["sess"] = c["tradedate"].map(smap)
    return piv, c

def causal_events(symbol):
    piv, _ = load_bars(symbol)
    out = []
    for side in ("long", "short"):
        col = "pl_YUR" if side == "long" else "ps_YUR"
        fcol = "pl_FIZ" if side == "long" else "ps_FIZ"
        if col not in piv or fcol not in piv: continue
        g = piv.groupby("tradedate")
        cnt = g[col].diff(); num = g["pln_YUR" if side=="long" else "psn_YUR"].diff()
        fiz = g[fcol].diff()
        dom = (fiz <= 0) | (cnt >= YURDOM * fiz.abs())
        pos = cnt.where(cnt > 0)
        vmin = pos.expanding(min_periods=WARM).quantile(PCT_Y).shift(1)
        flag = (cnt >= vmin) & dom & vmin.notna()
        ev = piv.index[flag] - pd.Timedelta(minutes=5)
        for bt in ev: out.append((bt, "yur_" + side))
    e = pd.DataFrame(out, columns=["bar_ts", "side"]).sort_values("bar_ts").reset_index(drop=True)
    return e

if __name__ == "__main__":
    for s in ("SiZ6", "SiU6", "CRZ6", "CRH7"):
        try:
            e = causal_events(s)
            vc = e["side"].value_counts().to_dict()
            print("%-6s событий=%d  %s  окно %s..%s" %
                  (s, len(e), vc, str(e.bar_ts.min())[:16], str(e.bar_ts.max())[:16]))
        except Exception as ex:
            print(s, "ERR", type(ex).__name__, str(ex)[:120])
