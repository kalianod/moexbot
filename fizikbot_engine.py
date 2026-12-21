"""fizikbot_engine.py — цикл CRH7. DRY: перекрытие позиций (статистика по каждому событию).
LIVE: одна позиция. Причинный вход по рынку при получении снапшота."""
import json, logging, sqlite3
from datetime import datetime, timedelta, timezone
import pandas as pd
import fizikbot_config as C, fizikbot_costs as K, fizikbot_state as S
import fizikbot_risk as R, fizikbot_net as N, fizikbot_events as E

MSK = timezone(timedelta(hours=3))
log = logging.getLogger("fizikbot")
SCHEMA = """
CREATE TABLE IF NOT EXISTS trades(
 id INTEGER PRIMARY KEY AUTOINCREMENT, opened_at TEXT, closed_at TEXT, dir TEXT, qty INTEGER,
 entry REAL, exit REAL, gross REAL, costs REAL, net REAL, reason TEXT, mode TEXT,
 entry_bar TEXT, exit_bar TEXT, slip REAL);
CREATE TABLE IF NOT EXISTS journal(
 id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, kind TEXT, msg TEXT, data TEXT);
CREATE INDEX IF NOT EXISTS ix_journal_ts ON journal(ts);
"""

def setup_log():
    C.LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, force=True,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(C.LOG_FILE, encoding="utf-8"), logging.StreamHandler()])

def db():
    con = sqlite3.connect(str(C.DB_FILE), timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript(SCHEMA)
    return con

def now_msk():
    return datetime.now(MSK).replace(tzinfo=None)

class Engine:
    def __init__(self):
        self.con = db()
        self.st = S.rollover(S.load())
        self.st.setdefault("positions", [])
        self.st.setdefault("trades", 0)
        self.st["mode"] = "DRY" if C.SAFE_MODE else "LIVE"
        self.st["overlap"] = bool(C.SAFE_MODE and getattr(C, "DRY_OVERLAP", False))
        self._client = None

    def journal(self, kind, msg, **kw):
        self.con.execute("INSERT INTO journal(ts,kind,msg,data) VALUES(?,?,?,?)",
            (datetime.now(timezone.utc).isoformat(timespec="seconds"), kind, msg,
             json.dumps(kw, ensure_ascii=False, default=str)))
        self.con.commit()
        log.info("%s | %s %s", kind, msg, kw or "")

    def client(self):
        if self._client is None:
            from dotenv import load_dotenv
            load_dotenv(C.BASE / ".env", override=False)
            from moex_gridbot_execution import BCSClient
            self._client = BCSClient()
        return self._client

    def limits(self):
        if not N.breaker_ok():
            return None
        try:
            d = self.client().check_limits(); N.note_success(); return d
        except Exception as ex:
            N.note_fail("%s: %s" % (type(ex).__name__, ex)); return None

    def bars(self):
        con = sqlite3.connect("file:%s?mode=ro" % (C.BASE / "futoi.db"), uri=True)
        c = pd.read_sql_query("SELECT begin,open,high,low,close,volume FROM candles_cache "
                              "WHERE symbol=? AND period='5min' ORDER BY begin", con, params=(C.SYMBOL,))
        s = pd.read_sql_query("SELECT DISTINCT tradedate,trade_session_date FROM futoi_data "
                              "WHERE symbol=?", con, params=(C.SYMBOL,))
        con.close()
        if c.empty: return c
        c["dt"] = pd.to_datetime(c["begin"], format="mixed")
        c["sess"] = c["dt"].dt.strftime("%Y-%m-%d").map(dict(zip(s.tradedate, s.trade_session_date)))
        return c.dropna(subset=["sess"]).reset_index(drop=True)

    def entry_price(self, last, d):
        half = C.SPREAD_TICKS * C.PRICE_STEP / 2.0
        return round(float(last["close"]) + (half if d == "long" else -half), C.PRICE_SCALE)

    def max_positions(self):
        return C.MAX_OPEN_POSITIONS_OVERLAP if self.st.get("overlap") else C.MAX_OPEN_POSITIONS

    def try_open(self, d, last):
        lim = self.limits()
        if lim is None and C.SAFE_MODE:
            lim = {"futuresLimits": [{"cbpLimit": C.DRY_FREE_LIMIT_RUB, "cbplPlanned": C.DRY_FREE_LIMIT_RUB}]}
        bar = {"begin_utc": pd.Timestamp(last["dt"]).tz_localize(MSK).tz_convert(timezone.utc)}
        ok, why = R.preflight(self.st, d.upper(), lim, bar, datetime.now(timezone.utc),
                              open_count=len(self.st["positions"]), max_positions=self.max_positions())
        if not ok:
            self.journal("skip", "; ".join(why), dir=d, bar=str(last["dt"])); return
        px = self.entry_price(last, d); sgn = 1 if d == "long" else -1
        self.st["positions"].append({
            "dir": d, "entry": px,
            "tp": round(px + sgn * C.TP_STEPS * C.PRICE_STEP, C.PRICE_SCALE),
            "sl": round(px - sgn * C.SL_STEPS * C.PRICE_STEP, C.PRICE_SCALE),
            "entry_bar": str(last["dt"]), "sess": last["sess"], "mode": self.st["mode"],
            "opened_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "bars_held": 0, "mfe": 0.0, "mae": 0.0})
        S.mark_bar(self.st, str(last["dt"]))
        self.st.setdefault("entry_history_ts", []).append(datetime.now(timezone.utc).timestamp())
        self.journal("entry", "Вход %s @ %.3f" % (d.upper(), px),
                     tp=self.st["positions"][-1]["tp"], sl=self.st["positions"][-1]["sl"],
                     bar=str(last["dt"]), open_now=len(self.st["positions"]))

    def close_pos(self, idx, px, reason, exit_bar):
        p = self.st["positions"][idx]
        gross = K.ticks_between(p["entry"], px, p["dir"]) * C.TICK_VALUE_RUB * C.QUANTITY
        costs = K.trade_cost_rub(); net = gross - costs
        self.con.execute("INSERT INTO trades(opened_at,closed_at,dir,qty,entry,exit,gross,costs,net,"
                         "reason,mode,entry_bar,exit_bar,slip) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (p["opened_at"], datetime.now(timezone.utc).isoformat(timespec="seconds"), p["dir"],
             C.QUANTITY, p["entry"], px, gross, costs, net, reason, p["mode"],
             p["entry_bar"], str(exit_bar), 0.0))
        self.con.commit()
        if net < 0:
            self.st["daily_loss_rub"] = self.st.get("daily_loss_rub", 0.0) + abs(net)
        self.st["trades"] = self.st.get("trades", 0) + 1
        del self.st["positions"][idx]
        self.journal("exit", "Выход %s @ %.3f (%s) net %.1f ₽" % (p["dir"].upper(), px, reason, net),
                     reason=reason, net=round(net, 1), open_now=len(self.st["positions"]))

    def _check(self, idx, last, done):
        p = self.st["positions"][idx]; d = p["dir"]; e = p["entry"]
        seg = done[done["dt"] > pd.Timestamp(p["entry_bar"])]
        for _, b in seg.iterrows():
            adv = (b["high"] - e) if d == "short" else (e - b["low"])
            fav = (e - b["low"]) if d == "short" else (b["high"] - e)
            if adv >= C.SL_STEPS * C.PRICE_STEP: return self.close_pos(idx, p["sl"], "stop", str(b["dt"]))
            if fav >= C.TP_STEPS * C.PRICE_STEP: return self.close_pos(idx, p["tp"], "take", str(b["dt"]))
        names = sorted(done["sess"].unique())
        if p["sess"] in names and last["sess"] in names:
            if names.index(last["sess"]) - names.index(p["sess"]) >= C.HOLD_SESSIONS:
                return self.close_pos(idx, float(last["close"]), "timeout", str(last["dt"]))
        p["bars_held"] = len(seg)
        if len(seg):
            hi = float(seg["high"].max()); lo = float(seg["low"].min())
            p["mfe"] = round(max(p.get("mfe", 0), ((e - lo) if d == "short" else (hi - e)) / C.PRICE_STEP), 1)
            p["mae"] = round(max(p.get("mae", 0), ((hi - e) if d == "short" else (e - lo)) / C.PRICE_STEP), 1)

    def step(self):
        m = self.bars()
        if m.empty:
            self.journal("warn", "нет баров по символу"); return
        done = m[m["dt"] + timedelta(minutes=5) <= now_msk()]
        if done.empty: return
        last = done.iloc[-1]
        self.st = S.rollover(self.st)
        self.st.update(heartbeat=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                       last_bar=str(last["dt"]), last_price=float(last["close"]), session=last["sess"])
        if S.kill_active():
            for idx in range(len(self.st["positions"]) - 1, -1, -1):
                self.close_pos(idx, float(last["close"]), "kill_switch", str(last["dt"]))
            S.save(self.st); return
        for idx in range(len(self.st["positions"]) - 1, -1, -1):
            self._check(idx, last, done)
        ev = E.causal_events(C.SYMBOL)
        hit = ev[ev.bar_ts == last["dt"]]
        key = str(last["dt"])
        if len(hit) and not S.bar_used(self.st, key) and len(self.st["positions"]) < self.max_positions():
            if self.st.get("overlap") or not self.st["positions"]:
                side = hit.iloc[0]["side"]
                self.try_open("short" if side == "yur_long" else "long", last)
        S.save(self.st)
