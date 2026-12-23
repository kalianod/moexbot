"""fizikbot_engine.py — цикл CRH7. DRY: перекрытие позиций (статистика по каждому событию).
LIVE: одна позиция. Причинный вход по рынку при получении снапшота."""
import json, logging, sqlite3, requests  # ДОПОЛНЕНО: requests для свежей цены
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

class _DropForeignSiWarning(logging.Filter):
    """ДОПОЛНЕНО: общий клиент БКС предупреждает про ГО по Si (~12700 RUB),
    а бот торгует CRH7 (ГО ~2776). Сообщение нерелевантно. Общий клиент не меняем."""
    def filter(self, record):
        try:
            return "контракту Si" not in record.getMessage()
        except Exception:
            return True


def setup_log():
    C.LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    # ДОПОЛНЕНО: фильтр на обработчики — перехватывает и записи стороннего
    # клиента, приходящие через propagate в root.
    fh = logging.FileHandler(C.LOG_FILE, encoding="utf-8")
    sh = logging.StreamHandler()
    flt = _DropForeignSiWarning()
    fh.addFilter(flt); sh.addFilter(flt)
    logging.basicConfig(level=logging.INFO, force=True,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[fh, sh])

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

    def last_api_price(self):
        """ДОПОЛНЕНО: свежая цена из API БКС — close формирующегося бара.
        None если breaker разомкнут или API недоступен (тогда откат на кэш)."""
        if not N.breaker_ok():
            return None
        try:
            now = datetime.now(timezone.utc)
            prm = {"classCode": C.CLASS_CODE, "ticker": C.SYMBOL, "timeFrame": "M5",
                   "startDate": (now - timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                   "endDate": now.strftime("%Y-%m-%dT%H:%M:%SZ")}
            r = requests.get(C.CANDLES_URL, params=prm,
                             headers=self.client().get_headers(), timeout=10)
            r.raise_for_status()
            bars = r.json().get("bars", [])
            if not bars:
                return None
            bars.sort(key=lambda x: x["time"])   # API отдаёт новейшими вперёд
            return float(bars[-1]["close"])
        except Exception:
            return None

    def decision_price(self, last, d):
        """ДОПОЛНЕНО: цена на момент фактического решения, а не close устаревшего бара.
        Возвращает (цена, источник, лаг_сек, отклонение_от_close_в_шагах).
        Отклонение > 0 = хуже опорной цены."""
        ref = float(last["close"])
        api = self.last_api_price()
        src = "api" if api is not None else "cache"
        base = ref if api is None else api
        # ИЗМЕНЕНО (вариант A): сдвиг на полспреда убран. Спред учитывается
        # один раз в trade_cost_rub() как SPREAD_TICKS * TICK_VALUE_RUB за круг.
        px = round(base, C.PRICE_SCALE)
        closed_at = pd.Timestamp(last["dt"]) + timedelta(minutes=5)
        lag = (now_msk() - closed_at).total_seconds()
        slip = ((px - ref) if d == "long" else (ref - px)) / C.PRICE_STEP
        return px, src, round(lag, 1), round(slip, 1)

    @staticmethod
    def _adx_last(h, l, c, n):
        """ДОПОЛНЕНО: ADX/DI по Уайлдеру, последнее значение. Только для журнала."""
        hs = pd.Series(h); ls = pd.Series(l); cs = pd.Series(c)
        ph = hs.shift(1).fillna(hs.iloc[0]); pl = ls.shift(1).fillna(ls.iloc[0])
        pc = cs.shift(1).fillna(cs.iloc[0])
        tr = pd.concat([hs - ls, (hs - pc).abs(), (ls - pc).abs()], axis=1).max(axis=1)
        up = hs - ph; dn = pl - ls
        pdm = up.where((up > dn) & (up > 0), 0.0)
        mdm = dn.where((dn > up) & (dn > 0), 0.0)
        w = lambda x: x.ewm(alpha=1.0 / n, adjust=False).mean()
        trs = w(tr).replace(0, float("nan"))
        pdi = 100 * w(pdm) / trs; mdi = 100 * w(mdm) / trs
        den = (pdi + mdi).replace(0, float("nan"))
        dx = 100 * (pdi - mdi).abs() / den
        adx = dx.fillna(0.0).ewm(alpha=1.0 / n, adjust=False).mean()
        f = lambda v: round(float(v), 2) if v == v else 0.0
        return f(adx.iloc[-1]), f(pdi.iloc[-1]), f(mdi.iloc[-1])

    def entry_indicators(self, last):
        """ДОПОЛНЕНО: признаки на момент входа для журнала DRY.
        На торговую логику НЕ влияют — только запись. Значения причинны:
        считаются по барам до последнего завершённого включительно, что совпадает
        с shift(1) в fizikbot_adaptive.build(). Нужно для честной проверки гипотез
        на данных, накопленных ВПЕРЁД по времени, без подгонки задним числом."""
        try:
            m = getattr(self, "_m", None)
            if m is None or m.empty:
                return {}
            pos = m.index[m["dt"] == last["dt"]]
            if not len(pos):
                return {}
            w = m.iloc[:int(pos[0]) + 1]
            if len(w) < 100:
                return {}
            h = w["high"].to_numpy(float); l = w["low"].to_numpy(float); c = w["close"].to_numpy(float)
            out = {"atr96": round(float(pd.Series((h - l) / C.PRICE_STEP).tail(96).median()), 2)}
            net = abs(c[-1] - c[-73]); path = float(pd.Series(c).diff().abs().tail(72).sum())
            out["er72"] = round(float(net / path), 4) if path > 0 else 0.0  # FIX: np.float64 -> float
            out["drift72"] = 1 if c[-1] > c[-73] else (-1 if c[-1] < c[-73] else 0)
            for n in (14, 48):
                a, pp, qq = self._adx_last(h, l, c, n)
                out["adx%d" % n] = a; out["pdi%d" % n] = pp; out["mdi%d" % n] = qq
            return out
        except Exception:
            return {}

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
        # ИЗМЕНЕНО: цена момента решения (entry_price сохранён без изменений)
        px, psrc, plag, pslip = self.decision_price(last, d); sgn = 1 if d == "long" else -1
        ind = self.entry_indicators(last)  # ДОПОЛНЕНО: признаки в журнал, логику не меняют
        self.st["positions"].append({
            "dir": d, "entry": px,
            "tp": round(px + sgn * C.TP_STEPS * C.PRICE_STEP, C.PRICE_SCALE),
            "sl": round(px - sgn * C.SL_STEPS * C.PRICE_STEP, C.PRICE_SCALE),
            "entry_bar": str(last["dt"]), "sess": last["sess"], "mode": self.st["mode"],
            "opened_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "bars_held": 0, "mfe": 0.0, "mae": 0.0,
            # ДОПОЛНЕНО: источник цены, лаг решения, проскальзывание
            "price_src": psrc, "entry_lag_sec": plag, "slip_steps": pslip, **ind})
        S.mark_bar(self.st, str(last["dt"]))
        self.st.setdefault("entry_history_ts", []).append(datetime.now(timezone.utc).timestamp())
        self.journal("entry", "Вход %s @ %.3f" % (d.upper(), px),
                     tp=self.st["positions"][-1]["tp"], sl=self.st["positions"][-1]["sl"],
                     bar=str(last["dt"]), open_now=len(self.st["positions"]),
                     src=psrc, lag_sec=plag, slip_steps=pslip, **ind)

    def close_pos(self, idx, px, reason, exit_bar):
        p = self.st["positions"][idx]
        gross = K.ticks_between(p["entry"], px, p["dir"]) * C.TICK_VALUE_RUB * C.QUANTITY
        costs = K.trade_cost_rub(); net = gross - costs
        self.con.execute("INSERT INTO trades(opened_at,closed_at,dir,qty,entry,exit,gross,costs,net,"
                         "reason,mode,entry_bar,exit_bar,slip) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (p["opened_at"], datetime.now(timezone.utc).isoformat(timespec="seconds"), p["dir"],
             C.QUANTITY, p["entry"], px, gross, costs, net, reason, p["mode"],
             p["entry_bar"], str(exit_bar), p.get("slip_steps", 0.0)))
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
        self._m = m  # ДОПОЛНЕНО: кэш баров для индикаторов входа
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
