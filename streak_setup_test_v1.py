# -*- coding: utf-8 -*-
"""
streak_setup_test_v1.py
Первый настоящий тест сетапа "импульс -> консолидация -> пробой" на минутках.

Читает только streak_minutes_v1.db. Ничего существующего не перезаписывает.
Выход: streak_setup_trades_v1.csv, streak_setup_summary_v1.csv,
       streak_setup_log_v1.txt
"""
import sqlite3, sys
from pathlib import Path
import numpy as np, pandas as pd

DB = Path("streak_minutes_v1.db")
LOG = Path("streak_setup_log_v1.txt")

IMP_THR = 0.010        # импульс: +1% за 30 минут
IMP_WIN = 30
CONS_MIN, CONS_MAX = 20, 90     # длительность паузы, минут
CONS_WIDTH = 0.010              # ширина паузы <= 1%
RETRACE = 0.40                  # откат не более 40% импульса
VOL_MULT = 1.5                  # объём пробойной минуты к медиане паузы
CHASE_MAX = 0.003               # не гнаться, если ушли выше границы на 0.3%
STOP_MAX = 0.010                # стоп дальше 1% - пропуск
TARGET_R = 1.5
HOLD_MAX = 20                   # минут в позиции
SESSION_PAD = 10                # за 10 мин до конца сессии выходим
COOLDOWN = 30                   # минут между сигналами по одной бумаге

CAPITAL = 100_000.0
RISK_RUB = 250.0                # 0.25% счёта
PARTICIP = 0.03                 # лимит участия 3% медианного минутного оборота
COMM = 0.0004                   # комиссия за сторону

# MINSTEP и LOTSIZE из ISS securities, сверено 2026-11-28.
SPEC = {"SBER":(0.01,1),"GAZP":(0.01,10),"LKOH":(0.5,1),"VTBR":(0.005,1),
        "NVTK":(0.1,1),"TATN":(0.1,1),"PLZL":(0.2,1),"ROSN":(0.05,1),"GMKN":(0.02,10)}

def log(m):
    print(m, flush=True)
    with LOG.open("a", encoding="utf-8") as f: f.write(str(m)+"\n")

def find_and_simulate(g, tick, lot):
    """g: минутный датафрейм одного symbol-day. Возвращает список сделок."""
    o,h,l,c,v = (g[k].to_numpy(float) for k in ("open","high","low","close","value"))
    filled = g["is_filled"].to_numpy(bool) if "is_filled" in g else np.zeros(len(g),bool)
    ts = g["begin"].to_numpy()
    n = len(g); out = []
    if n < IMP_WIN + CONS_MIN + 2: return out
    imp = np.full(n, np.nan); imp[IMP_WIN:] = c[IMP_WIN:]/c[:-IMP_WIN] - 1
    last_end = -10**9
    for i in np.where(imp >= IMP_THR)[0]:
        if i - last_end < COOLDOWN: continue
        base = c[i-IMP_WIN]; move = c[i] - base
        rhi, rlo, vals = -np.inf, np.inf, []
        for j in range(i+1, min(i+CONS_MAX+1, n)):
            if j-1 >= i+1:
                rhi = max(rhi, h[j-1]); rlo = min(rlo, l[j-1]); vals.append(v[j-1])
            dur = j-1-i
            if dur < CONS_MIN: continue
            if (rhi-rlo)/((rhi+rlo)/2) > CONS_WIDTH: break
            if rlo < c[i] - RETRACE*move: break
            if c[j] <= rhi: continue
            # пробой подтверждён на минуте j
            if vals and (v[j] < VOL_MULT*np.median(vals) or filled[j]): break
            if j+1 >= n: break
            entry = o[j+1] + tick
            if entry > rhi*(1+CHASE_MAX): break
            stop = rlo - tick; R = entry - stop
            if R <= 0 or R/entry > STOP_MAX: break
            tgt = entry + TARGET_R*R
            lo30 = max(0, j-30)
            cap = PARTIC*np.median(v[lo30:j]) if j > lo30 else 0.0
            qty = min(RISK_RUB/R, cap/entry)
            qty = np.floor(qty/lot)*lot
            if qty <= 0: break
            exit_px, reason, k_exit = None, None, None
            stop_bar = min(n, j+1+HOLD_MAX)
            for k in range(j+1, stop_bar):
                if l[k] <= stop: exit_px, reason, k_exit = stop-tick, "stop", k; break
                if h[k] >= tgt:  exit_px, reason, k_exit = tgt-tick, "target", k; break
                if c[k] < rhi:
                    exit_px = (o[k+1] if k+1 < n else c[k]) - tick
                    reason, k_exit = "back_in_range", k; break
                if k == stop_bar-1 or k >= n-SESSION_PAD:
                    exit_px, reason, k_exit = c[k]-tick, ("session" if k>=n-SESSION_PAD else "time"), k; break
            if exit_px is None: break
            pnl = (exit_px-entry)*qty - COMM*(entry+exit_px)*qty
            out.append(dict(begin=str(ts[j+1]), date=str(ts[j+1])[:10],
                bucket=str(ts[j+1])[11:16], impulse_pct=imp[i]*100, cons_min=dur,
                cons_width_pct=(rhi-rlo)/((rhi+rlo)/2)*100, entry=entry, stop=stop,
                R_pct=R/entry*100, qty=qty, pos_rub=entry*qty, exit=exit_px,
                reason=reason, held_min=k_exit-j, pnl_rub=pnl,
                R_net=pnl/(R*qty), capital_rub=CAPITAL))
            last_end = j
            break
    return out

def main() -> int:
    LOG.write_text("", encoding="utf-8")
    if not DB.exists(): log(f"ОШИБКА: нет {DB}"); return 1
    con = sqlite3.connect(DB)
    d = pd.read_sql_query("SELECT * FROM candles", con); con.close()
    d["begin"] = pd.to_datetime(d["begin"]); d["day"] = d["begin"].dt.normalize()
    d = d[d["symbol"].isin(SPEC)].sort_values(["symbol","begin"]).reset_index(drop=True)
    log(f"Свечей: {len(d):,} | тикеров: {d.symbol.nunique()} | "
        f"дней: {d.day.nunique()} | {d.day.min().date()}..{d.day.max().date()}")
    trades = []
    for (s, day), g in d.groupby(["symbol","day"], sort=False):
        g = g.reset_index(drop=True)
        # гэп-контроль: если между свечами больше минуты, разрываем день на куски
        gaps = g["begin"].diff().dt.total_seconds().fillna(60) > 60
        g["seg"] = gaps.cumsum()
        tick, lot = SPEC[s]
        for _, gg in g.groupby("seg"):
            for t in find_and_simulate(gg.reset_index(drop=True), tick, lot):
                t["symbol"] = s; trades.append(t)
    if not trades:
        log("Сделок не найдено. Проверь пороги."); return 1
    t = pd.DataFrame(trades)
    t.to_csv("streak_setup_trades_v1.csv", index=False, encoding="utf-8-sig")
    log(f"\nСделок: {len(t)} | дат: {t.date.nunique()} | тикеров: {t.symbol.nunique()}")
    log(f"Причины выхода: {t.reason.value_counts().to_dict()}")
    log(f"Средний стоп: {t.R_pct.mean():.3f}% | медиана: {t.R_pct.median():.3f}%")
    log(f"Средняя позиция: {t.pos_rub.mean():,.0f} руб | медиана {t.pos_rub.median():,.0f}")

    def stats(x, label):
        daily = x.groupby("date")["R_net"].mean()
        nd = len(daily); se = daily.std(ddof=1)/np.sqrt(nd) if nd > 1 else np.nan
        return dict(scope=label, trades=len(x), dates=nd,
            winrate_pct=(x.pnl_rub>0).mean()*100, mean_R=x.R_net.mean(),
            median_R=x.R_net.median(), t_day=daily.mean()/se if se and se>0 else np.nan,
            pnl_rub=x.pnl_rub.sum(), rub_per_trade=x.pnl_rub.mean(),
            mean_held=x.held_min.mean())
    rows = [stats(t, "ALL")]
    rows += [stats(t[t.symbol==s], f"sym:{s}") for s in sorted(t.symbol.unique())]
    rows += [stats(t[t.date.str[:4]==y], f"year:{y}") for y in sorted(t.date.str[:4].unique())]
    rows += [stats(t[t.bucket<"12:00"], "win:morning"),
             stats(t[(t.bucket>="12:00")&(t.bucket<"15:00")], "win:midday"),
             stats(t[t.bucket>="15:00"], "win:afternoon")]
    s = pd.DataFrame([r for r in rows if r["trades"]>0])
    s.to_csv("streak_setup_summary_v1.csv", index=False, encoding="utf-8-sig")
    log("\n=== РЕЗУЛЬТАТ (R_net после комиссии и спреда) ===")
    log(s.round(3).to_string(index=False))
    log("\nГотово. База минуток не изменялась.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
