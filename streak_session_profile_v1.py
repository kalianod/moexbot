# -*- coding: utf-8 -*-
"""
streak_session_profile_v1.py
Профиль торговой сессии по минутным свечам: где ликвидность, волатильность и ёмкость.
Стратегию НЕ тестирует - это шаг A, решение "в каком окне вообще искать сетап".

Читает только streak_minutes_v1.db. Ничего существующего не перезаписывает.
Выход: streak_session_profile_v1.csv, streak_session_by_ticker_v1.csv,
       streak_session_audit_v1.csv, streak_impulse_preview_v1.csv,
       streak_session_log_v1.txt
"""
import sqlite3, sys
from pathlib import Path
import numpy as np, pandas as pd

DB = Path("streak_minutes_v1.db")
LOG = Path("streak_session_log_v1.txt")
TARGET_POS = 400_000      # руб, целевая позиция для расчёта нужного участия
IMPULSE_PCT = 2.0         # порог импульса для превью частоты
IMPULSE_WIN = 30          # минут

def log(m):
    print(m, flush=True)
    with LOG.open("a", encoding="utf-8") as f: f.write(str(m)+"\n")

def main() -> int:
    LOG.write_text("", encoding="utf-8")
    if not DB.exists():
        log(f"ОШИБКА: нет {DB}"); return 1
    con = sqlite3.connect(DB)
    d = pd.read_sql_query("SELECT * FROM candles", con); con.close()
    d["begin"] = pd.to_datetime(d["begin"])
    d["day"] = d["begin"].dt.normalize()
    d["bucket"] = d["begin"].dt.floor("30min").dt.strftime("%H:%M")
    d["hour"] = d["begin"].dt.strftime("%H")
    g = d.groupby(["symbol","day"], sort=False)
    d["ret"] = g["close"].pct_change()
    d["rel_range"] = np.where(d["close"]>0, (d["high"]-d["low"])/d["close"], np.nan)
    d["sd_value"] = g["value"].transform("sum")
    d["share"] = np.where(d["sd_value"]>0, d["value"]/d["sd_value"], np.nan)
    d["imp"] = d["close"]/g["close"].shift(IMPULSE_WIN) - 1

    # --- 1. Аудит покрытия ---
    a = (d.groupby(["symbol","day"])
           .agg(n=("begin","size"), first=("begin","min"), last=("begin","max"),
                zero_vol_min=("volume", lambda s:(s==0).sum()),
                value_mln=("value", lambda s: s.sum()/1e6)).reset_index())
    a["missing_min"] = 531 - a["n"]
    a.to_csv("streak_session_audit_v1.csv", index=False, encoding="utf-8-sig")
    log(f"Свечей: {len(d):,} | stock-дней: {len(a)} | тикеров: {d.symbol.nunique()}")
    log(f"Свечей на stock-день: медиана {a.n.median():.0f}, min {a.n.min()}, max {a.n.max()}")
    log(f"Минут с нулевым объёмом: {int(a.zero_vol_min.sum()):,} "
        f"({a.zero_vol_min.sum()/len(d)*100:.2f}%)")
    log(f"Stock-дней с недостачей минут: {(a.missing_min>0).sum()} из {len(a)}")

    # --- 2. Профиль по 30-минутным окнам ---
    sh = d.groupby(["symbol","day","bucket"])["share"].sum().reset_index()
    tm = d.groupby(["symbol","day","bucket"]).size().reset_index(name="mins")
    tm["tshare"] = tm["mins"]/tm.groupby(["symbol","day"])["mins"].transform("sum")
    rows=[]
    for b, gb in d.groupby("bucket"):
        share = sh[sh.bucket==b]["share"].mean()*100
        tshare = tm[tm.bucket==b]["tshare"].mean()*100
        med_min = gb["value"].median()
        rows.append(dict(bucket=b, minutes=len(gb),
            mean_min_value_mln=gb["value"].mean()/1e6,
            median_min_value_mln=med_min/1e6,
            day_turnover_share_pct=share, time_share_pct=tshare,
            concentration_x=share/tshare if tshare>0 else np.nan,
            abs_ret_bp=gb["ret"].abs().mean()*1e4,
            rel_range_bp=gb["rel_range"].mean()*1e4,
            zero_vol_pct=(gb["volume"]==0).mean()*100,
            cap_1pct_rub=med_min*0.01,
            participation_for_target_pct=TARGET_POS/med_min*100 if med_min>0 else np.nan))
    p = pd.DataFrame(rows).sort_values("bucket")
    p.to_csv("streak_session_profile_v1.csv", index=False, encoding="utf-8-sig")
    log("\n=== ПРОФИЛЬ СЕССИИ (30-мин окна) ===")
    log(p[["bucket","day_turnover_share_pct","concentration_x","median_min_value_mln",
           "abs_ret_bp","rel_range_bp","cap_1pct_rub","participation_for_target_pct"]]
        .round(2).to_string(index=False))

    # --- 3. То же по тикерам x час ---
    t = (d.groupby(["symbol","hour"])
           .agg(mins=("value","size"), median_min_value_mln=("value", lambda s:s.median()/1e6),
                abs_ret_bp=("ret", lambda s:s.abs().mean()*1e4)).reset_index())
    t["cap_1pct_rub"] = t["median_min_value_mln"]*1e6*0.01
    t.to_csv("streak_session_by_ticker_v1.csv", index=False, encoding="utf-8-sig")
    log("\n=== Ёмкость 1% по тикерам: лучший и худший час, руб ===")
    for s, gs in t.groupby("symbol"):
        best = gs.loc[gs.cap_1pct_rub.idxmax()]; worst = gs.loc[gs.cap_1pct_rub.idxmin()]
        log(f"  {s:6s} лучший {best.hour}:00 -> {best.cap_1pct_rub:>10,.0f} | "
            f"худший {worst.hour}:00 -> {worst.cap_1pct_rub:>10,.0f}")

    # --- 4. Превью частоты импульсов (окна ПЕРЕКРЫВАЮТСЯ, это не счёт сделок) ---
    hit = d[d["imp"].abs()*100 >= IMPULSE_PCT]
    iv = (hit.groupby("bucket").size().reindex(p["bucket"]).fillna(0).astype(int)
            .reset_index(name="impulse_windows"))
    iv["per_stock_day"] = iv["impulse_windows"]/len(a)
    iv.to_csv("streak_impulse_preview_v1.csv", index=False, encoding="utf-8-sig")
    log(f"\n=== Превью: окон с |движением| >= {IMPULSE_PCT}% за {IMPULSE_WIN} мин ===")
    log(f"Всего окон: {len(hit):,} (перекрывающиеся, НЕ число независимых событий)")
    log(iv.to_string(index=False))
    log("\nГотово. База минутных свечей не изменялась.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
