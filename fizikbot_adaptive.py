"""fizikbot_adaptive.py — измерение адаптивных тейков. READ-ONLY, бота не меняет.
ВАЖНО: симуляция корректна только при отключённом стопе (sl=0) — исход тогда
однозначно: MFE >= TP -> тейк, иначе таймаут. При включённом стопе нужен побарный порядок.
Режим перекрытия (каждое событие независимо) — как на странице fiz_trades.
"""
import numpy as np, pandas as pd
import fizikbot_events as E

MS, SPX = 0.001, 1.0          # юань: шаг и стоимость шага
COST = 3                       # издержки в шагах, как в прогоне страницы
WIN = 3                        # окно удержания, сессий
N_ATR, N_ER = 96, 72           # окна индикаторов в барах (8ч и 6ч)
SPLIT = "2026-10-01"           # граница train/test


def build(symbol, entry_mode="causal"):
    """Таблица событий: вход, горизонт, MFE, таймаут-PnL + причинные индикаторы."""
    _, m = E.load_bars(symbol)
    m = m.dropna(subset=["sess"]).reset_index(drop=True)
    ev = E.causal_events(symbol)
    o, h, l, c = (m[k].to_numpy(float) for k in ("open", "high", "low", "close"))
    sess = m["sess"].to_numpy(); dts = m["dt"]
    names = sorted(m["sess"].unique()); pos = {s: k for k, s in enumerate(names)}
    last = {s: g.index[-1] for s, g in m.groupby("sess", sort=True)}

    # индикаторы: shift(1) — на момент входа известен только предыдущий завершённый бар
    rng = pd.Series((h - l) / MS)
    atr = rng.rolling(N_ATR).median().shift(1).to_numpy()
    cs = pd.Series(c)
    net = cs.diff(N_ER).abs()
    path = cs.diff().abs().rolling(N_ER).sum()
    er = (net / path.replace(0, np.nan)).shift(1).to_numpy()
    drift = np.sign(cs.diff(N_ER)).shift(1).to_numpy()

    rows = []
    for _, e in ev.iterrows():
        i = int(dts.searchsorted(e.bar_ts))
        stb = i + 1 if entry_mode == "causal" else i
        if stb >= len(m) - 1 or stb < 1:
            continue
        k = pos[sess[stb]]
        en = last[names[min(k + WIN, len(names) - 1)]]
        if en <= stb:
            continue
        d = "short" if e.side == "yur_long" else "long"
        entry = o[stb]
        seg_h, seg_l = h[stb + 1:en + 1], l[stb + 1:en + 1]
        if len(seg_h) == 0:
            continue
        fav = (entry - seg_l) if d == "short" else (seg_h - entry)
        mfe = float(np.max(fav)) / MS
        adv = (seg_h - entry) if d == "short" else (entry - seg_l)
        mae = float(np.max(adv)) / MS
        tmo = ((entry - c[en]) if d == "short" else (c[en] - entry)) / MS - COST
        rows.append({"sess": names[k], "dir": d, "entry": entry, "mfe": mfe, "mae": mae,
                     "tmo": tmo, "atr": atr[stb], "er": er[stb], "drift": drift[stb],
                     "entry_dt": str(dts.iloc[stb])[:16]})
    return pd.DataFrame(rows)


def outcome(df, tp):
    """Исход при тейке tp (шаги). tp может быть скаляром или массивом по строкам."""
    tp = np.broadcast_to(np.asarray(tp, dtype=float), (len(df),))
    hit = df["mfe"].to_numpy() >= tp
    return np.where(hit, tp - COST, df["tmo"].to_numpy()), hit


def aligned(df):
    """Наша сторона совпадает с дрейфом цены (drift>0 = вверх)."""
    dr = df["drift"].fillna(0).to_numpy()
    return ((df["dir"].to_numpy() == "long") & (dr > 0)) | ((df["dir"].to_numpy() == "short") & (dr < 0))


def pol_fixed(df, tp):   return np.full(len(df), float(tp))
def pol_atr(df, k, tmin=50, tmax=350):
    a = np.nan_to_num(df["atr"].to_numpy(), nan=np.nanmedian(df["atr"]))
    return np.clip(np.round(k * a), tmin, tmax)
def pol_er(df, chop=120, lo=0.25, hi=0.50, trend=350):
    e = np.nan_to_num(df["er"].to_numpy(), nan=0.0)
    w = np.clip((e - lo) / (hi - lo), 0, 1)
    return np.round(chop + w * (trend - chop))
def pol_dir(df, against=120, align=350):
    return np.where(aligned(df), align, against).astype(float)
def pol_hybrid(df, k, mult=0.5, tmin=50, tmax=350):
    base = pol_atr(df, k, tmin, tmax)
    return np.clip(np.round(np.where(aligned(df), base, base * mult)), tmin, tmax)


def report(name, df, tp):
    pnl, hit = outcome(df, tp)
    tr = df["sess"].to_numpy() < SPLIT
    per = pd.Series(pnl).groupby(df["sess"]).sum()
    return {"политика": name, "сделок": len(df), "тейков%": round(100 * hit.mean(), 1),
            "итого": round(pnl.sum(), 0), "сред": round(pnl.mean(), 1),
            "train": round(pnl[tr].sum(), 0), "test": round(pnl[~tr].sum(), 0),
            "сессий+": int((per > 0).sum()), "сессий": len(per),
            "худшая_сессия": round(per.min(), 0)}


def main(symbol="CRZ6", entry_mode="causal"):
    df = build(symbol, entry_mode)
    print(f"=== {symbol} | вход={entry_mode} | событий={len(df)} | сессий={df.sess.nunique()} "
          f"| SL=0 COST={COST} WIN={WIN} ATR_N={N_ATR} ER_N={N_ER} ===")
    print("MFE медиана:", round(df.mfe.median(), 1), "| ATR медиана:", round(df.atr.median(), 1),
          "| ER медиана:", round(df.er.median(), 3))
    tr = df.sess < SPLIT
    print(f"train={int(tr.sum())} событий до {SPLIT} | test={int((~tr).sum())} после\n")

    res = [report(f"фикс {t}", df, pol_fixed(df, t)) for t in (60,100,120,160,200,250,300,350)]
    fams = {}
    fams["A_atr"] = [(f"A k={k}", pol_atr(df, k)) for k in (4,6,8,10,12,16)]
    fams["B_er"]  = [(f"B chop={c}", pol_er(df, c)) for c in (80,120,160)]
    fams["C_dir"] = [(f"C against={a}", pol_dir(df, a)) for a in (80,120,160,200)]
    fams["D_hyb"] = [(f"D k={k} m={m}", pol_hybrid(df, k, m)) for k in (6,10) for m in (0.3,0.5,0.7)]
    for f, items in fams.items():
        res += [report(n, df, tp) for n, tp in items]

    out = pd.DataFrame(res)
    print(out.to_string(index=False))
    print("\n=== WALK-FORWARD: выбор по train, оценка на test ===")
    for f, items in fams.items():
        scored = [(report(n, df, tp), n, tp) for n, tp in items]
        best = max(scored, key=lambda r: r[0]["train"])
        b = best[0]
        base = report("фикс 350", df, pol_fixed(df, 350))
        print(f"{f:8s} выбрано по train: {best[1]:16s} train={b['train']:8.0f} "
              f"test={b['test']:8.0f} | база350 test={base['test']:8.0f} "
              f"| выигрыш на test={b['test']-base['test']:+8.0f}")
    out.to_csv("/home/kalian/moexbot/logs/fizikbot_adaptive_%s.csv" % entry_mode, index=False)
    print("\nCSV сохранён в logs/")


if __name__ == "__main__":
    import sys
    main("CRZ6", sys.argv[1] if len(sys.argv) > 1 else "causal")


def boot_delta(df, tp, base_tp=350, n=4000, seed=7):
    """Бутстрап разницы с базой по СЕССИЯМ (независимые наблюдения)."""
    pnl, _ = outcome(df, tp)
    bsl, _ = outcome(df, pol_fixed(df, base_tp))
    d = pd.Series(pnl - bsl).groupby(df["sess"]).sum().to_numpy()
    rng = np.random.default_rng(seed)
    sims = d[rng.integers(0, len(d), size=(n, len(d)))].sum(axis=1)
    return d.sum(), np.percentile(sims, [5, 50, 95]), float((sims > 0).mean())


def main_full(symbol="CRZ6", entry_mode="causal"):
    df = build(symbol, entry_mode)
    bpnl, _ = outcome(df, pol_fixed(df, 350))
    print(f"=== {symbol} ПОЛНЫЙ ИНТЕРВАЛ | вход={entry_mode} | событий={len(df)} "
          f"| сессий={df.sess.nunique()} | SL=0 COST={COST} ===")
    cands = [(f"фикс {t}", pol_fixed(df, t)) for t in (100, 160, 200, 250, 300, 350)]
    cands += [(f"A k={k}", pol_atr(df, k)) for k in (16, 24, 32, 48, 64)]
    cands += [(f"C against={a}", pol_dir(df, a)) for a in (100, 120, 140, 160, 180, 200, 220)]
    cands += [(f"D k={k} m={m}", pol_hybrid(df, k, m)) for k in (24, 32) for m in (0.4, 0.6)]
    rows = []
    for n, tp in cands:
        r = report(n, df, tp)
        d, ci, p = boot_delta(df, tp)
        r["Δvs350"] = round(d, 0); r["CI5"] = round(ci[0], 0)
        r["CI95"] = round(ci[2], 0); r["P(Δ>0)"] = round(p, 3)
        rows.append((r, n, tp))
    out = pd.DataFrame([r for r, _, _ in rows]).sort_values("итого", ascending=False)
    print(out.to_string(index=False))

    er = df["er"].fillna(0).to_numpy(); al = aligned(df)
    buckets = {"ER<0.10": er < 0.10, "ER .10-.25": (er >= 0.10) & (er < 0.25),
               "ER>=0.25": er >= 0.25, "по дрейфу": al, "против дрейфа": ~al}
    print("\n=== Δ к базе ПО РЕЖИМАМ (топ-5 политик) ===")
    for r, n, tp in sorted(rows, key=lambda x: -x[0]["итого"])[:5]:
        pnl, _ = outcome(df, tp)
        parts = [f"{bn}: {pnl[np.asarray(m)].sum() - bpnl[np.asarray(m)].sum():+8.0f}"
                 for bn, m in buckets.items()]
        print(f"{n:16s} " + " | ".join(parts))
    print("\n=== РАЗМЕР БАКЕТОВ ===")
    for bn, m in buckets.items():
        m = np.asarray(m); print(f"  {bn:14s} событий={int(m.sum()):4d}  база={bpnl[m].sum():9.0f}")
    out.to_csv("/home/kalian/moexbot/logs/fizikbot_adaptive_full_%s.csv" % entry_mode, index=False)
    print("\nCSV: logs/fizikbot_adaptive_full_%s.csv" % entry_mode)


def seq_run(symbol="CRZ6", entry_mode="causal", tp=350, skip_against=False, skip_er=None):
    """Последовательный режим: одна позиция, вход только после освобождения слота.
    SL=0 -> исход: первое касание TP, иначе таймаут на границе сессии."""
    _, m = E.load_bars(symbol)
    m = m.dropna(subset=["sess"]).reset_index(drop=True)
    ev = E.causal_events(symbol)
    o, h, l, c = (m[k].to_numpy(float) for k in ("open", "high", "low", "close"))
    sess = m["sess"].to_numpy(); dts = m["dt"]
    names = sorted(m["sess"].unique()); pos = {s: k for k, s in enumerate(names)}
    last = {s: g.index[-1] for s, g in m.groupby("sess", sort=True)}
    cs = pd.Series(c)
    er = (cs.diff(N_ER).abs() / cs.diff().abs().rolling(N_ER).sum().replace(0, np.nan)).shift(1).to_numpy()
    dr = np.sign(cs.diff(N_ER)).shift(1).to_numpy()
    busy = -1; rows = []
    for _, e in ev.iterrows():
        i = int(dts.searchsorted(e.bar_ts)); stb = i + 1 if entry_mode == "causal" else i
        if stb >= len(m) - 1 or stb < 1 or stb <= busy:
            continue
        d = "short" if e.side == "yur_long" else "long"
        a = (d == "long" and dr[stb] > 0) or (d == "short" and dr[stb] < 0)
        if skip_against and not a:
            continue
        if skip_er is not None and float(np.nan_to_num(er[stb], nan=0.0)) >= skip_er:
            continue
        k = pos[sess[stb]]; en = last[names[min(k + WIN, len(names) - 1)]]
        if en <= stb:
            continue
        entry = o[stb]
        hh, ll = h[stb + 1:en + 1], l[stb + 1:en + 1]
        fav = (entry - ll) if d == "short" else (hh - entry)
        reach = np.flatnonzero(fav >= tp * MS)
        if len(reach):
            j = stb + 1 + int(reach[0]); pnl = float(tp - COST); reason = "take"
        else:
            j = en
            pnl = ((entry - c[en]) if d == "short" else (c[en] - entry)) / MS - COST
            reason = "timeout"
        busy = j
        rows.append({"sess": names[k], "dir": d, "pnl": pnl, "reason": reason,
                     "aligned": bool(a), "er": float(np.nan_to_num(er[stb], nan=0.0)),
                     "entry_dt": str(dts.iloc[stb])[:16], "exit_dt": str(dts.iloc[j])[:16]})
    return pd.DataFrame(rows)


def boot_vs(pnl, sess, base_pnl, base_sess, n=4000, seed=7):
    """Бутстрап разницы по сессиям; отсутствующие сессии = 0."""
    a = pd.Series(pnl).groupby(sess).sum()
    b = pd.Series(base_pnl).groupby(base_sess).sum()
    idx = sorted(set(a.index) | set(b.index))
    d = (a.reindex(idx).fillna(0) - b.reindex(idx).fillna(0)).to_numpy()
    rng = np.random.default_rng(seed)
    sims = d[rng.integers(0, len(d), size=(n, len(d)))].sum(axis=1)
    return d.sum(), np.percentile(sims, [5, 95]), float((sims > 0).mean())


def main_filters(symbol="CRZ6", entry_mode="causal", tp=350):
    df = build(symbol, entry_mode)
    al = aligned(df); er = df["er"].fillna(0).to_numpy()
    bp, _ = outcome(df, pol_fixed(df, tp))
    print(f"=== {symbol} | вход={entry_mode} | TP={tp} SL=0 COST={COST} WIN={WIN} "
          f"| N_ER={N_ER} (={N_ER*5//60}ч) ===")
    variants = [("без фильтра", np.ones(len(df), bool)),
                ("пропуск против дрейфа", al),
                ("пропуск ER>=0.25", er < 0.25),
                ("оба фильтра", al & (er < 0.25))]
    print("\n--- ПЕРЕКРЫТИЕ (каждое событие независимо) ---")
    print(f"{'фильтр':24s}{'сделок':>7s}{'итого':>9s}{'сред':>7s}{'сессий+':>9s}{'Δvs база':>10s}{'CI5':>9s}{'CI95':>9s}{'P(Δ>0)':>8s}")
    for n, mask in variants:
        sub = df[mask].reset_index(drop=True)
        pnl, _ = outcome(sub, pol_fixed(sub, tp))
        per = pd.Series(pnl).groupby(sub["sess"]).sum()
        d, ci, p = boot_vs(pnl, sub["sess"].to_numpy(), bp, df["sess"].to_numpy())
        print(f"{n:24s}{len(sub):7d}{pnl.sum():9.0f}{pnl.mean():7.1f}"
              f"{int((per>0).sum()):4d}/{len(per):<4d}{d:10.0f}{ci[0]:9.0f}{ci[1]:9.0f}{p:8.3f}")

    print("\n--- ПОСЛЕДОВАТЕЛЬНО (одна позиция) ---")
    cfg = [("без фильтра", False, None), ("пропуск против дрейфа", True, None),
           ("пропуск ER>=0.25", False, 0.25), ("оба фильтра", True, 0.25)]
    base = seq_run(symbol, entry_mode, tp, False, None)
    print(f"{'фильтр':24s}{'сделок':>7s}{'итого':>9s}{'сред':>7s}{'тейков':>7s}{'Δvs база':>10s}{'CI5':>9s}{'CI95':>9s}{'P(Δ>0)':>8s}")
    for n, sa, se in cfg:
        t = seq_run(symbol, entry_mode, tp, sa, se)
        d, ci, p = boot_vs(t["pnl"].to_numpy(), t["sess"].to_numpy(),
                           base["pnl"].to_numpy(), base["sess"].to_numpy())
        print(f"{n:24s}{len(t):7d}{t.pnl.sum():9.0f}{t.pnl.mean():7.1f}"
              f"{int((t.reason=='take').sum()):7d}{d:10.0f}{ci[0]:9.0f}{ci[1]:9.0f}{p:8.3f}")
    print("\nБаза последовательно, первые 5 сделок:")
    print(base.head(5).to_string(index=False))


# --- ДОПОЛНЕНО: ADX / DI по Уайлдеру, причинно (shift 1 бар) ---
def _wilder(x, n):
    return pd.Series(x).ewm(alpha=1.0 / n, adjust=False).mean().to_numpy()


def adx_di(m, n=14):
    h = m["high"].to_numpy(float); l = m["low"].to_numpy(float); c = m["close"].to_numpy(float)
    ph = np.concatenate(([h[0]], h[:-1])); pl = np.concatenate(([l[0]], l[:-1])); pc = np.concatenate(([c[0]], c[:-1]))
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    up = h - ph; dn = pl - l
    pdm = np.where((up > dn) & (up > 0), up, 0.0)
    mdm = np.where((dn > up) & (dn > 0), dn, 0.0)
    trs = _wilder(tr, n); trs = np.where(trs == 0, np.nan, trs)
    pdi = 100 * _wilder(pdm, n) / trs
    mdi = 100 * _wilder(mdm, n) / trs
    s = pdi + mdi
    dx = 100 * np.abs(pdi - mdi) / np.where(s == 0, np.nan, s)
    adx = _wilder(np.nan_to_num(dx, nan=0.0), n)
    sh = lambda a: pd.Series(a).shift(1).to_numpy()
    return sh(adx), sh(pdi), sh(mdi)


def build_adx(symbol="CRZ6", entry_mode="causal", n=14):
    """Таблица событий + ADX/DI на момент входа (сопоставление по времени бара входа)."""
    df = build(symbol, entry_mode)
    _, m = E.load_bars(symbol)
    m = m.dropna(subset=["sess"]).reset_index(drop=True)
    a, p, q = adx_di(m, n)
    keys = m["dt"].astype(str).str[:16].tolist()
    lut = {k: (a[i], p[i], q[i]) for i, k in enumerate(keys)}
    vals = [lut.get(d, (np.nan, np.nan, np.nan)) for d in df["entry_dt"]]
    df["adx"] = [v[0] for v in vals]; df["pdi"] = [v[1] for v in vals]; df["mdi"] = [v[2] for v in vals]
    return df


def pol_adx_scale(df, k, ref=25.0, tmin=50, tmax=350):
    """Тейк обратно пропорционален ADX: сильный тренд -> меньше тейк."""
    a = np.nan_to_num(df["atr"].to_numpy(), nan=np.nanmedian(df["atr"]))
    x = np.clip(np.nan_to_num(df["adx"].to_numpy(), nan=ref), 5, 100)
    return np.clip(np.round(k * a * ref / x), tmin, tmax)


def aligned_di(df):
    p = df["pdi"].to_numpy(); q = df["mdi"].to_numpy(); d = df["dir"].to_numpy()
    return ((d == "long") & (p > q)) | ((d == "short") & (q > p))


def main_adx(symbol="CRZ6", entry_mode="causal", n=14, tp=350):
    df = build_adx(symbol, entry_mode, n)
    bp, _ = outcome(df, pol_fixed(df, tp))
    x = df["adx"].fillna(0).to_numpy()
    print(f"=== ADX({n}) | {symbol} | вход={entry_mode} | событий={len(df)} | база TP={tp} ===")
    ok = df[["er", "adx"]].dropna()
    # ИЗМЕНЕНО: Spearman = Пирсон по рангам. В venv нет scipy, а pandas
    # для method="spearman" требует scipy.stats.spearmanr. Результат идентичен.
    rho_s = ok["er"].rank().corr(ok["adx"].rank())
    print("ADX медиана %.1f | корреляция с ER: Pearson %.3f, Spearman %.3f"
          % (ok.adx.median(), ok.er.corr(ok.adx), rho_s))
    print("\n--- БАЗА по бакетам ADX (разделяет ли ADX прибыльность?) ---")
    for nm, mask in [("ADX<15", x < 15), ("15-25", (x >= 15) & (x < 25)),
                     ("25-40", (x >= 25) & (x < 40)), (">=40", x >= 40)]:
        if mask.sum():
            print(f"  {nm:8s} событий={int(mask.sum()):4d} итог={bp[mask].sum():9.0f} "
                  f"сред={bp[mask].mean():7.1f}")
    rows = []
    def add(nm, sub, tpv):
        pnl, _ = outcome(sub, tpv)
        d, ci, p = boot_vs(pnl, sub["sess"].to_numpy(), bp, df["sess"].to_numpy())
        tr = sub["sess"].to_numpy() < SPLIT
        btr = bp[df["sess"].to_numpy() < SPLIT].sum(); bte = bp[df["sess"].to_numpy() >= SPLIT].sum()
        rows.append({"политика": nm, "сделок": len(sub), "итого": round(pnl.sum(), 0),
                     "сред": round(pnl.mean(), 1), "Δ": round(d, 0),
                     "CI5": round(ci[0], 0), "CI95": round(ci[1], 0), "P(Δ>0)": round(p, 3),
                     "Δtrain": round(pnl[tr].sum() - btr, 0), "Δtest": round(pnl[~tr].sum() - bte, 0)})
    for T in (20, 25, 30, 40):
        sub = df[x <= T].reset_index(drop=True)
        add(f"E пропуск ADX>{T}", sub, pol_fixed(sub, tp))
    for k in (12, 16, 24):
        add(f"F k={k} ref25", df, pol_adx_scale(df, k))
    al = aligned_di(df)
    for a in (140, 180, 220):
        add(f"G DI against={a}", df, np.where(al, tp, a).astype(float))
    out = pd.DataFrame(rows).sort_values("Δ", ascending=False)
    print("\n--- ПОЛИТИКИ (перекрытие) ---")
    print(out.to_string(index=False))
    good = out[(out["Δ"] > 0) & (out["P(Δ>0)"] >= 0.95) & (out["CI5"] > 0)
               & (out["Δtrain"] > 0) & (out["Δtest"] > 0)]
    print("\nПрошли ВСЕ критерии приёмки:", len(good))
    if len(good):
        print(good.to_string(index=False))
        print("-> следующий шаг: проверка в последовательном режиме")
    else:
        print("-> отклонено. В последовательный режим не переносим.")
    out.to_csv("/home/kalian/moexbot/logs/fizikbot_adx_%d.csv" % n, index=False)
