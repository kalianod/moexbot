"""fizikbot_variants.py — широкий скрининг вариантов входа/выхода. READ-ONLY.
Ворота приёмки зафиксированы ЗАРАНЕЕ: Δ>0, P(Δ>0)>=0.95, CI5>0, плюс на train и test.
Не проходит хоть одно — вариант отклоняется без обсуждения.
Базовый прогон обязан воспроизвести 23718 ₽ (сверка с fizikbot_adaptive).
"""
import numpy as np, pandas as pd
import fizikbot_events as E
import fizikbot_adaptive as A

MS, COST, SPLIT = 0.001, 3, "2026-10-01"
EPS = 1e-9  # допуск на float при сравнении цен


class Paths:
    """Кэш путей: на каждое событие — индекс входа и границы сессий +1/+2/+3."""
    def __init__(self, symbol="CRZ6", entry_mode="causal"):
        _, m = E.load_bars(symbol)
        m = m.dropna(subset=["sess"]).reset_index(drop=True)
        self.m = m
        self.o = m["open"].to_numpy(float); self.h = m["high"].to_numpy(float)
        self.l = m["low"].to_numpy(float); self.c = m["close"].to_numpy(float)
        self.dt = m["dt"].to_numpy(); self.sess = m["sess"].to_numpy()
        names = sorted(m["sess"].unique()); pos = {s: i for i, s in enumerate(names)}
        last = {s: g.index[-1] for s, g in m.groupby("sess", sort=True)}
        self.names = names
        self.pos = pos      # ДОПОЛНЕНО: нужно для тестов со случайными временами входа
        self.last = last
        ev = E.causal_events(symbol)
        self.ev_cols = list(ev.columns)
        self.ev = []
        for r in ev.itertuples():
            i = int(m["dt"].searchsorted(r.bar_ts))
            stb = i + 1 if entry_mode == "causal" else i
            if stb < 1 or stb >= len(m) - 1:
                continue
            k = pos[self.sess[stb]]
            en = {w: last[names[min(k + w, len(names) - 1)]] for w in (1, 2, 3)}
            if en[3] <= stb:
                continue
            self.ev.append({"stb": stb, "en": en, "entry": self.o[stb],
                            "dir": "short" if r.side == "yur_long" else "long",
                            "sess": names[k], "val": float(getattr(r, "val", 0) or 0)})
        self.n = len(self.ev)
        self.sess_arr = np.array([e["sess"] for e in self.ev])
        self.vals = np.array([e["val"] for e in self.ev])


def sim_fixed(P, w=3, tp=350, sl=0, step_mode=False):
    """Вход по рынку на open бара входа. Стоп приоритетнее тейка в одном баре."""
    pnl = np.zeros(P.n); kept = np.ones(P.n, bool)
    for j, e in enumerate(P.ev):
        a, b = e["stb"] + 1, e["en"][w] + 1
        hh, ll, cc = P.h[a:b], P.l[a:b], P.c[a:b]
        if not len(hh):
            kept[j] = False; continue
        ent = e["entry"]; long = e["dir"] == "long"; sgn = 1 if long else -1
        tpx = ent + sgn * tp * MS
        if step_mode:
            # конвенция adaptive: сравнение в шагах (float усекает касания ровно на TP)
            mfe = float(np.max((hh - ent) if long else (ent - ll))) / MS
            it = np.array([0], int) if mfe >= tp else np.array([], int)
        else:
            it = np.flatnonzero(hh >= tpx - EPS if long else ll <= tpx + EPS)
        isl = np.array([], int)
        if sl > 0:
            slx = ent - sgn * sl * MS
            isl = np.flatnonzero(ll <= slx if long else hh >= slx)
        if len(isl) and (not len(it) or isl[0] <= it[0]):
            pnl[j] = -sl - COST
        elif len(it):
            pnl[j] = tp - COST
        else:
            pnl[j] = sgn * (cc[-1] - ent) / MS - COST
    return pnl, kept


def evaluate(P, name, pnl, kept, base):
    tr = P.sess_arr < SPLIT
    d, ci, p = A.boot_vs(pnl, P.sess_arr, base, P.sess_arr)
    k = int(kept.sum())
    row = {"вариант": name, "сделок": k, "итого": round(float(pnl.sum()), 0),
           "сред": round(float(pnl[kept].mean()), 1) if k else 0.0,
           "Δ": round(float(d), 0), "CI5": round(float(ci[0]), 0),
           "CI95": round(float(ci[1]), 0), "P": round(float(p), 3),
           "Δtrain": round(float(pnl[tr].sum() - base[tr].sum()), 0),
           "Δtest": round(float(pnl[~tr].sum() - base[~tr].sum()), 0)}
    row["ВОРОТА"] = "PASS" if (row["Δ"] > 0 and row["P"] >= 0.95 and row["CI5"] > 0
                               and row["Δtrain"] > 0 and row["Δtest"] > 0) else "—"
    return row


def sim_limit(P, w=3, tp=350, X=5, N=6, mode="hybrid", strict=False):
    """Лимитка на откате X шагов. mode: pure=ждём всё окно, hybrid=через N баров
    рынок, cancel=через N баров отмена. strict=исполнение только при проходе насквозь.
    Консервативно: после исполнения путь начинается со СЛЕДУЮЩЕГО бара."""
    pnl = np.zeros(P.n); kept = np.zeros(P.n, bool)
    for j, e in enumerate(P.ev):
        a, b = e["stb"] + 1, e["en"][w] + 1
        hh, ll, cc = P.h[a:b], P.l[a:b], P.c[a:b]
        if not len(hh):
            continue
        long = e["dir"] == "long"; sgn = 1 if long else -1
        lim = e["entry"] - sgn * X * MS
        # FIX: поиск исполнения ограничен первыми N барами для hybrid/cancel.
        # Было: поиск по всему окну -> N не влиял, гибрид не проверялся.
        win = len(hh) if mode == "pure" else min(N, len(hh))
        hw, lw = hh[:win], ll[:win]
        fi = np.flatnonzero((lw < lim) if strict else (lw <= lim)) if long else \
             np.flatnonzero((hw > lim) if strict else (hw >= lim))
        if len(fi):
            ent = lim; start = a + int(fi[0]) + 1
        elif mode == "hybrid":
            k = min(N, len(hh))
            ent = cc[k - 1]; start = a + k
        else:
            continue
        h2, l2, c2 = P.h[start:b], P.l[start:b], P.c[start:b]
        if not len(h2):
            continue
        tpx = ent + sgn * tp * MS
        it = np.flatnonzero(h2 >= tpx if long else l2 <= tpx)
        pnl[j] = (tp - COST) if len(it) else sgn * (c2[-1] - ent) / MS - COST
        kept[j] = True
    return pnl, kept


def sim_trail(P, w=3, tp=350, act=100, trail=80):
    """Трейлинг: после +act шагов стоп тянется на trail от лучшего уровня.
    Лучший уровень берётся по ПРЕДЫДУЩИМ барам — без заглядывания внутрь бара."""
    pnl = np.zeros(P.n); kept = np.ones(P.n, bool)
    for j, e in enumerate(P.ev):
        a, b = e["stb"] + 1, e["en"][w] + 1
        hh, ll, cc = P.h[a:b], P.l[a:b], P.c[a:b]
        if not len(hh):
            kept[j] = False; continue
        ent = e["entry"]; long = e["dir"] == "long"; sgn = 1 if long else -1
        fav = ((hh - ent) if long else (ent - ll)) / MS
        adv = ((ent - ll) if long else (hh - ent)) / MS
        best_prev = np.concatenate(([0.0], np.maximum.accumulate(fav)[:-1]))
        armed = best_prev >= act
        breach = armed & ((best_prev + adv) >= trail)
        it = np.flatnonzero(fav >= tp); ib = np.flatnonzero(breach)
        if len(ib) and (not len(it) or ib[0] <= it[0]):
            pnl[j] = best_prev[ib[0]] - trail - COST
        elif len(it):
            pnl[j] = tp - COST
        else:
            pnl[j] = sgn * (cc[-1] - ent) / MS - COST
    return pnl, kept


def sim_be(P, w=3, tp=350, sl=425, be_at=100):
    """ПРИБЛИЖЁННО: после +be_at стоп в безубыток; срабатывание по CLOSE бара
    (по low/high внутри бара порядок неизвестен). Помечено ≈ в отчёте."""
    pnl = np.zeros(P.n); kept = np.ones(P.n, bool)
    for j, e in enumerate(P.ev):
        a, b = e["stb"] + 1, e["en"][w] + 1
        hh, ll, cc = P.h[a:b], P.l[a:b], P.c[a:b]
        if not len(hh):
            kept[j] = False; continue
        ent = e["entry"]; long = e["dir"] == "long"; sgn = 1 if long else -1
        fav = ((hh - ent) if long else (ent - ll)) / MS
        adv = ((ent - ll) if long else (hh - ent)) / MS
        close_pnl = sgn * (cc - ent) / MS
        best_prev = np.concatenate(([0.0], np.maximum.accumulate(fav)[:-1]))
        ibe = np.flatnonzero((best_prev >= be_at) & (close_pnl <= 0))
        isl = np.flatnonzero(adv >= sl); it = np.flatnonzero(fav >= tp)
        cands = []
        if len(isl): cands.append((int(isl[0]), -sl - COST))
        if len(ibe): cands.append((int(ibe[0]), -COST))
        if len(it):  cands.append((int(it[0]), tp - COST))
        if cands:
            pnl[j] = min(cands, key=lambda t: t[0])[1]
        else:
            pnl[j] = close_pnl[-1] - COST
    return pnl, kept


def sim_val(P, w=3, tp=350, q=50):
    """Оставляем только события с размером заявки юрлиц выше перцентиля q."""
    base, _ = sim_fixed(P, w, tp, 0)
    if not P.vals.any():
        return base, np.ones(P.n, bool)
    thr = np.percentile(P.vals, q)
    kept = P.vals >= thr
    return np.where(kept, base, 0.0), kept


def sim_opp(P, w=3, tp=350):
    """Выход по CLOSE бара, где появился встречный сигнал (раньше тейка/таймаута)."""
    idx_long = np.array([e["stb"] for e in P.ev if e["dir"] == "long"])
    idx_short = np.array([e["stb"] for e in P.ev if e["dir"] == "short"])
    pnl = np.zeros(P.n); kept = np.ones(P.n, bool)
    for j, e in enumerate(P.ev):
        a, b = e["stb"] + 1, e["en"][w] + 1
        hh, ll, cc = P.h[a:b], P.l[a:b], P.c[a:b]
        if not len(hh):
            kept[j] = False; continue
        ent = e["entry"]; long = e["dir"] == "long"; sgn = 1 if long else -1
        opp = idx_short if long else idx_long
        cand = opp[(opp >= a) & (opp < b)]
        it = np.flatnonzero((hh >= ent + tp * MS) if long else (ll <= ent - tp * MS))
        io = np.array([cand[0] - a], int) if len(cand) else np.array([], int)
        if len(io) and (not len(it) or io[0] <= it[0]):
            pnl[j] = sgn * (cc[io[0]] - ent) / MS - COST
        elif len(it):
            pnl[j] = tp - COST
        else:
            pnl[j] = sgn * (cc[-1] - ent) / MS - COST
    return pnl, kept


def sim_time(P, w=3, tp=350, mode="clear"):
    """clear: не входить в клиринг 14:00-14:10 и 18:50-19:05 МСК.
       edge: не входить в первые/последние 15 минут часа."""
    base, _ = sim_fixed(P, w, tp, 0)
    ts = pd.DatetimeIndex([P.dt[e["stb"]] for e in P.ev])
    hm = ts.hour * 60 + ts.minute
    if mode == "clear":
        bad = ((hm >= 840) & (hm <= 850)) | ((hm >= 1130) & (hm <= 1145))
    else:
        bad = (ts.minute < 15) | (ts.minute >= 45)
    kept = ~bad
    return np.where(kept, base, 0.0), kept


def main(symbol="CRZ6", entry_mode="causal"):
    P = Paths(symbol, entry_mode)
    base, bkept = sim_fixed(P, 3, 350, 0)
    print(f"=== {symbol} | вход={entry_mode} | событий={P.n} | сессий={len(set(P.sess_arr))} ===")
    print("колонки событий:", P.ev_cols)
    bstep, _ = sim_fixed(P, 3, 350, 0, step_mode=True)
    print(f"СВЕРКА в шагах (как adaptive): {bstep.sum():.0f} ₽ — ожидается 23718")
    print(f"СВЕРКА в ценах (точнее):       {base.sum():.0f} ₽")
    print(f"разница конвенций: {base.sum()-bstep.sum():+.0f} ₽")
    rows = [evaluate(P, "база TP350 win3", base, bkept, base)]
    def add(nm, res):
        pnl, kept = res; rows.append(evaluate(P, nm, pnl, kept, base))
    for w in (1, 2):
        add(f"окно {w} сессии", sim_fixed(P, w, 350, 0))
    add("стоп 425 вкл", sim_fixed(P, 3, 350, 425))
    for X in (2, 5, 10, 20):
        add(f"лимитка чистая X={X}", sim_limit(P, 3, 350, X, 0, "pure"))
    for N in (3, 6, 12):
        for X in (5, 10):
            add(f"лимитка+рынок N={N} X={X}", sim_limit(P, 3, 350, X, N, "hybrid"))
    add("лимитка+отмена N=6 X=5", sim_limit(P, 3, 350, 5, 6, "cancel"))
    add("лимит+рынок N=6 X=5 строг", sim_limit(P, 3, 350, 5, 6, "hybrid", True))
    add("трейлинг 100/80", sim_trail(P, 3, 350, 100, 80))
    add("трейлинг 150/120", sim_trail(P, 3, 350, 150, 120))
    add("≈безубыток 100 (sl425)", sim_be(P, 3, 350, 425, 100))
    # ОТКЛЮЧЕНО: causal_events отдаёт только bar_ts/side, размера заявки нет.
    print("ПРИМЕЧАНИЕ: порог по размеру заявки НЕ проверен — нет поля val")
    add("выход по встречному", sim_opp(P, 3, 350))
    add("не входить в клиринг", sim_time(P, 3, 350, "clear"))
    add("не входить у краёв часа", sim_time(P, 3, 350, "edge"))
    print("\n--- ДОЛЯ ИСПОЛНЕНИЯ ЛИМИТКИ ---")
    for X in (5, 10):
        for N in (3, 6, 12):
            a1, a2, n = limit_fill_stats(P, X, N)
            print(f"  X={X:2d} N={N:2d}: внутри N {a1:4d}/{n} ({100*a1/n:4.1f}%) | за всё окно {a2:4d} ({100*a2/n:4.1f}%)")
    out = pd.DataFrame(rows).sort_values("Δ", ascending=False)
    print("\n" + out.to_string(index=False))
    passed = out[out["ВОРОТА"] == "PASS"]
    print(f"\nПРОШЛИ ВСЕ ВОРОТА: {len(passed)}")
    if len(passed):
        print(passed.to_string(index=False))
        print("-> только эти переносим в последовательный режим")
    else:
        print("-> ни один вариант не подтверждён; в последовательный режим не переносим")
    out.to_csv(f"/home/kalian/moexbot/logs/fizikbot_variants_{symbol}.csv", index=False)
    print("CSV: logs/fizikbot_variants_%s.csv" % symbol)




def limit_fill_stats(P, X=10, N=3, w=3):
    """Сколько событий исполняется внутри N баров и сколько за всё окно."""
    in_n = in_all = 0
    for e in P.ev:
        a, b = e["stb"] + 1, e["en"][w] + 1
        hh, ll = P.h[a:b], P.l[a:b]
        if not len(hh):
            continue
        long = e["dir"] == "long"; sgn = 1 if long else -1
        lim = e["entry"] - sgn * X * MS
        k = min(N, len(hh))
        in_all += bool(len(np.flatnonzero(ll <= lim if long else hh >= lim)))
        in_n += bool(len(np.flatnonzero(ll[:k] <= lim if long else hh[:k] >= lim)))
    return in_n, in_all, P.n


def sim_book(P, cap=4, net=True, tp=350, sl=0, w=3, dirs=None, stbs=None):
    """Книга позиций: не более cap лотов. net=True — встречный сигнал гасит
    один старый лот по FIFO (неттинг ФОРТС), новый лот не открывается.
    dirs/stbs — ДОПОЛНЕНО для тестов сигнала (подмена сторон/времён).
    Без них поведение идентично прежнему."""
    if stbs is None:
        events = [(e["stb"], (dirs[j] if dirs is not None else e["dir"]),
                   e["en"][w], e["sess"]) for j, e in enumerate(P.ev)]
    else:
        events = []
        for j, sb in enumerate(stbs):
            sb = int(sb)
            if sb < 1 or sb >= len(P.c) - 1:
                continue
            k = P.pos[P.sess[sb]]
            en = P.last[P.names[min(k + w, len(P.names) - 1)]]
            if en <= sb:
                continue
            d = dirs[j] if dirs is not None else P.ev[j % P.n]["dir"]
            events.append((sb, d, en, P.sess[sb]))
        events.sort(key=lambda t: t[0])
    lots, trades = [], []
    skipped = [0]

    def close(lot, px, b, reason):
        sgn = 1 if lot["dir"] == "long" else -1
        pnl = sgn * (px - lot["entry"]) / MS - COST
        trades.append({"sess": lot["sess"], "dir": lot["dir"], "entry": lot["entry"],
                       "exit": px, "pnl": pnl, "reason": reason,
                       "entry_dt": str(P.dt[lot["stb"]])[:16], "exit_dt": str(P.dt[b])[:16],
                       "bars": b - lot["stb"]})
        lots.remove(lot)

    def advance(b):
        for lot in lots[:]:
            if b <= lot["stb"]:
                continue
            long = lot["dir"] == "long"; sgn = 1 if long else -1
            tpx = lot["entry"] + sgn * tp * MS
            hit = (P.h[b] >= tpx - EPS) if long else (P.l[b] <= tpx + EPS)
            stop = False
            if sl > 0:
                slx = lot["entry"] - sgn * sl * MS
                stop = (P.l[b] <= slx + EPS) if long else (P.h[b] >= slx - EPS)
            if stop:
                close(lot, lot["entry"] - sgn * sl * MS, b, "stop")
            elif hit:
                close(lot, tpx, b, "take")
            elif b >= lot["en"]:
                close(lot, P.c[b], b, "timeout")

    cursor = -1
    for stb, d, en, ss in events:
        for b in range(cursor + 1, stb):
            advance(b)
        cursor = stb - 1
        px = P.o[stb]
        opp = [l for l in lots if l["dir"] != d]
        if net and opp:
            close(opp[0], px, stb, "net")
        elif len(lots) < cap:
            lots.append({"dir": d, "entry": px, "stb": stb, "en": en, "sess": ss})
        else:
            skipped[0] += 1
    for b in range(cursor + 1, len(P.c)):
        advance(b)
    return trades, skipped[0]


def main_book(symbol="CRZ6", entry_mode="causal", tp=350, w=3):
    P = Paths(symbol, entry_mode)
    print(f"=== КНИГА ПОЗИЦИЙ | {symbol} | вход={entry_mode} | событий={P.n} "
          f"| TP={tp} SL=0 окно={w} издержки={COST} ===")
    big, _ = sim_book(P, 10000, False, tp, 0, w)
    bp = sum(t["pnl"] for t in big)
    print(f"СВЕРКА: ёмкость 10000 без неттинга = {bp:.0f} ₽ (ожидается как перекрытие, 24117 для CRZ6)")
    rows = []
    ref = None
    for cap, net in [(1, True), (2, True), (4, True), (4, False), (8, True), (12, True)]:
        tr, sk = sim_book(P, cap, net, tp, 0, w)
        if not tr:
            continue
        pnl = np.array([t["pnl"] for t in tr]); ss = np.array([t["sess"] for t in tr])
        if ref is None:
            ref = (pnl, ss)
        d, ci, pr = A.boot_vs(pnl, ss, ref[0], ref[1])
        per = pd.Series(pnl).groupby(ss).sum()
        r = {"ёмкость": cap, "неттинг": "да" if net else "нет", "сделок": len(tr),
             "пропущено": sk, "итого": round(pnl.sum(), 0), "сред": round(pnl.mean(), 1),
             "тейков": sum(t["reason"] == "take" for t in tr),
             "по неттингу": sum(t["reason"] == "net" for t in tr),
             "таймаут": sum(t["reason"] == "timeout" for t in tr),
             "сессий+": int((per > 0).sum()), "сессий": len(per),
             "худшая": round(per.min(), 0),
             "Δ к ёмк1": round(d, 0), "CI5": round(ci[0], 0), "CI95": round(ci[1], 0),
             "P(Δ>0)": round(pr, 3)}
        rows.append(r)
    out = pd.DataFrame(rows)
    print("\n" + out.to_string(index=False))
    print("\n--- ПОСЛЕДНИЕ 8 СДЕЛОК ПРИ ЁМКОСТИ 4 С НЕТТИНГОМ ---")
    tr4, _ = sim_book(P, 4, True, tp, 0, w)
    print(pd.DataFrame(tr4).tail(8).to_string(index=False))
    out.to_csv(f"/home/kalian/moexbot/logs/fizikbot_book_{symbol}.csv", index=False)
    print("\nCSV: logs/fizikbot_book_%s.csv" % symbol)


def main_signal_test(symbol="CRZ6", cap=4, B=200, tp=350, w=3, seed=7):
    """Есть ли в сигнале направленная информация? Против нуля / перемешивание /
    случайные времена / переворот. Порог: реальный результат должен быть выше
    95-го перцентиля перемешанных, иначе сигнал не отличим от шума."""
    P = Paths(symbol)
    rng = np.random.default_rng(seed)
    dirs0 = np.array([e["dir"] for e in P.ev])
    print(f"=== ТЕСТ СИГНАЛА | {symbol} | ёмкость={cap} неттинг=да TP={tp} "
          f"| событий={P.n} баров={len(P.c)} сессий={len(P.names)} ===")
    real, _ = sim_book(P, cap, True, tp, 0, w)
    rp = np.array([t["pnl"] for t in real]); rs = np.array([t["sess"] for t in real])
    print(f"РЕАЛЬНО: сделок {len(rp)} | итого {rp.sum():.0f} ₽ | среднее {rp.mean():.2f} ₽")
    per = pd.Series(rp).groupby(rs).sum().to_numpy()
    bs = per[rng.integers(0, len(per), size=(4000, len(per)))].sum(axis=1)
    print(f"A. ПРОТИВ НУЛЯ: CI90 [{np.percentile(bs,5):.0f}; {np.percentile(bs,95):.0f}] "
          f"| P(>0)={(bs>0).mean():.3f}")
    flip = np.where(dirs0 == "long", "short", "long")
    tf, _ = sim_book(P, cap, True, tp, 0, w, dirs=flip)
    fp = sum(t["pnl"] for t in tf)
    print(f"D. ПЕРЕВОРОТ СТОРОН: сделок {len(tf)} | итого {fp:.0f} ₽")
    sh, rt = [], []
    for b in range(B):
        t, _ = sim_book(P, cap, True, tp, 0, w, dirs=rng.permutation(dirs0))
        sh.append(sum(x["pnl"] for x in t))
        sb = np.sort(rng.integers(1, len(P.c) - 1, size=P.n))
        t2, _ = sim_book(P, cap, True, tp, 0, w,
                         dirs=rng.choice(["long", "short"], size=P.n), stbs=sb)
        rt.append(sum(x["pnl"] for x in t2))
    sh = np.array(sh); rt = np.array(rt)
    print(f"B. ПЕРЕМЕШАННЫЕ СТОРОНЫ ({B} прогонов): медиана {np.median(sh):.0f} ₽ "
          f"| CI90 [{np.percentile(sh,5):.0f}; {np.percentile(sh,95):.0f}] "
          f"| доля >= реального {(sh>=rp.sum()).mean():.3f}")
    print(f"C. СЛУЧАЙНЫЕ ВРЕМЕНА ({B} прогонов): медиана {np.median(rt):.0f} ₽ "
          f"| CI90 [{np.percentile(rt,5):.0f}; {np.percentile(rt,95):.0f}] "
          f"| доля >= реального {(rt>=rp.sum()).mean():.3f}")
    ok_b = (sh >= rp.sum()).mean() < 0.05
    ok_c = (rt >= rp.sum()).mean() < 0.05
    print(f"\nСТОРОНА несёт информацию: {ok_b} | ВРЕМЯ несёт информацию: {ok_c}")
    print("ВЫВОД:", "сигнал отличим от шума" if (ok_b or ok_c) else
          "сигнал НЕ отличим от шума — улучшать нечего")


def main_robust(symbol="CRZ6", cap=4, tp=350, w=3, seed=7):
    """Устойчивость: стороны, бета, половины выборки, проскальзывание, издержки."""
    P = Paths(symbol)
    tr, _ = sim_book(P, cap, True, tp, 0, w)
    df = pd.DataFrame(tr)
    rng = np.random.default_rng(seed)
    print(f"=== УСТОЙЧИВОСТЬ | {symbol} | ёмкость={cap} неттинг=да ===")
    nl = int((df.dir == "long").sum()); ns = int((df.dir == "short").sum())
    print(f"сделок {len(df)} | лонгов {nl} | шортов {ns}")
    sgn = np.where(df.dir == "long", 1, -1)
    print(f"净 экспозиция (сумма знак×баров): {int((sgn*df.bars).sum())} "
          f"| медиана удержания {int(df.bars.median())} баров")
    a = P.ev[0]["stb"]; b = P.ev[-1]["en"][w]
    bh = (P.c[b] - P.o[a]) / MS - COST
    print(f"КУПИЛ-И-ДЕРЖИ за тот же период: {bh:.0f} ₽ | стратегия {df.pnl.sum():.0f} ₽")
    for nm, sub in (("train до 01.10", df[df.sess < SPLIT]),
                    ("test после 01.10", df[df.sess >= SPLIT])):
        if not len(sub):
            continue
        per = sub.groupby("sess").pnl.sum().to_numpy()
        bs = per[rng.integers(0, len(per), size=(4000, len(per)))].sum(axis=1)
        print(f"{nm:18s} сделок {len(sub):4d} | итог {sub.pnl.sum():8.0f} ₽ "
              f"| CI90 [{np.percentile(bs,5):7.0f}; {np.percentile(bs,95):7.0f}] "
              f"| P(>0)={(bs>0).mean():.3f}")
    print("--- чувствительность к проскальзыванию (шагов на сделку) ---")
    for sl in (0, 2, 5, 10, 15):
        print(f"  slip {sl:2d}: итог {df.pnl.sum()-sl*len(df):8.0f} ₽ "
              f"| среднее {(df.pnl.sum()-sl*len(df))/len(df):6.2f}")
    print(f"реальные издержки 4.58 вместо 3: {df.pnl.sum()-1.58*len(df):.0f} ₽")


def main_why(symbol="CRZ6", cap=4, tp=350, w=3, B=100, seed=7):
    """Почему во второй половине мало: амплитуда, удержание, частота сигналов,
    и отдельно — сохранилась ли направленная точность внутри test."""
    P = Paths(symbol)
    rng = np.random.default_rng(seed)
    tr, _ = sim_book(P, cap, True, tp, 0, w)
    df = pd.DataFrame(tr); df["gross"] = df.pnl + COST
    m = P.m
    bar_rng = (m.high - m.low) / MS
    g = m.groupby("sess").agg(hi=("high", "max"), lo=("low", "min"))
    sess_rng = (g.hi - g.lo) / MS
    evs = pd.Series([e["sess"] for e in P.ev]).value_counts()
    print(f"=== ПОЧЕМУ | {symbol} | ёмкость={cap} неттинг=да ===")
    print(f"{'половина':16s}{'сделок':>7s}{'валово':>9s}{'вал/сд':>8s}{'комисс':>8s}"
          f"{'остаток':>9s}{'баров мед':>10s}{'ATR мед':>8s}{'размах мед':>11s}{'сигн/сесс':>10s}")
    for nm, sel in (("train до 01.10", True), ("test после", False)):
        sub = df[df.sess < SPLIT] if sel else df[df.sess >= SPLIT]
        if not len(sub):
            continue
        ss = sub.sess.unique()
        br = bar_rng[m.sess < SPLIT] if sel else bar_rng[m.sess >= SPLIT]
        sr = sess_rng[sess_rng.index < SPLIT] if sel else sess_rng[sess_rng.index >= SPLIT]
        ev = evs[evs.index < SPLIT] if sel else evs[evs.index >= SPLIT]
        comm = 4.58 * len(sub)
        print(f"{nm:16s}{len(sub):7d}{sub.gross.sum():9.0f}{sub.gross.mean():8.2f}"
              f"{comm:8.0f}{sub.gross.sum()-comm:9.0f}{sub.bars.median():10.0f}"
              f"{br.median():8.1f}{sr.median():11.1f}{ev.mean():10.1f}")
    real_test = df[df.sess >= SPLIT].pnl.sum()
    null = []
    for b in range(B):
        t, _ = sim_book(P, cap, True, tp, 0, w,
                        dirs=rng.permutation(np.array([e["dir"] for e in P.ev])))
        null.append(sum(x["pnl"] for x in t if x["sess"] >= SPLIT))
    null = np.array(null)
    print(f"\nТЕСТ ТОЛЬКО ВНУТРИ test: реально {real_test:.0f} ₽ | перемешанных {B} прогонов")
    print(f"  медиана {np.median(null):.0f} ₽ | CI90 [{np.percentile(null,5):.0f}; "
          f"{np.percentile(null,95):.0f}] | доля >= реального {(null>=real_test).mean():.3f}")
    print("  направленная точность в боковике:",
          "сохранилась" if (null >= real_test).mean() < 0.05 else "НЕ отличима от шума")


def main_modes(symbol="CRZ6", tp=350, w=3):
    """Какой режим выживает в боковике: быстрый неттинг или удержание до тейка."""
    P = Paths(symbol)
    cfg = [(1, False, "старый последов."), (1, True, "неттинг ёмк1"),
           (2, True, "неттинг ёмк2"), (4, True, "неттинг ёмк4"),
           (4, False, "ёмк4 без неттинга")]
    print(f"=== РЕЖИМЫ ПО ПОЛОВИНАМ | {symbol} | TP={tp} окно={w} издержки 4.58 ===")
    print(f"{'режим':20s}{'период':10s}{'сделок':>7s}{'вал/сд':>8s}{'комисс':>8s}"
          f"{'остаток':>9s}{'на сделку':>10s}{'баров мед':>10s}{'тейков':>7s}")
    for cap, net, nm in cfg:
        tr, _ = sim_book(P, cap, net, tp, 0, w)
        if not tr:
            continue
        df = pd.DataFrame(tr); df["gross"] = df.pnl + COST
        full_comm = 4.58 * len(df)
        print(f"{nm:20s}{'ВСЁ':10s}{len(df):7d}{df.gross.mean():8.2f}{full_comm:8.0f}"
              f"{df.gross.sum()-full_comm:9.0f}{(df.gross.sum()-full_comm)/len(df):10.2f}"
              f"{df.bars.median():10.0f}{int((df.reason=='take').sum()):7d}")
        for lbl, sel in (("train", True), ("test", False)):
            sub = df[df.sess < SPLIT] if sel else df[df.sess >= SPLIT]
            if not len(sub):
                continue
            c = 4.58 * len(sub)
            print(f"{'':20s}{lbl:10s}{len(sub):7d}{sub.gross.mean():8.2f}{c:8.0f}"
                  f"{sub.gross.sum()-c:9.0f}{(sub.gross.sum()-c)/len(sub):10.2f}"
                  f"{sub.bars.median():10.0f}{int((sub.reason=='take').sum()):7d}")


if __name__ == "__main__":
    import sys
    main(sys.argv[1] if len(sys.argv) > 1 else "CRZ6")
