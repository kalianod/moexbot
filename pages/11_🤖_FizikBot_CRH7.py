import sqlite3, time
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pandas as pd
import streamlit as st
import fizikbot_config as C, fizikbot_state as S, fizikbot_net as N, fizikbot_emergency as X

st.markdown("""<style>
.stApp{background:radial-gradient(1200px 600px at 12% -8%,#16204a 0%,transparent 60%),
 radial-gradient(900px 500px at 92% 4%,#2a1030 0%,transparent 55%),linear-gradient(180deg,#0b1020,#080c18)}
section[data-testid="stSidebar"]{background:#0d1326;border-right:1px solid #22305c}
*::-webkit-scrollbar{width:10px;height:10px}
*::-webkit-scrollbar-track{background:#0d1326}
*::-webkit-scrollbar-thumb{background:linear-gradient(180deg,#00d68f,#22d3ee);border-radius:8px}
*::-webkit-scrollbar-thumb:hover{background:#ffb020}
.fz-hero{padding:22px 26px;border-radius:20px;background:linear-gradient(120deg,#101a3d,#1b1038 55%,#0d2a2a);
 border:1px solid #2b3a6b;box-shadow:0 0 44px rgba(0,214,143,.14);margin-bottom:16px}
.fz-title{font-size:30px;font-weight:800;background:linear-gradient(92deg,#00d68f,#22d3ee 45%,#ffb020);
 -webkit-background-clip:text;color:transparent}
.fz-sub{color:#8b95b5;font-size:13px;margin-top:6px}
.fz-badge{display:inline-block;padding:5px 13px;border-radius:999px;font-size:12px;font-weight:700;margin-right:8px}
.b-dry{background:rgba(34,211,238,.14);color:#22d3ee;border:1px solid #22d3ee}
.b-live{background:rgba(255,59,92,.16);color:#ff3b5c;border:1px solid #ff3b5c}
.b-ok{background:rgba(0,214,143,.14);color:#00d68f;border:1px solid #00d68f}
.b-bad{background:rgba(255,176,32,.14);color:#ffb020;border:1px solid #ffb020}
.fz-card{background:linear-gradient(160deg,#111a38,#0c1226);border:1px solid #26335f;border-radius:16px;padding:16px 18px}
.fz-k{color:#8b95b5;font-size:11px;text-transform:uppercase;letter-spacing:1.1px}
.fz-v{font-size:26px;font-weight:800;color:#e8ecf8;margin-top:4px}
.fz-long{color:#00d68f}.fz-short{color:#ff3b5c}.fz-gold{color:#ffb020}.fz-cyan{color:#22d3ee}
.fz-danger{background:linear-gradient(120deg,#2a0d18,#3a1020);border:1px solid #ff3b5c;border-radius:18px;padding:18px 20px}
.fz-bar{height:12px;border-radius:8px;background:#182246;overflow:hidden}
.fz-fill{height:100%;border-radius:8px}
.stButton>button{border-radius:12px;border:1px solid #2b3a6b;background:#131c3c;color:#e8ecf8;font-weight:600}
.stButton>button:hover{border-color:#00d68f;color:#00d68f}
div[data-testid="stMetricValue"]{color:#e8ecf8}
</style>""", unsafe_allow_html=True)

def q(sql):
    if not Path(C.DB_FILE).exists(): return pd.DataFrame()
    con = sqlite3.connect("file:%s?mode=ro" % C.DB_FILE, uri=True)
    try: return pd.read_sql_query(sql, con)
    except Exception: return pd.DataFrame()
    finally: con.close()

s = S.load(); br = N.breaker(); hb = s.get("heartbeat"); age = None
if hb:
    try: age = (datetime.now(timezone.utc) - datetime.fromisoformat(hb)).total_seconds()
    except Exception: pass
alive = age is not None and age < 180
mode = s.get("mode", "DRY"); positions = s.get("positions", [])
tr = q("SELECT * FROM trades ORDER BY id DESC")
jn = q("SELECT ts,kind,msg FROM journal ORDER BY id DESC LIMIT 300")
net = float(tr["net"].sum()) if not tr.empty else 0.0

st.markdown(f"""<div class="fz-hero">
<div class="fz-title">FizikBot · CRH7 · контрариан к юрлицам</div>
<div class="fz-sub">CNY/RUB · шаг {C.PRICE_STEP} · тик {C.TICK_VALUE_RUB:.0f} ₽ · 1 контракт · экспирация {C.EXPIRY}</div>
<div style="margin-top:12px">
<span class="fz-badge {'b-dry' if mode=='DRY' else 'b-live'}">{'DRY RUN' if mode=='DRY' else 'РЕАЛЬНЫЕ ДЕНЬГИ'}</span>
<span class="fz-badge {'b-ok' if alive else 'b-bad'}">{'● ЖИВ' if alive else '● НЕТ СИГНАЛА'}</span>
<span class="fz-badge {'b-bad' if S.kill_active() else 'b-ok'}">{'KILL ВКЛ' if S.kill_active() else 'KILL выкл'}</span>
<span class="fz-badge b-dry">сессия {s.get('session','—')}</span></div></div>""", unsafe_allow_html=True)

st.markdown('<div class="fz-danger"><b style="color:#ff3b5c;font-size:17px">⛔ АВАРИЙНАЯ ОСТАНОВКА</b>'
            '<div style="color:#c9d2ea;font-size:13px;margin-top:6px">Ставит kill-флаг и закрывает позицию бота. '
            'В LIVE дополнительно закрывает <b>реальные позиции у брокера</b> и проверяет результат.</div></div>',
            unsafe_allow_html=True)
c1, c2, c3 = st.columns([2, 1, 1])
with c1: conf = st.text_input("Для подтверждения введите CRH7", key="fz_conf", placeholder="CRH7")
with c2:
    st.write(""); st.write("")
    if st.button("⛔ ОСТАНОВИТЬ И ЗАКРЫТЬ", use_container_width=True, disabled=(conf != "CRH7")):
        st.session_state["fz_res"] = X.close_all("dashboard"); st.rerun()
with c3:
    st.write(""); st.write("")
    if st.button("Снять kill", use_container_width=True): X.disarm(); st.rerun()
if st.session_state.get("fz_res"): st.json(st.session_state["fz_res"])

vals = [("Последняя цена", f"{s.get('last_price',0):.3f}", "fz-cyan"), ("Сделок", str(len(tr)), ""),
        ("Открыто позиций", str(len(positions)), "fz-gold"),
        ("Итог net", f"{net:+.1f} ₽", "fz-long" if net >= 0 else "fz-short"),
        ("Убыток за день", f"{s.get('daily_loss_rub',0):.1f} ₽", "fz-gold"),
        ("Бар", str(s.get("last_bar","—"))[11:16], "")]
for col, (kk, vv, cls) in zip(st.columns(5), vals):
    col.markdown(f'<div class="fz-card"><div class="fz-k">{kk}</div><div class="fz-v {cls}">{vv}</div></div>',
                 unsafe_allow_html=True)

st.write("")
left, right = st.columns([1.25, 1])
with left:
    st.markdown("#### Позиции (%d открыто)" % len(positions))
    if positions:
        rows = []
        for pos in positions:
            d = pos["dir"]; px = s.get("last_price", pos["entry"])
            ticks = (px - pos["entry"]) / C.PRICE_STEP * (1 if d == "long" else -1)
            pnl = ticks * C.TICK_VALUE_RUB - 4.58
            pct = max(0.0, min(1.0, (ticks + C.SL_STEPS) / (C.TP_STEPS + C.SL_STEPS)))
            col = "#00d68f" if ticks >= 0 else "#ff3b5c"
            rows.append((d, pos["entry"], px, pnl, ticks, pct, pos["sl"], pos["tp"], pos.get("bars_held", 0),
                         pos.get("mfe", 0), pos.get("mae", 0), pos["entry_bar"][11:16], pos["sess"]))
        total_pnl = sum(r[3] for r in rows)
        tcol = "#00d68f" if total_pnl >= 0 else "#ff3b5c"
        html = '<div class="fz-card"><div class="fz-k">Совокупный плавающий результат</div>'
        html += '<div class="fz-v" style="color:%s">%+.1f ₽</div>' % (tcol, total_pnl)
        for r in rows:
            d, en, px, pnl, ticks, pct, sl, tp, bh, mfe, mae, eb, ss = r
            ccol = "#00d68f" if pnl >= 0 else "#ff3b5c"
            html += ('<div style="margin-top:14px;padding:12px 14px;border-radius:12px;background:#0d1430;'
                     'border:1px solid #26335f">')
            html += ('<div style="display:flex;justify-content:space-between;color:#c9d2ea;font-size:13px">'
                     '<b class="%s">%s</b><span>%s → %s</span></div>'
                     % ("fz-long" if d == "long" else "fz-short", d.upper(), f"{en:.3f}", f"{px:.3f}"))
            html += ('<div class="fz-bar" style="margin-top:8px"><div class="fz-fill" style="width:%.1f%%;'
                     'background:linear-gradient(90deg,#ff3b5c,#ffb020 50%%,#00d68f)"></div></div>' % (pct*100))
            html += ('<div style="display:flex;justify-content:space-between;color:#8b95b5;font-size:12px;'
                     'margin-top:6px"><span>PnL <b style="color:%s">%+.1f ₽</b> (%+.0f шагов)</span>'
                     '<span>SL %.3f · TP %.3f</span></div>' % (ccol, pnl, ticks, sl, tp))
            html += ('<div style="color:#8b95b5;font-size:11px;margin-top:4px">Баров %d · MFE %.0f · MAE %.0f'
                     ' · вход %s · сессия %s</div></div>' % (bh, mfe, mae, eb, ss))
        html += '</div>'
        st.markdown(html, unsafe_allow_html=True)
    else:
        st.markdown('<div class="fz-card"><div class="fz-k">Состояние</div><div class="fz-v fz-cyan">Позиции нет</div>'
                    '<div style="color:#8b95b5;margin-top:8px">Ждём событие юрлиц на закрытии бара</div></div>',
                    unsafe_allow_html=True)
with right:
    st.markdown("#### Брокер и риск")
    okb = br.get("fails", 0) == 0; wait = max(0, int(br.get("open_until", 0) - time.time()))
    st.markdown(f"""<div class="fz-card"><div class="fz-k">Circuit breaker</div>
<div class="fz-v {'fz-long' if okb else 'fz-short'}">{'ЗАМКНУТ · ОК' if okb else 'РАЗМКНУТ'}</div>
<div style="color:#8b95b5;font-size:12px;margin-top:8px">Сбоев: {br.get('fails',0)} · пауза {wait} с</div>
<div style="color:#c9d2ea;font-size:12px;margin-top:6px">{(br.get('last_error') or '—')[:110]}</div>
<hr style="border-color:#26335f">
<div style="color:#c9d2ea;font-size:13px">ГО long <b>{C.GO_LONG_RUB:.2f} ₽</b> · порог
 <b>{C.GO_LONG_RUB*C.LIMIT_SAFETY_MULT:.2f} ₽</b><br>Издержки круга <b>4.58 ₽</b> · тейк {C.TP_STEPS} ·
 стоп {C.SL_STEPS} · окно {C.HOLD_SESSIONS} сессии</div></div>""", unsafe_allow_html=True)

st.write("")
t1, t2, t3 = st.tabs(["📈 Эквити", "📒 Сделки", "🛰 Журнал"])
with t1:
    if not tr.empty:
        e = tr.sort_values("id").copy(); e["cum"] = e["net"].cumsum(); e["n"] = range(1, len(e) + 1)
        st.area_chart(e.set_index("n")[["cum"]], height=260)
        cc = st.columns(4)
        cc[0].metric("Сделок", len(tr)); cc[1].metric("Прибыльных", int((tr["net"] > 0).sum()))
        cc[2].metric("Убыточных", int((tr["net"] <= 0).sum())); cc[3].metric("Средняя", f"{tr['net'].mean():+.1f} ₽")
        st.bar_chart(tr["reason"].value_counts(), height=180)
    else: st.info("Сделок ещё не было — эквити появится после первого выхода.")
with t2:
    if not tr.empty:
        v = tr[["closed_at","dir","entry","exit","gross","costs","net","reason","mode"]].copy()
        v.columns = ["Закрыта","Напр.","Вход","Выход","Валовый","Издержки","Итог ₽","Причина","Режим"]
        f = st.multiselect("Причина выхода", sorted(tr["reason"].unique()), default=sorted(tr["reason"].unique()))
        st.dataframe(v[v["Причина"].isin(f)], use_container_width=True, hide_index=True)
        st.download_button("Скачать CSV", tr.to_csv(index=False).encode("utf-8"), "fizikbot_trades.csv")
    else: st.info("Журнал сделок пуст.")
with t3:
    if not jn.empty:
        kinds = st.multiselect("Тип", sorted(jn["kind"].unique()), default=sorted(jn["kind"].unique()))
        st.dataframe(jn[jn["kind"].isin(kinds)], use_container_width=True, hide_index=True)
    else: st.info("Журнал пуст.")

st.write("")
b1, b2 = st.columns(2)
with b1:
    if st.button("🔄 Обновить", use_container_width=True): st.rerun()
with b2: auto = st.checkbox("Автообновление 20 с", value=False)
with st.expander("Хвост лога"):
    p = Path(C.LOG_FILE)
    if p.exists(): st.code("\n".join(p.read_text(encoding="utf-8", errors="replace").splitlines()[-40:]), language="log")
    else: st.caption("Лог ещё не создан.")
if auto: time.sleep(20); st.rerun()
