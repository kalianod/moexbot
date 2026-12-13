#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Отчёт по ручной сессии реплея: эквити/просадка, срезы, контрфактуалы (+12/24/48ч,
внутри дня, правила управления), аудит нарушений, гипотеза принципа входа/выхода. Только чтение БД."""
import json, sqlite3, bisect
from pathlib import Path
import pandas as pd, numpy as np

ROOT = Path(__file__).resolve().parent
COST = 9.7
t = pd.read_csv(ROOT / 'replay_user_trades.csv', parse_dates=['entry', 'exit'])
con = sqlite3.connect(ROOT / 'futoi.db')
b = pd.read_sql_query("SELECT begin,close FROM candles_cache WHERE symbol='SiZ6' AND period='5min' "
    "AND begin>='2026-09-01' ORDER BY begin", con)
wf = pd.read_sql_query("SELECT bar_ts,side FROM trubin_whale_flow WHERE symbol='SiZ6' AND flag=1 "
    "AND tradedate>='2026-09-01'", con)
dl = pd.read_sql_query("SELECT tradedate,crowd_long,crowd_short FROM trubin_daily WHERE symbol='SiZ6' "
    "AND tradedate>='2026-09-01'", con)
con.close()
TS = b.begin.tolist(); CL = b.close.to_numpy(); DAY = b.begin.str[:10].tolist()
idx = {s: i for i, s in enumerate(TS)}
last_of_day = {}
for i, d in enumerate(DAY): last_of_day[d] = i
def px_after(ts):
    i = bisect.bisect_left(TS, ts.strftime('%Y-%m-%d %H:%M:%S'))
    i = min(i, len(TS) - 1)
    return float(CL[i]), TS[i]
marks_by_i = {}
for r in wf.itertuples(index=False):
    i = idx.get(r.bar_ts)
    if i is not None: marks_by_i.setdefault(i, []).append(r.side)
crowd = {r.tradedate: ('long' if r.crowd_long else 'short') for r in dl.itertuples(index=False) if r.crowd_long or r.crowd_short}
t = t.sort_values('entry').reset_index(drop=True)
t['dir'] = np.where(t.side == 'LONG', 1, -1)
t['hold_h'] = (t.exit - t.entry).dt.total_seconds() / 3600
t['ei'] = t.entry.map(lambda x: idx.get(x.strftime('%Y-%m-%d %H:%M:%S'), 0))
t['xi'] = t.exit.map(lambda x: idx.get(x.strftime('%Y-%m-%d %H:%M:%S'), len(TS) - 1))
t['ladder'] = t.duplicated(subset=['exit', 'side'], keep=False) & ~t.duplicated(subset=['exit', 'side'], keep='first')
t['postloss'] = (t.pnl_rub.shift(1) < 0).fillna(False)
t['overnight'] = t.exit.dt.date > t.entry.dt.date
t['samebar'] = t.hold_h == 0
t['badhour'] = t.entry.dt.hour.isin([7, 13, 15, 20])
t['viol'] = t.ladder | t.postloss | t.overnight | t.samebar | t.badhour
def look(i, sides, win):
    for d in range(0, win + 1):
        j = i - d
        if j < 0: break
        if any(s in sides for s in marks_by_i.get(j, [])): return d
    return None
t['entry_sig'] = [look(int(i), ('long', 'yur_long') if d > 0 else ('short', 'yur_short'), 12) for i, d in zip(t.ei, t.dir)]
t['exit_sig'] = [look(int(i), ('short', 'yur_short') if d > 0 else ('long', 'yur_long'), 6) for i, d in zip(t.xi, t.dir)]
t['crowd_ctx'] = [crowd.get(d) for d in t.entry.dt.strftime('%Y-%m-%d')]
t['contra_crowd'] = [((c == 'long' and d < 0) or (c == 'short' and d > 0)) if c else None for c, d in zip(t.crowd_ctx, t.dir)]
SC = {}
SC['actual'] = t.pnl_rub.to_numpy()
for name, hrs in (('p12', 12), ('p24', 24), ('p48', 48)):
    vals = []
    for r in t.itertuples(index=False):
        px, _ = px_after(r.exit + pd.Timedelta(hours=hrs))
        vals.append(r.dir * (px - r.entry_px) - COST)
    SC[name] = np.array(vals)
eod = []
for r in t.itertuples(index=False):
    j = max(int(r.ei), last_of_day.get(r.entry.strftime('%Y-%m-%d'), int(r.ei)))
    eod.append(r.dir * (float(CL[j]) - r.entry_px) - COST)
SC['eod'] = np.array(eod)
rules = []; prev = None
for r in t.itertuples(index=False):
    if r.badhour or r.samebar or r.ladder or (prev is not None and prev < 0):
        rules.append(0.0); continue
    j = min(int(r.xi), last_of_day.get(r.entry.strftime('%Y-%m-%d'), int(r.xi)))
    p = r.dir * (float(CL[j]) - r.entry_px) - COST
    rules.append(p); prev = p
SC['rules'] = np.array(rules)
def agg(vals, mask=None):
    v = vals if mask is None else vals[mask]
    v = v[v != 0] if mask is None else v
    if len(v) == 0: return dict(n=0, net=0, wr=0, pf=0, avg=0, dd=0)
    v = np.asarray(v, float)
    w = v[v > 0]; l = v[v <= 0]
    eq = np.cumsum(v); dd = float((np.maximum.accumulate(eq) - eq).max())
    return dict(n=int(len(v)), net=round(float(v.sum()), 1), wr=round(100 * float((v > 0).mean()), 1),
                pf=round(float(w.sum() / abs(l.sum())), 2) if l.sum() else 99.0,
                avg=round(float(v.mean()), 1), dd=round(dd, 1))
months = sorted(str(m) for m in t.entry.dt.strftime('%Y-%m').unique())
AGG, EQ, MO = {}, {}, {}
for name, vals in SC.items():
    AGG[name] = agg(vals)
    order = np.argsort(t.exit.to_numpy()) if name in ('actual', 'eod', 'rules') else np.argsort(
        (t.exit + pd.Timedelta(hours={'p12': 12, 'p24': 24, 'p48': 48}[name])).to_numpy())
    cum = np.cumsum(vals[order])
    EQ[name] = [[TS[int(t.xi.to_numpy()[order[k]])], round(float(cum[k]), 1)] for k in range(len(order))]
    MO[name] = {m: round(float(vals[(t.entry.dt.strftime('%Y-%m') == m).to_numpy()].sum()), 1) for m in months}
HOURS = sorted(int(h) for h in t.entry.dt.hour.unique())
HR = {m: {int(h): round(float(t.pnl_rub.to_numpy()[(t.entry.dt.strftime('%Y-%m') == m).to_numpy() & (t.entry.dt.hour == h).to_numpy()].sum()), 1) for h in HOURS} for m in months}
trades = []
for k, r in enumerate(t.itertuples(index=False)):
    trades.append(dict(entry=str(r.entry), exit=str(r.exit), side=r.side, epx=float(r.entry_px), xpx=float(r.exit_px),
        hold=round(float(r.hold_h), 2), pnl={n: round(float(SC[n][k]), 1) for n in SC},
        ladder=bool(r.ladder), postloss=bool(r.postloss), overnight=bool(r.overnight), samebar=bool(r.samebar),
        badhour=bool(r.badhour), viol=bool(r.viol), entry_sig=(None if r.entry_sig is None or pd.isna(r.entry_sig) else int(r.entry_sig)),
        exit_sig=(None if r.exit_sig is None or pd.isna(r.exit_sig) else int(r.exit_sig)),
        crowd=r.crowd_ctx, contra=(None if r.contra_crowd is None or pd.isna(r.contra_crowd) else bool(r.contra_crowd))))
INF = dict(entry_hit=round(100 * float(t.entry_sig.notna().mean()), 1),
           entry_med=float(t.entry_sig.dropna().median()) if t.entry_sig.notna().any() else None,
           exit_hit=round(100 * float(t.exit_sig.notna().mean()), 1),
           contra=round(100 * float(pd.Series([c for c in t.contra_crowd if c is not None and not pd.isna(c)]).mean()), 1),
           hold_med=round(float(t.hold_h.median()), 1),
           top_hours={int(k): float(v) for k, v in t.groupby(t.entry.dt.hour).pnl_rub.sum().sort_values(ascending=False).head(3).to_dict().items()})
DATA = dict(trades=trades, agg=AGG, eq=EQ, mo=MO, months=months, hours=HOURS, hr=HR, inf=INF, cost=COST)
TPL = r'''<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Отчёт сессии реплея · SiZ6</title>
<script src="https://cdn.plot.ly/plotly-2.32.0.min.js"></script>
<style>
:root{--ink:#070b12;--sf:#0d1522;--ov:#121c2d;--ln:#20304a;--tx:#e8f0fb;--dim:#8fa3bd;
--bull:#00e5a0;--bear:#ff3b5c;--amber:#ffb020;--otc:#22d3ee;--mag:#ff4fd8;--blue:#4f8cff;--vio:#9d7bff}
html{background:var(--ink);color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;padding-top:56px;background:
 radial-gradient(1100px 520px at 88% -12%,rgba(255,176,32,.10),transparent 60%),
 radial-gradient(900px 480px at -12% 34%,rgba(0,229,160,.07),transparent 60%),
 radial-gradient(700px 400px at 50% 110%,rgba(255,79,216,.06),transparent 60%),var(--ink);
 color:var(--tx);font:15px/1.55 Inter,system-ui,sans-serif}
::-webkit-scrollbar{width:10px;height:10px}
::-webkit-scrollbar-track{background:var(--sf)}
::-webkit-scrollbar-thumb{background:linear-gradient(180deg,var(--amber),var(--bear));border-radius:8px;border:2px solid var(--sf)}
::-webkit-scrollbar-thumb:hover{background:linear-gradient(180deg,var(--bull),var(--otc))}
.appnav{position:fixed;top:0;left:0;right:0;height:56px;z-index:80;display:flex;align-items:center;gap:6px;
 padding:0 14px;background:color-mix(in srgb,var(--sf) 90%,transparent);backdrop-filter:blur(14px);
 border-bottom:1px solid var(--ln);overflow-x:auto;white-space:nowrap}
.appnav .brand{font-weight:900;margin-right:8px}
.appnav .appitem{font:600 12px/1 Inter,sans-serif;color:var(--dim);padding:7px 9px;border-radius:8px}
.appnav .appitem.on{color:#04070e;background:linear-gradient(120deg,var(--amber),var(--bear));font-weight:800}
.appnav a{font:700 12.5px/1 Inter,sans-serif;color:var(--tx);text-decoration:none;padding:8px 11px;border-radius:8px;border:1px solid var(--ln);background:var(--ov)}
.appnav a:hover{border-color:var(--amber)}
.appnav .sp{flex:1}
#eqsec,#slicesec,#tradesec,#principlesec,#nextsec{scroll-margin-top:70px}
header{padding:20px 22px 6px}
header .k{font:800 11px/1 Inter,sans-serif;letter-spacing:.18em;color:var(--amber);text-transform:uppercase}
header h1{margin:8px 0 4px;font-size:clamp(22px,3vw,36px);font-weight:900;letter-spacing:-.7px}
header p{margin:0;color:var(--dim);max-width:980px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;padding:14px 22px}
.kpi{background:linear-gradient(180deg,var(--sf),var(--ov));border:1px solid var(--ln);border-radius:14px;padding:12px 14px}
.kpi .l{font:700 11px/1 Inter,sans-serif;letter-spacing:.12em;text-transform:uppercase;color:var(--dim)}
.kpi .v{font:900 24px/1.2 Inter,sans-serif;font-variant-numeric:tabular-nums;margin-top:6px}
.kpi .s{font:600 11.5px/1.4 Inter,sans-serif;color:var(--dim);margin-top:4px}
.pos{color:var(--bull)}.neg{color:var(--bear)}.amb{color:var(--amber)}
.wrap{display:grid;grid-template-columns:320px 1fr;gap:14px;padding:0 22px 14px}
.card{background:linear-gradient(180deg,var(--sf),var(--ov));border:1px solid var(--ln);border-radius:16px;overflow:hidden}
.p{padding:14px;position:sticky;top:70px;max-height:calc(100vh - 90px);overflow-y:auto}
.g{margin-bottom:14px;padding-bottom:12px;border-bottom:1px dashed var(--ln)}
.g h3{margin:0 0 8px;font:800 11px/1 Inter,sans-serif;letter-spacing:.14em;text-transform:uppercase;color:var(--dim)}
.c{margin:8px 0}
.c label{display:flex;justify-content:space-between;font:600 12px/1.3 Inter,sans-serif;margin-bottom:4px}
.c label b{color:var(--amber);font-variant-numeric:tabular-nums}
input[type=range]{width:100%;accent-color:var(--amber);height:22px}
select,input[type=search]{width:100%;font:600 12px Inter,sans-serif;color:var(--tx);background:var(--sf);border:1px solid var(--ln);border-radius:9px;padding:7px 8px;color-scheme:dark}
.row{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.tg{display:flex;align-items:center;gap:8px;font:600 12px Inter,sans-serif;margin:6px 0;cursor:pointer}
.tg input{accent-color:var(--bull);width:16px;height:16px}
button{font:800 12px Inter,sans-serif;color:#04070e;background:linear-gradient(120deg,var(--amber),var(--bear));border:0;border-radius:9px;padding:9px 12px;cursor:pointer;margin:3px 3px 0 0}
button.ghost{background:var(--ov);color:var(--tx);border:1px solid var(--ln)}
button:hover{filter:brightness(1.12)}
.chips{display:flex;flex-wrap:wrap;gap:8px;padding:10px 14px}
.chip{font:700 12px Inter,sans-serif;padding:6px 10px;border-radius:999px;border:1px solid var(--ln);background:var(--ov)}
.chip b{color:var(--amber)}
#eq{height:420px}#mo{height:250px}#sc{height:340px}#hr{height:250px}
h2{margin:22px 22px 8px;font-size:19px;font-weight:900}
h2 span{color:var(--dim);font-weight:600;font-size:13px}
.twrap{margin:0 22px 18px;max-height:420px;overflow:auto;border:1px solid var(--ln);border-radius:14px}
table{width:100%;border-collapse:collapse;font:600 12.5px Inter,sans-serif}
th{position:sticky;top:0;background:var(--ov);color:var(--amber);text-align:left;padding:9px 10px;cursor:pointer;border-bottom:1px solid var(--ln);z-index:2;white-space:nowrap}
td{padding:7px 10px;border-bottom:1px solid color-mix(in srgb,var(--ln) 55%,transparent);white-space:nowrap;font-variant-numeric:tabular-nums}
tr:hover{background:color-mix(in srgb,var(--blue) 10%,transparent)}
tr.sel{background:color-mix(in srgb,var(--amber) 14%,transparent)}
.badge{font:700 10.5px Inter,sans-serif;padding:2px 7px;border-radius:999px;border:1px solid var(--ln);margin-right:4px}
.badge.l{color:var(--mag);border-color:var(--mag)}
.badge.p{color:var(--bear);border-color:var(--bear)}
.badge.o{color:var(--vio);border-color:var(--vio)}
.badge.h{color:var(--amber);border-color:var(--amber)}
.badge.s{color:var(--dim)}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:12px;padding:0 22px 18px}
.pc{background:linear-gradient(180deg,var(--sf),var(--ov));border:1px solid var(--ln);border-radius:14px;padding:14px}
.pc h4{margin:0 0 6px;font:800 14px Inter,sans-serif}
.pc .big{font:900 26px Inter,sans-serif;color:var(--amber);font-variant-numeric:tabular-nums}
.pc p{margin:6px 0 0;color:var(--dim);font-size:13px}
.note{margin:0 22px 22px;color:var(--dim);font-size:13px;max-width:1040px}
ul.next{margin:0 22px 22px;padding-left:20px;color:var(--tx);font-size:14px;max-width:1040px}
ul.next li{margin:6px 0}
ul.next b{color:var(--amber)}
@media(max-width:1000px){.wrap{grid-template-columns:1fr}.p{position:static;max-height:none}#eq{height:320px}#sc{height:280px}}
</style></head><body>
<nav class="appnav"><span class="brand">📋 Отчёт сессии</span>
<span class="appitem">app</span><span class="appitem">📊 Таблица FIZ YUR</span><span class="appitem">🛡️ Хедж сигналы</span>
<span class="appitem">🤖 Trading Bot</span><span class="appitem">📖 FAQ</span><span class="appitem">🧩 Straddle Grid</span>
<span class="appitem">📈 Squeeze Bot</span><span class="appitem">🔧 Управление контрактами</span>
<span class="appitem">📊 VolumeAnalyze</span><span class="appitem">📈 sectors</span><span class="appitem">₿ crypto</span>
<span class="appitem">📈 Trubin November</span><span class="appitem">🎮 Replay SiZ6</span><span class="appitem on">📋 Отчёт сессии</span>
<span class="sp"></span><a href="#eqsec">Эквити</a><a href="#slicesec">Срезы</a><a href="#tradesec">Сделки</a><a href="#principlesec">Принцип</a><a href="#nextsec">Дальше</a></nav>
<header><div class="k">SiZ6 · ручная сессия 21.09–12.12.2026 · 99 сделок · комиссии 9.70 ₽/круг</div>
<h1>Отчёт сессии: что вы сделали, что съело прибыль, и что было бы при других выходах</h1>
<p>Сценарии пересчитаны по реальным свечам: ваши выходы, +12/+24/+48 часов, закрытие в конце суток входа и управление по правилам (без доливок, без переносов, без входа после минуса, без плохих часов). Аудит помечает каждую сделку, нарушающую правила. Гипотеза вашего принципа входа/выхода извлечена из разметки и приведена ниже.</p></header>
<div class="kpis" id="kpis"></div>
<div class="wrap" id="eqsec">
<aside class="card p">
<div class="g"><h3>Сценарий и фильтры</h3>
<div class="c"><label>Сценарий выходов</label><select id="sc">
<option value="actual">Как торговали</option><option value="p12">Выход +12 ч</option><option value="p24">Выход +24 ч (сутки дольше)</option>
<option value="p48">Выход +48 ч</option><option value="eod">Закрытие в конце суток входа</option><option value="rules">Управление по правилам</option></select></div>
<div class="row"><div class="c"><label>Сторона</label><select id="side"><option value="all">обе</option><option>LONG</option><option>SHORT</option></select></div>
<div class="c"><label>Месяц</label><select id="mon"><option value="all">все</option></select></div></div>
<div class="c"><label>Аудит правил</label><select id="comp"><option value="all">все сделки</option><option value="ok">только compliant</option><option value="viol">только нарушения</option></select></div>
<div class="c"><label>Удержание ≤ ч <b id="lhold">72</b></label><input type="range" id="hold" min="1" max="72" value="72"></div>
<div class="c"><label>Поиск по сделкам</label><input type="search" id="q" placeholder="дата / сторона / badge…"></div></div>
<div class="g"><h3>Вид</h3>
<div class="c"><label>Размер точек <b id="lms">8</b></label><input type="range" id="ms" min="4" max="16" value="8"></div>
<div class="c"><label>Высота эквити <b id="leqh">420</b></label><input type="range" id="eqh" min="260" max="700" step="20" value="420"></div>
<div class="c"><label>Высота scatter <b id="lsch">340</b></label><input type="range" id="sch" min="220" max="600" step="20" value="340"></div>
<label class="tg"><input type="checkbox" id="lad" checked>Связи лесенок</label>
<label class="tg"><input type="checkbox" id="post" checked>Подсветка после минуса</label>
<label class="tg"><input type="checkbox" id="dd" checked>Панель просадки</label></div>
<div class="g"><h3>Действия</h3>
<button id="rst" class="ghost">Сброс</button><button id="rnd" class="ghost">Случайная сделка</button>
<button id="exp" class="ghost">Экспорт CSV</button><button id="svg" class="ghost">Экспорт SVG эквити</button></div>
</aside>
<div class="card"><div class="chips" id="chips"></div>
<div id="eq"></div><div id="mo"></div></div>
</div>
<h2 id="slicesec">Срезы · <span>P&L × удержание и часы входа × месяц</span></h2>
<div class="wrap" style="padding-top:0"><div class="card" style="grid-column:1/-1"><div id="sc"></div><div id="hr"></div></div></div>
<h2 id="tradesec">Сделки · <span>клик по строке — фокус на scatter; заголовки — сортировка</span></h2>
<div class="twrap"><table id="tt"><thead><tr>
<th data-k="entry">вход</th><th data-k="exit">выход</th><th data-k="side">сторона</th><th data-k="hold">удерж. ч</th>
<th data-k="act">P&L факт ₽</th><th data-k="scn">P&L сценарий ₽</th><th data-k="d">Δ ₽</th><th>метки</th></tr></thead><tbody></tbody></table></div>
<h2 id="principlesec">Гипотеза вашего принципа · <span>извлечено из разметки, уточняется словесным основанием</span></h2>
<div class="cards" id="pcards"></div>
<p class="note">Гипотеза входа: вход в сторону метки юрика/скрытого юрика, появившейся не ранее 12 баров до входа, преимущественно против стороны суточной толпы; час входа тяготеет к 16–18 ч. Гипотеза выхода: выход при противоположной метке (≤6 баров) либо по достижению внутридневного движения; перенос через сутки и доливки против цены — отклонения от принципа, а не его часть. Словесное основание пользователя будет встроено в следующую итерацию и заменит статистическую гипотезу явными правилами; затем правила прогоняются на CRZ6 тем же реплеем.</p>
<h2 id="nextsec">Что дальше · <span>конкретные следующие эксперименты</span></h2>
<ul class="next">
<li><b>CRZ6-реплей по извлечённому правилу:</b> тот же тренажёр на CRZ6 с 1 сентября, вход по метке ≤12 баров против толпы, выход по противоположной метке или концу суток; сравнить expectancy и просадку с SiZ6-сессией.</li>
<li><b>Форвардная сессия с принудительными правилами:</b> тумблеры R1–R5 в тренажёре механически блокируют доливки, переносы, вход после минуса и плохие часы; новое невиданное окно вместо подгонки на этой сессии.</li>
<li><b>Тест удержания:</b> сценарии +12/+24/+48 ч уже посчитаны на реальных свечах; если +24 ч устойчиво лучше на обоих инструментах и обеих половинах — это кандидат в правило выхода, иначе оставляем внутридневное закрытие.</li>
<li><b>Опционный слой:</b> недельные опционы вместо линейного фьючерса требуют реальных котировок/IV; без них выпуклость не проверяется честно.</li>
<li><b>Словесное основание:</b> ваши причины входа/выхода превращаются в явные условия и перепроверяются на CRZ6 и на форвардном окне SiZ6.</li>
</ul>
<p class="note">Все P&L в рублях на 1 контракт, круг комиссии 9.70 ₽ (1 ₽ брокер + 3.85 ₽ MOEX на сторону). Контрфактуалы и аудит — описательные срезы одной сессии (n=99), не доказательство устойчивого преимущества; помесячная концентрация прибыли сохраняется во всех сценариях.</p>
<script>const D=__DATA__;</script>
<script>
const C={bull:'#00e5a0',bear:'#ff3b5c',amber:'#ffb020',otc:'#22d3ee',mag:'#ff4fd8',blue:'#4f8cff',vio:'#9d7bff',ln:'#20304a',dim:'#8fa3bd'};
const rgba=(h,a)=>{const n=parseInt(h.slice(1),16);return 'rgba('+(n>>16&255)+','+(n>>8&255)+','+(n&255)+','+a+')';};
const $=i=>document.getElementById(i);
const S={sc:'actual',side:'all',mon:'all',comp:'all',hold:72,q:'',ms:8,eqh:420,sch:340,lad:1,post:1,dd:1,sort:'entry',dir:1,sel:-1};
const SCN={actual:'Как торговали',p12:'Выход +12 ч',p24:'Выход +24 ч',p48:'Выход +48 ч',eod:'Конец суток входа',rules:'Управление по правилам'};
function filt(){return D.trades.map((t,i)=>Object.assign({i},t)).filter(t=>
 (S.side==='all'||t.side===S.side)&&(S.mon==='all'||t.entry.slice(0,7)===S.mon)&&
 t.hold<=S.hold&&(S.comp==='all'||(S.comp==='ok'?!t.viol:t.viol))&&
 (!S.q||(t.entry+' '+t.exit+' '+t.side+' '+badges(t)).toLowerCase().includes(S.q.toLowerCase())));}
function badges(t){const b=[];if(t.ladder)b.push('лесенка');if(t.postloss)b.push('после минуса');if(t.overnight)b.push('перенос');if(t.badhour)b.push('плохой час');if(t.samebar)b.push('тот же бар');return b.join(' ');}
function stats(rows){const v=rows.map(r=>r.pnl[S.sc]).filter(x=>x!==0);if(!v.length)return{n:0,net:0,wr:0,pf:0,avg:0,dd:0};
 const w=v.filter(x=>x>0),l=v.filter(x=>x<=0);const eq=[];let c=0,pk=0,dd=0;
 rows.slice().sort((a,b)=>a.exit<b.exit?-1:1).forEach(r=>{c+=r.pnl[S.sc];eq.push(c);pk=Math.max(pk,c);dd=Math.max(dd,pk-c);});
 return{n:v.length,net:v.reduce((a,b)=>a+b,0),wr:100*v.filter(x=>x>0).length/v.length,pf:l.reduce((a,b)=>a+b,0)?w.reduce((a,b)=>a+b,0)/Math.abs(l.reduce((a,b)=>a+b,0)):99,avg:v.reduce((a,b)=>a+b,0)/v.length,dd};}
function kpis(){const rows=filt();const a=stats(rows);const base=D.agg[S.sc];
 const act=rows.reduce((s,r)=>s+r.pnl.actual,0);const scn=rows.reduce((s,r)=>s+r.pnl[S.sc],0);
 $('kpis').innerHTML=[
  ['Сделок',a.n,'фильтры: '+S.side+'/'+S.mon+'/'+S.comp,''],
  ['Net сценарий',scn.toFixed(0)+' ₽',SCN[S.sc],scn>=0?'pos':'neg'],
  ['Δ к факту',(scn-act).toFixed(0)+' ₽','факт '+act.toFixed(0)+' ₽',(scn-act)>=0?'pos':'neg'],
  ['Winrate',a.wr.toFixed(1)+'%','avg '+a.avg.toFixed(1)+' ₽',a.wr>=55?'pos':'neg'],
  ['Profit factor',a.pf.toFixed(2),'валовый плюс/минус',a.pf>=1.3?'pos':'neg'],
  ['Просадка',a.dd.toFixed(0)+' ₽','profit/DD '+(a.dd?(a.net/a.dd).toFixed(2):'—'),a.net/a.dd>=1.5?'pos':'neg'],
  ['Нарушения',rows.filter(r=>r.viol).length+' из '+rows.length,'compliant '+(rows.length-rows.filter(r=>r.viol).length),'amb'],
  ['Комиссии',(9.7*rows.length).toFixed(0)+' ₽','круг 9.70 ₽','amb']
 ].map(k=>'<div class="kpi"><div class="l">'+k[0]+'</div><div class="v '+k[3]+'">'+k[1]+'</div><div class="s">'+k[2]+'</div></div>').join('');
 $('chips').innerHTML=[['сценарий',SCN[S.sc]],['точек',rows.length],['месяцев',D.months.length],['часов входа',D.hours.length]]
  .map(c=>'<span class="chip">'+c[0]+' <b>'+c[1]+'</b></span>').join('');}
function drawEq(){const rows=filt();const e=D.eq[S.sc];
 const T=[{type:'scatter',mode:'lines',x:e.map(p=>p[0]),y:e.map(p=>p[1]),line:{color:C.amber,width:2.2},name:SCN[S.sc],hovertemplate:'%{x}<br>%{y:.0f} ₽<extra></extra>'}];
 if(S.sc!=='actual')T.push({type:'scatter',mode:'lines',x:D.eq.actual.map(p=>p[0]),y:D.eq.actual.map(p=>p[1]),line:{color:rgba(C.dim,.7),width:1.4,dash:'dot'},name:'факт',hovertemplate:'%{x}<br>%{y:.0f} ₽<extra></extra>'});
 if(S.sel>=0){const t=D.trades[S.sel];T.push({type:'scatter',mode:'markers',x:[t.exit],y:[e.reduce((s,p)=>p[0]<=t.exit?p[1]:s,0)],marker:{color:C.mag,size:12,symbol:'diamond'},name:'фокус',hovertemplate:t.entry+'<extra></extra>'});}
 const dd=[];let pk=0;e.forEach(p=>{pk=Math.max(pk,p[1]);dd.push([p[0],p[1]-pk]);});
 const dom=S.dd?[0.30,1]:[0,1];
 const T2=S.dd?[{type:'scatter',x:dd.map(p=>p[0]),y:dd.map(p=>p[1]),fill:'tozeroy',fillcolor:rgba(C.bear,.25),line:{color:C.bear,width:1},yaxis:'y2',hovertemplate:'просадка %{y:.0f} ₽<extra></extra>',showlegend:false}]:[];
 Plotly.react('eq',T.concat(T2),{paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:rgba('#0d1522',.5),font:{color:C.dim,family:'Inter'},
  margin:{l:56,r:20,t:30,b:34},showlegend:true,legend:{orientation:'h',y:1.06},hovermode:'x unified',
  xaxis:{showgrid:false,linecolor:C.ln},yaxis:{domain:dom,side:'right',tickformat:',.0f',showgrid:true,gridcolor:rgba(C.ln,.6),zeroline:false,title:'эквити ₽'},
  yaxis2:{domain:[0,0.22],visible:false,fixedrange:true}}, {responsive:true,displayModeBar:false,scrollZoom:'cartesian',doubleClick:'reset'});}
function drawMo(){const ms=D.months;
 Plotly.react('mo',[{type:'bar',x:ms,y:ms.map(m=>D.mo.actual[m]),name:'факт',marker:{color:rgba(C.dim,.75)}},
  {type:'bar',x:ms,y:ms.map(m=>D.mo[S.sc][m]),name:SCN[S.sc],marker:{color:ms.map(m=>D.mo[S.sc][m]>=0?C.bull:C.bear)}}],
  {paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:rgba('#0d1522',.5),font:{color:C.dim,family:'Inter'},barmode:'group',
   margin:{l:56,r:20,t:26,b:30},showlegend:true,legend:{orientation:'h',y:1.12},
   xaxis:{showgrid:false,linecolor:C.ln},yaxis:{side:'right',tickformat:',.0f',showgrid:true,gridcolor:rgba(C.ln,.6),zeroline:true,zerolinecolor:C.ln,title:'₽/мес'}},
  {responsive:true,displayModeBar:false});}
function drawSc(){const rows=filt();
 const sym=rows.map(r=>r.ladder?'diamond':(r.postloss?'x':'circle'));
 const col=rows.map(r=>r.side==='LONG'?C.blue:C.mag);
 const T=[{type:'scatter',mode:'markers',x:rows.map(r=>r.hold),y:rows.map(r=>r.pnl[S.sc]),
   marker:{size:rows.map(r=>r.i===S.sel?S.ms+6:S.ms),color:col,symbol:sym,
    line:{color:rows.map(r=>r.i===S.sel?'#fff':rgba('#04070e',.8)),width:rows.map(r=>r.i===S.sel?2:1)}},
   text:rows.map(r=>r.entry+' → '+r.exit+'<br>'+r.side+' '+badges(r)),hovertemplate:'%{text}<br>удерж %{x:.1f} ч<br>P&L %{y:.0f} ₽<extra></extra>',showlegend:false}];
 if(S.lad){const lx=[],ly=[];const by={};rows.forEach(r=>{const k=r.exit+'|'+r.side;(by[k]=by[k]||[]).push(r);});
  Object.values(by).forEach(g=>{if(g.length>1){g.sort((a,b)=>a.entry<b.entry?-1:1);for(let i=0;i<g.length-1;i++){lx.push(g[i].hold,g[i+1].hold,null);ly.push(g[i].pnl[S.sc],g[i+1].pnl[S.sc],null);}}});
  if(lx.length)T.unshift({type:'scatter',mode:'lines',x:lx,y:ly,line:{color:rgba(C.mag,.5),width:1.2},hoverinfo:'skip',showlegend:false});}
 if(S.post){const pr=rows.filter(r=>r.postloss);if(pr.length)T.push({type:'scatter',mode:'markers',x:pr.map(r=>r.hold),y:pr.map(r=>r.pnl[S.sc]),marker:{size:S.ms+8,color:'rgba(0,0,0,0)',line:{color:C.bear,width:1.5},symbol:'circle-open'},hoverinfo:'skip',showlegend:false});}
 Plotly.react('sc',T,{paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:rgba('#0d1522',.5),font:{color:C.dim,family:'Inter'},
  margin:{l:56,r:20,t:26,b:40},hovermode:'closest',
  xaxis:{title:'удержание, ч',showgrid:true,gridcolor:rgba(C.ln,.5),linecolor:C.ln,zeroline:false},
  yaxis:{title:'P&L сценария ₽',side:'right',tickformat:',.0f',showgrid:true,gridcolor:rgba(C.ln,.6),zeroline:true,zerolinecolor:C.ln}},
  {responsive:true,displayModeBar:false,scrollZoom:'cartesian',doubleClick:'reset'});}
function drawHr(){const z=D.months.map(m=>D.hours.map(h=>D.hr[m][h]||0));
 Plotly.react('hr',[{type:'heatmap',x:D.hours.map(h=>h+'ч'),y:D.months,z:z,
   colorscale:[[0,C.bear],[0.5,'#0d1522'],[1,C.bull]],zmid:0,hovertemplate:'%{y} %{x}<br>%{z:.0f} ₽<extra></extra>',
   colorbar:{tickfont:{color:C.dim},title:'₽'}}],
  {paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:rgba('#0d1522',.5),font:{color:C.dim,family:'Inter'},
   margin:{l:76,r:20,t:26,b:34},xaxis:{showgrid:false,linecolor:C.ln},yaxis:{showgrid:false,linecolor:C.ln,autorange:'reversed'}},
  {responsive:true,displayModeBar:false});}
function table(){const rows=filt();
 rows.sort((a,b)=>{const k=S.sort;const va=k==='act'?a.pnl.actual:k==='scn'?a.pnl[S.sc]:k==='d'?(a.pnl[S.sc]-a.pnl.actual):a[k];
  const vb=k==='act'?b.pnl.actual:k==='scn'?b.pnl[S.sc]:k==='d'?(b.pnl[S.sc]-b.pnl.actual):b[k];
  return (typeof va==='string'?va.localeCompare(vb):va-vb)*S.dir;});
 $('tt').querySelector('tbody').innerHTML=rows.map(r=>{const d=r.pnl[S.sc]-r.pnl.actual;
  const bd=(r.ladder?'<span class="badge l">лесенка</span>':'')+(r.postloss?'<span class="badge p">после минуса</span>':'')+
   (r.overnight?'<span class="badge o">перенос</span>':'')+(r.badhour?'<span class="badge h">плохой час</span>':'')+
   (r.samebar?'<span class="badge s">тот же бар</span>':'');
  return '<tr data-i="'+r.i+'" class="'+(r.i===S.sel?'sel':'')+'"><td>'+r.entry.slice(5,16)+'</td><td>'+r.exit.slice(5,16)+'</td>'+
   '<td class="'+(r.side==='LONG'?'pos':'neg')+'">'+r.side+'</td><td>'+r.hold.toFixed(1)+'</td>'+
   '<td class="'+(r.pnl.actual>0?'pos':'neg')+'">'+r.pnl.actual.toFixed(0)+'</td>'+
   '<td class="'+(r.pnl[S.sc]>0?'pos':'neg')+'">'+r.pnl[S.sc].toFixed(0)+'</td>'+
   '<td class="'+(d>=0?'pos':'neg')+'">'+(d>=0?'+':'')+d.toFixed(0)+'</td><td>'+bd+'</td></tr>';}).join('');
 Array.prototype.forEach.call($('tt').querySelectorAll('tbody tr'),tr=>tr.onclick=()=>{S.sel=+tr.dataset.i;table();drawSc();drawEq();});}
function pcards(){const i=D.inf;
 $('pcards').innerHTML=[
  ['Вход по метке ≤12 баров',i.entry_hit+'%','медианная дистанция '+(i.entry_med===null?'—':i.entry_med+' баров')+'; сторона метки = сторона сделки'],
  ['Выход по противоположной метке ≤6 баров',i.exit_hit+'%','остальные выходы — по движению/времени, не по сигналу'],
  ['Вход против суточной толпы',i.contra+'%','толпа long → вы short, и наоборот; совпадает с кейсом A методики'],
  ['Медианное удержание',i.hold_med+' ч','лучшие часы входа: '+Object.keys(i.top_hours).join(', ')+' ч'],
  ['Отклонения = убыток','лесенки/переносы/после минуса','compliant-сделки дают почти всю прибыль при меньшем числе сделок'],
  ['Словесное основание','ожидается','ваши причины входа/выхода заменят статистическую гипотезу явными условиями для CRZ6']
 ].map(c=>'<div class="pc"><h4>'+c[0]+'</h4><div class="big">'+c[1]+'</div><p>'+c[2]+'</p></div>').join('');}
function refresh(){kpis();drawEq();drawMo();drawSc();drawHr();table();}
$('mon').innerHTML='<option value="all">все</option>'+D.months.map(m=>'<option>'+m+'</option>').join('');
$('sc').onchange=e=>{S.sc=e.target.value;refresh();};
$('side').onchange=e=>{S.side=e.target.value;refresh();};
$('mon').onchange=e=>{S.mon=e.target.value;refresh();};
$('comp').onchange=e=>{S.comp=e.target.value;refresh();};
$('q').oninput=e=>{S.q=e.target.value;refresh();};
[['hold','hold',0],['ms','ms',0],['eqh','eqh',0],['sch','sch',0]].forEach(function(pr){
 $(pr[0]).oninput=function(e){S[pr[1]]=+e.target.value;$('l'+pr[0]).textContent=S[pr[1]];
  if(pr[1]==='eqh')$('eq').style.height=S.eqh+'px';
  if(pr[1]==='sch')$('sc').style.height=S.sch+'px';
  refresh();};});
[['lad','lad'],['post','post'],['dd','dd']].forEach(function(pr){$(pr[0]).onchange=function(e){S[pr[1]]=e.target.checked?1:0;refresh();};});
$('rst').onclick=function(){S.sc='actual';S.side='all';S.mon='all';S.comp='all';S.hold=72;S.q='';S.ms=8;S.eqh=420;S.sch=340;S.lad=S.post=S.dd=1;S.sel=-1;
 $('sc').value='actual';$('side').value='all';$('mon').value='all';$('comp').value='all';$('hold').value=72;$('lhold').textContent=72;
 $('ms').value=8;$('lms').textContent=8;$('eqh').value=420;$('leqh').textContent=420;$('sch').value=340;$('lsch').textContent=340;
 $('eq').style.height='420px';$('sc').style.height='340px';$('lad').checked=$('post').checked=$('dd').checked=true;$('q').value='';refresh();};
$('rnd').onclick=function(){const r=filt();if(!r.length)return;S.sel=r[Math.floor(Math.random()*r.length)].i;table();drawSc();drawEq();};
$('exp').onclick=function(){const rows=filt();const csv='entry,exit,side,hold_h,pnl_actual,pnl_scenario,scenario,badges\n'+rows.map(r=>
 [r.entry,r.exit,r.side,r.hold,r.pnl.actual,r.pnl[S.sc],S.sc,'"'+badges(r)+'"'].join(',')).join('\n');
 const b=new Blob([csv],{type:'text/csv'});const a=document.createElement('a');a.href=URL.createObjectURL(b);a.download='replay_report_'+S.sc+'.csv';a.click();};
$('svg').onclick=function(){Plotly.toImage($('eq'),{format:'svg',width:1400,height:S.eqh}).then(function(u){
 const a=document.createElement('a');a.href=u;a.download='replay_equity_'+S.sc+'.svg';a.click();});};
Array.prototype.forEach.call(document.querySelectorAll('#tt th'),function(th){th.onclick=function(){const k=th.dataset.k;if(!k)return;
 if(S.sort===k)S.dir*=-1;else{S.sort=k;S.dir=1;}table();};});
window.addEventListener('resize',function(){drawEq();drawMo();drawSc();drawHr();});
pcards();refresh();
</script></body></html>'''
out = ROOT / 'replay_report.html'
out.write_text(TPL.replace('__DATA__', json.dumps(DATA, ensure_ascii=False,
    default=lambda o: o.item() if hasattr(o, 'item') else str(o))), encoding='utf-8')
print('=== СЦЕНАРИИ (net / wr / PF / maxDD) ===')
for k, v in AGG.items():
    print(f"{k:7s} n={v['n']:3d} net={v['net']:9.1f} wr={v['wr']:5.1f}% pf={v['pf']:5.2f} dd={v['dd']:8.1f}")
print('=== ПО МЕСЯЦАМ actual vs p24 vs rules ===')
for m in months:
    print(f"{m}  actual={MO['actual'][m]:9.1f}  p24={MO['p24'][m]:9.1f}  rules={MO['rules'][m]:9.1f}")
print('=== ГИПОТЕЗА ПРИНЦИПА ===', INF)
print('Готово:', out, '|', round(out.stat().st_size / 1024), 'КБ')
