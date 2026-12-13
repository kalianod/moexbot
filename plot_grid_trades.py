#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Страница сеточного бота: таблица всех конфигураций из grid_results.csv,
график свечей с сделками (вход/выход/связи), уровни сетки, эквити, список сделок.
Пересчитывает сделки симулятором backtest_grid для каждой конфигурации. Только чтение БД."""
import json, sqlite3
from pathlib import Path
import pandas as pd, numpy as np

ROOT = Path(__file__).resolve().parent
DB = ROOT / 'futoi.db'
MULT = {'SiZ6': 1.0, 'CRZ6': 1000.0}
COST = {'SiZ6': 4.85, 'CRZ6': 1.57}
K = 3
cfg = pd.read_csv(ROOT / 'grid_results.csv')
con = sqlite3.connect(DB)
BARS, ANCH, TRADES, EQ = {}, {}, {}, {}
for sym in ('SiZ6', 'CRZ6'):
    b = pd.read_sql_query("SELECT bar_ts,tradedate,d_fiz_long_num,d_fiz_short_num FROM trubin_bars "
        "WHERE symbol=? ORDER BY bar_ts", con, params=[sym])
    px = pd.read_sql_query("SELECT begin,open,high,low,close,volume FROM candles_cache "
        "WHERE symbol=? AND period='5min' ORDER BY begin", con, params=[sym]).set_index('begin')
    wf = pd.read_sql_query("SELECT bar_ts,side,d_cnt FROM trubin_whale_flow WHERE symbol=? AND flag=1", con, params=[sym])
    g = wf.groupby(['bar_ts', 'side']).d_cnt.sum().unstack(fill_value=0)
    b = b.merge(g, left_on='bar_ts', right_index=True, how='left').fillna(0)
    b = b.merge(px, left_on='bar_ts', right_index=True, how='inner').reset_index(drop=True)
    fa = (b.d_fiz_long_num - b.d_fiz_short_num).rolling(12, min_periods=12).sum()
    mu = fa.rolling(200, min_periods=60).mean(); sd = fa.rolling(200, min_periods=60).std()
    z = ((fa - mu) / sd.replace(0, np.nan)).fillna(0).to_numpy()
    jv = (b.get('yur_long', 0) - b.get('yur_short', 0)).rolling(12, min_periods=12).sum().fillna(0).to_numpy()
    hv = (b.get('long', 0) - b.get('short', 0)).rolling(12, min_periods=12).sum().fillna(0).to_numpy()
    O = b.open.to_numpy(); H = b.high.to_numpy(); L = b.low.to_numpy(); C = b.close.to_numpy()
    V = b.volume.to_numpy(); day = b.tradedate.to_numpy(); ts = b.bar_ts.to_numpy(); n = len(b)
    BARS[sym] = [dict(t=str(ts[i]), day=str(day[i]), o=float(O[i]), h=float(H[i]), l=float(L[i]),
                      c=float(C[i]), v=int(V[i])) for i in range(n)]
    ANCH[sym] = {}
    for i in range(n):
        if str(day[i]) not in ANCH[sym]: ANCH[sym][str(day[i])] = float(O[i])
    def sim(step_bp, filt, cap, stop_sig, rec):
        step = O[0] * step_bp / 1e4
        longs = {}; shorts = {}; out = []
        anchor = O[0]; curday = day[0]
        def close_lot(p, side, i, kind):
            pnl = (C[i] - p) * MULT[sym] - 2 * COST[sym] if side > 0 else (p - C[i]) * MULT[sym] - 2 * COST[sym]
            if rec: out.append([longs[p][0] if side > 0 else shorts[p][0], i, side,
                                float(p), float(C[i]), round(float(pnl), 1), kind])
        for i in range(n):
            if day[i] != curday:
                for p in list(longs): close_lot(p, 1, i - 1, 'eod')
                for p in list(shorts): close_lot(p, -1, i - 1, 'eod')
                longs.clear(); shorts.clear(); curday = day[i]; anchor = O[i]
            if stop_sig:
                if z[i] < -1.5 or jv[i] > 0:
                    for p in list(longs): close_lot(p, 1, i, 'stop')
                    longs.clear()
                if z[i] > 1.5 or jv[i] < 0:
                    for p in list(shorts): close_lot(p, -1, i, 'stop')
                    shorts.clear()
            for p in list(longs):
                if H[i] >= p + step:
                    if rec: out.append([longs[p][0], i, 1, float(p), float(p + step),
                                        round(step * MULT[sym] - 2 * COST[sym], 1), 'pair'])
                    del longs[p]
            for p in list(shorts):
                if L[i] <= p - step:
                    if rec: out.append([shorts[p][0], i, -1, float(p), float(p - step),
                                        round(step * MULT[sym] - 2 * COST[sym], 1), 'pair'])
                    del shorts[p]
            okL = okS = True
            if filt == 'neutral': okL = okS = abs(z[i]) < 1
            elif filt == 'bias_f': okL = z[i] > 0.5; okS = z[i] < -0.5
            elif filt == 'bias_jc': okL = jv[i] < 0; okS = jv[i] > 0
            elif filt == 'bias_h': okL = hv[i] > 0; okS = hv[i] < 0
            inv = len(longs) + len(shorts)
            if okL and inv < cap:
                for k in range(1, K + 1):
                    p = anchor - k * step
                    if L[i] <= p and p not in longs and len(longs) + len(shorts) < cap: longs[p] = [i]
            if okS and inv < cap:
                for k in range(1, K + 1):
                    p = anchor + k * step
                    if H[i] >= p and p not in shorts and len(longs) + len(shorts) < cap: shorts[p] = [i]
        for p in list(longs): close_lot(p, 1, n - 1, 'eod')
        for p in list(shorts): close_lot(p, -1, n - 1, 'eod')
        return out
    for idx, r in cfg[cfg.sym == sym].iterrows():
        tr = sim(int(r.step), r.filt, int(r.cap), bool(r.stop), True)
        TRADES[int(idx)] = tr
        cum = 0.0; eq = []
        for t in sorted(tr, key=lambda x: x[1]):
            cum += t[5]; eq.append([t[1], round(cum, 1)])
        EQ[int(idx)] = eq
con.close()
cfg['wr'] = [round(100 * np.mean([t[5] > 0 for t in TRADES[i]]), 1) if TRADES[i] else 0 for i in cfg.index]
order_te = cfg.sort_values('net_te', ascending=False).index.tolist()
order_tr = cfg.sort_values('net_tr', ascending=False).index.tolist()
EMB = set(order_te[:24]) | set(order_tr[:8])
cfg['emb'] = [1 if i in EMB else 0 for i in cfg.index]
TRADES = {k: v for k, v in TRADES.items() if k in EMB}
EQ = {k: v for k, v in EQ.items() if k in EMB}
DATA = dict(cfg=cfg.to_dict('records'), bars=BARS, anch=ANCH, trades=TRADES, eq=EQ)
TPL = r'''<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Сеточный бот · сделки на графике</title>
<script src="https://cdn.plot.ly/plotly-2.32.0.min.js"></script>
<style>
:root{--ink:#070b12;--sf:#0d1522;--ov:#121c2d;--ln:#20304a;--tx:#e8f0fb;--dim:#8fa3bd;
--bull:#00e5a0;--bear:#ff3b5c;--amber:#ffb020;--otc:#22d3ee;--mag:#ff4fd8;--blue:#4f8cff;--vio:#9d7bff}
html{background:var(--ink);color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;padding-top:56px;background:
 radial-gradient(1100px 500px at 85% -10%,rgba(79,140,255,.10),transparent 60%),
 radial-gradient(900px 480px at -10% 30%,rgba(0,229,160,.07),transparent 60%),var(--ink);
 color:var(--tx);font:15px/1.55 Inter,system-ui,sans-serif}
::-webkit-scrollbar{width:10px;height:10px}
::-webkit-scrollbar-track{background:var(--sf)}
::-webkit-scrollbar-thumb{background:linear-gradient(180deg,var(--blue),var(--otc));border-radius:8px;border:2px solid var(--sf)}
::-webkit-scrollbar-thumb:hover{background:linear-gradient(180deg,var(--otc),var(--bull))}
.appnav{position:fixed;top:0;left:0;right:0;height:56px;z-index:80;display:flex;align-items:center;gap:6px;
 padding:0 14px;background:color-mix(in srgb,var(--sf) 90%,transparent);backdrop-filter:blur(14px);
 border-bottom:1px solid var(--ln);overflow-x:auto;white-space:nowrap}
.appnav .brand{font-weight:900;letter-spacing:-.3px;margin-right:8px}
.appnav .appitem{font:600 12px/1 Inter,sans-serif;color:var(--dim);padding:7px 9px;border-radius:8px}
.appnav .appitem.on{color:#04070e;background:linear-gradient(120deg,var(--bull),var(--otc));font-weight:800}
.appnav a{font:700 12.5px/1 Inter,sans-serif;color:var(--tx);text-decoration:none;padding:8px 11px;border-radius:8px;border:1px solid var(--ln);background:var(--ov)}
.appnav a:hover{border-color:var(--otc)}
.appnav .sp{flex:1}
#chartsec,#tradesec,#tablesec,#legendsec{scroll-margin-top:70px}
header{padding:18px 22px 6px}
header .k{font:800 11px/1 Inter,sans-serif;letter-spacing:.18em;color:var(--otc);text-transform:uppercase}
header h1{margin:8px 0 4px;font-size:clamp(22px,3vw,34px);font-weight:900;letter-spacing:-.6px}
header p{margin:0;color:var(--dim);max-width:900px}
.wrap{display:grid;grid-template-columns:330px 1fr;gap:14px;padding:14px 22px}
.card{background:linear-gradient(180deg,var(--sf),var(--ov));border:1px solid var(--ln);border-radius:16px;overflow:hidden}
.p{padding:14px;position:sticky;top:70px;max-height:calc(100vh - 90px);overflow-y:auto}
.g{margin-bottom:14px;padding-bottom:12px;border-bottom:1px dashed var(--ln)}
.g h3{margin:0 0 8px;font:800 11px/1 Inter,sans-serif;letter-spacing:.14em;text-transform:uppercase;color:var(--dim)}
.c{margin:8px 0}
.c label{display:flex;justify-content:space-between;font:600 12px/1.3 Inter,sans-serif;color:var(--tx);margin-bottom:4px}
.c label b{color:var(--otc);font-variant-numeric:tabular-nums}
input[type=range]{width:100%;accent-color:var(--otc);height:22px}
input[type=date],select,input[type=search]{width:100%;font:600 12px Inter,sans-serif;color:var(--tx);background:var(--sf);
 border:1px solid var(--ln);border-radius:9px;padding:7px 8px;color-scheme:dark}
.row{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.tg{display:flex;align-items:center;gap:8px;font:600 12px Inter,sans-serif;margin:6px 0;cursor:pointer}
.tg input{accent-color:var(--bull);width:16px;height:16px}
button{font:800 12px Inter,sans-serif;color:#04070e;background:linear-gradient(120deg,var(--bull),var(--otc));
 border:0;border-radius:9px;padding:9px 12px;cursor:pointer;margin:3px 3px 0 0}
button.ghost{background:var(--ov);color:var(--tx);border:1px solid var(--ln)}
button:hover{filter:brightness(1.12)}
.tabs{display:flex;gap:8px;padding:12px 14px 0}
.tab{font:800 13px Inter,sans-serif;padding:9px 16px;border-radius:10px;border:1px solid var(--ln);background:var(--ov);color:var(--dim);cursor:pointer}
.tab.on{color:#04070e;background:linear-gradient(120deg,var(--amber),var(--bear));border-color:transparent}
.chips{display:flex;flex-wrap:wrap;gap:8px;padding:10px 14px}
.chip{font:700 12px Inter,sans-serif;padding:6px 10px;border-radius:999px;border:1px solid var(--ln);background:var(--ov);color:var(--tx)}
.chip b{color:var(--otc)}
.cscroll{overflow-x:auto}
#chart{height:1150px;width:100%;min-width:320px}
h2{margin:20px 22px 8px;font-size:19px;font-weight:900;letter-spacing:-.3px}
h2 span{color:var(--dim);font-weight:600;font-size:13px}
.twrap{margin:0 22px 18px;max-height:420px;overflow:auto;border:1px solid var(--ln);border-radius:14px}
table{width:100%;border-collapse:collapse;font:600 12.5px Inter,sans-serif}
th{position:sticky;top:0;background:var(--ov);color:var(--otc);text-align:left;padding:9px 10px;cursor:pointer;
 border-bottom:1px solid var(--ln);white-space:nowrap;z-index:2}
th:hover{color:var(--bull)}
td{padding:7px 10px;border-bottom:1px solid color-mix(in srgb,var(--ln) 55%,transparent);white-space:nowrap;font-variant-numeric:tabular-nums}
tr.sel{background:color-mix(in srgb,var(--otc) 14%,transparent)}
tr:hover{background:color-mix(in srgb,var(--blue) 10%,transparent)}
.pos{color:var(--bull)}.neg{color:var(--bear)}
.note{margin:0 22px 22px;color:var(--dim);font-size:13px;max-width:1000px}
@media(max-width:1000px){.wrap{grid-template-columns:1fr}.p{position:static;max-height:none}#chart{height:780px}}
</style></head><body>
<nav class="appnav"><span class="brand">🧩 Grid Bot · сделки</span>
<span class="appitem">app</span><span class="appitem">📊 Таблица FIZ YUR</span><span class="appitem">🛡️ Хедж сигналы</span>
<span class="appitem">🤖 Trading Bot</span><span class="appitem">�� FAQ</span><span class="appitem on">🧩 Straddle Grid</span>
<span class="appitem">📈 Squeeze Bot</span><span class="appitem">🔧 Управление контрактами</span>
<span class="appitem">📊 VolumeAnalyze</span><span class="appitem">📈 moexmomentumbot sectors</span>
<span class="appitem">₿ momentumbot crypto</span><span class="appitem">📈 Trubin November</span>
<span class="sp"></span><a href="#chartsec">График</a><a href="#tradesec">Сделки</a><a href="#tablesec">Конфигурации</a><a href="#legendsec">Легенда</a></nav>
<header><div class="k">MOEX · grid_results.csv · пересчитанные сделки</div>
<h1>Сеточный бот: конфигурации, сделки на графике, уровни сетки и эквити</h1>
<p>Каждая строка таблицы — конфигурация сетки (шаг, фильтр-сигнал, кап инвентаря, стоп). Клик по строке перерисовывает график: входы треугольниками, выходы крестами, связи вход→выход окрашены по знаку P&L, пунктир — уровни сетки вокруг открытия суток, внизу — накопленное эквити и объём.</p></header>
<div class="wrap" id="chartsec">
<aside class="card p">
<div class="g"><h3>Диапазон и таймфрейм</h3>
<div class="row"><div class="c"><label>С</label><input type="date" id="d0"></div>
<div class="c"><label>По</label><input type="date" id="d1"></div></div>
<div class="c"><label>Таймфрейм</label><select id="tf"><option value="auto">Авто</option><option value="5">5 мин</option><option value="15">15 мин</option><option value="30">30 мин</option><option value="60">1 час</option></select></div>
<button id="allr" class="ghost">Весь срок</button><button id="last7" class="ghost">Последние 7 дней</button></div>
<div class="g"><h3>Сделки и сетка</h3>
<div class="c"><label>Размер меток <b id="lms">9</b></label><input type="range" id="ms" min="4" max="18" value="9"></div>
<label class="tg"><input type="checkbox" id="ent" checked>Входы (треугольники)</label>
<label class="tg"><input type="checkbox" id="exi" checked>Выходы (кресты)</label>
<label class="tg"><input type="checkbox" id="lnk" checked>Связи вход→выход</label>
<label class="tg"><input type="checkbox" id="grd" checked>Уровни сетки</label>
<label class="tg"><input type="checkbox" id="eq" checked>Панель эквити</label></div>
<div class="g"><h3>Панели, % высоты</h3>
<div class="c"><label>Эквити <b id="leqh">18</b></label><input type="range" id="eqh" min="0" max="35" value="18"></div>
<div class="c"><label>Объём <b id="lvolh">8</b></label><input type="range" id="volh" min="0" max="25" value="8"></div></div>
<div class="g"><h3>Действия</h3>
<button id="rnd">Случайная конфигурация</button><button id="rst" class="ghost">Сброс вида</button>
<button id="exp" class="ghost">Экспорт сделок CSV</button></div>
<div class="g"><h3>Фильтр таблицы</h3>
<div class="c"><label>Поиск</label><input type="search" id="q" placeholder="sym / filt / шаг…"></div>
<div class="row"><div class="c"><label>Фильтр</label><select id="ff"><option value="all">все</option><option>none</option><option>neutral</option><option>bias_f</option><option>bias_jc</option><option>bias_h</option></select></div>
<div class="c"><label>Стоп</label><select id="fs"><option value="all">все</option><option value="0">выкл</option><option value="1">вкл</option></select></div></div></div>
</aside>
<div class="card"><div class="tabs" id="tabs"></div><div class="chips" id="chips"></div>
<div class="cscroll" id="cscroll"><div id="chart"></div></div></div>
</div>
<h2 id="tradesec">Сделки в видимом диапазоне · <span>клик по строке — приблизить участок</span></h2>
<div class="twrap"><table id="tt"><thead><tr><th>вход</th><th>выход</th><th>сторона</th><th>тип</th><th>вход ₽</th><th>выход ₽</th><th>P&L ₽</th></tr></thead><tbody></tbody></table></div>
<h2 id="tablesec">Конфигурации сетки · <span>grid_results.csv · клик = выбрать · заголовки = сортировка</span></h2>
<div class="twrap"><table id="ct"><thead><tr>
<th data-k="sym">sym</th><th data-k="step">step bp</th><th data-k="filt">filt</th><th data-k="cap">cap</th><th data-k="stop">stop</th>
<th data-k="trips">trips</th><th data-k="net_tr">train ₽</th><th data-k="net_te">test ₽</th><th data-k="dd">dd ₽</th><th data-k="wr">win %</th><th data-k="emb">встр</th>
</tr></thead><tbody></tbody></table></div>
<h2 id="legendsec">Легенда · <span>что означает каждый элемент</span></h2>
<div class="twrap"><table><thead><tr><th>элемент</th><th>вид</th><th>смысл</th></tr></thead><tbody>
<tr><td>Вход LONG</td><td class="pos">▲ зелёный</td><td>сетка купила уровень ниже открытия суток</td></tr>
<tr><td>Вход SHORT</td><td class="neg">▼ красный</td><td>сетка продала уровень выше открытия суток</td></tr>
<tr><td>Выход в плюс</td><td class="pos">✕ зелёный</td><td>парное закрытие через шаг / стоп / конец суток с прибылью</td></tr>
<tr><td>Выход в минус</td><td class="neg">✕ красный</td><td>закрытие с убытком (чаще сброс инвентаря в конце суток)</td></tr>
<tr><td>Связь вход→выход</td><td>тонкая линия</td><td>цвет по знаку P&L сделки</td></tr>
<tr><td>Уровни сетки</td><td style="color:var(--otc)">пунктир</td><td>открытие суток ± k·шаг, k=1..3</td></tr>
<tr><td>Эквити</td><td style="color:var(--amber)">линия</td><td>накопленный P&L по закрытым сделкам в диапазоне</td></tr>
<tr><td>Объём</td><td>бары</td><td>объём бара, цвет по направлению свечи</td></tr>
</tbody></table></div>
<p class="note">Сделки пересчитаны тем же симулятором, что и grid_results.csv (парные закрытия через шаг, сброс инвентаря в конце суток, комиссии 1 ₽ брокер + сбор MOEX на сторону). Отрицательный итог большинства конфигураций — трендовый инвентарь: сетка зарабатывает колебание и теряет на трендовых днях.</p>
<script>const D=__DATA__;</script>
<script>
const C={bull:'#00e5a0',bear:'#ff3b5c',amber:'#ffb020',otc:'#22d3ee',mag:'#ff4fd8',blue:'#4f8cff',ln:'#20304a',dim:'#8fa3bd'};
const rgba=(h,a)=>{const n=parseInt(h.slice(1),16);return `rgba(${n>>16&255},${n>>8&255},${n&255},${a})`;};
const $=i=>document.getElementById(i);
let SYM='SiZ6';
const S={cfg:0,d0:null,d1:null,tf:'auto',ms:9,ent:1,exi:1,lnk:1,grd:1,eq:1,eqh:18,volh:8,sort:'net_te',dir:-1,q:'',ff:'all',fs:'all'};
const CFG={responsive:true,displayModeBar:false,scrollZoom:'cartesian',doubleClick:'reset'};
let CUR=null;
function defaultRange(){const b=D.bars[SYM];const hi=b[b.length-1].day;const d=new Date(hi+'T00:00:00Z');d.setUTCDate(d.getUTCDate()-6);S.d1=hi;S.d0=d.toISOString().slice(0,10);}
function computeView(){
 const b=D.bars[SYM];let i0=0,i1=b.length-1;
 if(S.d0){while(i0<b.length&&b[i0].day<S.d0)i0++;}
 if(S.d1){while(i1>=0&&b[i1].day>S.d1)i1--;}
 if(i1<i0){i0=0;i1=b.length-1;}
 const nn=i1-i0+1;const tf=S.tf==='auto'?(nn>12000?60:(nn>3000?30:5)):+S.tf;
 let bars,imap=null;
 if(tf>5){bars=[];imap=new Array(b.length);let cur=null,bk=null;
  for(let i=i0;i<=i1;i++){const t=b[i],ms=Date.parse(t.t.replace(' ','T')),kk=Math.floor(ms/(tf*60000));
   if(cur===null||kk!==bk){if(cur)bars.push(cur);cur={t:t.t,day:t.day,o:t.o,h:t.h,l:t.l,c:t.c,v:t.v};bk=kk;}
   else{cur.h=Math.max(cur.h,t.h);cur.l=Math.min(cur.l,t.l);cur.c=t.c;cur.v+=t.v;}
   imap[i]=bars.length;}
  if(cur)bars.push(cur);}else bars=b.slice(i0,i1+1);
 const mi=i=>imap?imap[i]:(i-i0);
 const tr=(D.trades[S.cfg]||[]).filter(t=>t[0]>=i0&&t[1]<=i1).map(t=>[mi(t[0]),mi(t[1]),t[2],t[3],t[4],t[5],t[6],t[0],t[1]]);
 let cum=0;const eq=tr.slice().sort((a,b)=>a[1]-b[1]).map(t=>{cum+=t[5];return [t[1],cum];});
 const days={};bars.forEach((t,i)=>{if(!days[t.day])days[t.day]=[i,i];else days[t.day][1]=i;});
 CUR={bars,tr,eq,days,tf,i0,i1};
}
function draw(){
 const B=CUR.bars;if(!B.length)return;
 const n=B.length,vx=B.map((_,i)=>i);
 const bu={x:[],y:[]},bd={x:[],y:[]},wu={x:[],y:[]},wd={x:[],y:[]},ht=[];
 B.forEach((b,i)=>{const up=b.c>=b.o,k=up?bu:bd,w=up?wu:wd;let o=b.o,c=b.c;
  const eps=(Math.max(...B.map(x=>x.h))-Math.min(...B.map(x=>x.l)))*0.002||1e-9;
  if(Math.abs(c-o)<eps)c=o+(up?eps:-eps);
  const h=S.ms/40;
  k.x.push(i-h,i-h,i+h,i+h,i-h,null);k.y.push(o,c,c,o,o,null);
  w.x.push(i,i,null);w.y.push(b.l,b.h,null);
  ht.push(`${b.t}<br>O ${b.o} H ${b.h}<br>L ${b.l} C ${b.c}<br>V ${b.v}`);});
 const T=[];
 T.push({type:'scatter',mode:'lines',x:vx,y:B.map(b=>b.c),line:{color:'rgba(0,0,0,0)',width:14},hoverinfo:'text',text:ht,showlegend:false});
 [[wu,C.bull],[wd,C.bear]].forEach(([w,col])=>T.push({type:'scatter',mode:'lines',x:w.x,y:w.y,line:{color:col,width:1.4},hoverinfo:'skip',showlegend:false}));
 [[bu,C.bull],[bd,C.bear]].forEach(([k,col])=>T.push({type:'scatter',mode:'lines',x:k.x,y:k.y,fill:'toself',fillcolor:rgba(col,.85),line:{color:col,width:1},hoverinfo:'skip',showlegend:false}));
 const vf=S.volh/100,ef=S.eq?S.eqh/100:0;
 T.push({type:'bar',x:vx,y:B.map(b=>b.v),yaxis:'y2',marker:{color:B.map(b=>b.c>=b.o?rgba(C.bull,.5):rgba(C.bear,.5))},hoverinfo:'skip',showlegend:false});
 if(ef>0)T.push({type:'scatter',mode:'lines',x:CUR.eq.map(p=>p[0]),y:CUR.eq.map(p=>p[1]),yaxis:'y3',line:{color:C.amber,width:2},hovertemplate:'эквити %{y:.0f} ₽<extra></extra>',showlegend:false});
 const wl={x:[],y:[]},ll={x:[],y:[]};
 if(S.lnk)CUR.tr.forEach(t=>{const a=t[5]>0?wl:ll;a.x.push(t[0],t[1],null);a.y.push(t[3],t[4],null);});
 [[wl,C.bull],[ll,C.bear]].forEach(([a,col])=>{if(a.x.length)T.push({type:'scatter',mode:'lines',x:a.x,y:a.y,line:{color:rgba(col,.55),width:1.2},hoverinfo:'skip',showlegend:false});});
 if(S.ent){const eL=CUR.tr.filter(t=>t[2]>0),eS=CUR.tr.filter(t=>t[2]<0);
  [[eL,'triangle-up',C.bull],[eS,'triangle-down',C.bear]].forEach(([a,sy,col])=>{if(a.length)T.push({type:'scatter',mode:'markers',x:a.map(t=>t[0]),y:a.map(t=>t[3]),marker:{symbol:sy,color:col,size:S.ms,line:{color:'#04070e',width:1}},hovertemplate:'вход %{y:.3f}<extra></extra>',showlegend:false});});}
 if(S.exi){const eP=CUR.tr.filter(t=>t[5]>0),eN=CUR.tr.filter(t=>t[5]<=0);
  [[eP,C.bull],[eN,C.bear]].forEach(([a,col])=>{if(a.length)T.push({type:'scatter',mode:'markers',x:a.map(t=>t[1]),y:a.map(t=>t[4]),marker:{symbol:'x',color:col,size:S.ms,line:{width:1}},hovertemplate:'выход %{y:.3f}<br>P&L '+ '%{customdata:.0f} ₽<extra></extra>',customdata:a.map(t=>t[5]),showlegend:false});});}
 const sh=[];
 Object.entries(CUR.days).forEach(([d,r])=>{sh.push({type:'line',xref:'x',yref:'paper',x0:r[0]-.5,x1:r[0]-.5,y0:0,y1:1,line:{color:rgba(C.ln,.9),width:1,dash:'dot'}});
  if(S.grd){const a=D.anch[SYM][d],st=D.cfg[S.cfg].step;
   for(let k=1;k<=3;k++){[a*(1-k*st/1e4),a*(1+k*st/1e4)].forEach(y=>sh.push({type:'line',xref:'x',yref:'y',x0:r[0]-.5,x1:r[1]+.5,y0:y,y1:y,line:{color:rgba(C.otc,.22),width:1,dash:'dot'}}));}}});
 const lo=Math.min(...B.map(b=>b.l)),hi=Math.max(...B.map(b=>b.h)),pad=(hi-lo)*.06;
 const tv=[],tt=[];let last=null;
 B.forEach((b,i)=>{if(b.day!==last){tv.push(i);tt.push(b.day.slice(8,10)+'.'+b.day.slice(5,7));last=b.day;}
  else if(i%Math.max(1,Math.round(n/36))===0){tv.push(i);tt.push(b.t.slice(11,16));}});
 Plotly.react('chart',T,{paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:rgba('#0d1522',.5),
  font:{color:C.dim,family:'Inter'},margin:{l:10,r:78,t:20,b:34},dragmode:'pan',hovermode:'closest',shapes:sh,
  xaxis:{range:[-1,n],tickvals:tv,ticktext:tt,showgrid:false,zeroline:false,linecolor:C.ln,fixedrange:false},
  yaxis:{domain:[ef+vf+.05,1],side:'right',tickformat:(hi<100?',.3f':',.0f'),range:[lo-pad,hi+pad],showgrid:true,gridcolor:rgba(C.ln,.6),zeroline:false,linecolor:C.ln},
  yaxis2:{domain:[ef+.02,ef+vf],visible:false,fixedrange:true},
  yaxis3:{domain:[0,ef],visible:false,fixedrange:true}},CFG);
}
function chips(){const c=D.cfg[S.cfg];const tr=CUR.tr;const net=tr.reduce((s,t)=>s+t[5],0);
 const wr=tr.length?100*tr.filter(t=>t[5]>0).length/tr.length:0;
 $('chips').innerHTML=[['конфиг','#'+S.cfg],['sym',c.sym],['шаг',c.step+'bp'],['filt',c.filt],['cap',c.cap],['stop',c.stop?'вкл':'выкл'],
  ['сделок в окне',tr.length],['P&L окна',net.toFixed(0)+' ₽'],['win окна',wr.toFixed(1)+'%'],['train',c.net_tr+' ₽'],['test',c.net_te+' ₽'],['dd',c.dd+' ₽'],['тф',CUR.tf+'м']].concat(D.cfg[S.cfg].emb?[]:[['внимание','сделки не встроены: бюджет размера страницы']])
  .map(([k,v])=>`<span class="chip">${k} <b>${v}</b></span>`).join('');}
function tradesTable(){const tb=$('tt').querySelector('tbody');
 if(!CUR.tr.length&&!D.cfg[S.cfg].emb){tb.innerHTML='<tr><td colspan="7">Сделки этой конфигурации не встроены в страницу (бюджет размера). Выберите строку с пометкой «встр».</td></tr>';return;}
 tb.innerHTML=CUR.tr.slice().sort((a,b)=>a[1]-b[1]).map(t=>{const b=D.bars[SYM];
  return `<tr data-i="${t[7]}" data-j="${t[8]}"><td>${b[t[7]].t.slice(5,16)}</td><td>${b[t[8]].t.slice(5,16)}</td>
  <td class="${t[2]>0?'pos':'neg'}">${t[2]>0?'LONG':'SHORT'}</td><td>${t[6]}</td><td>${t[3].toFixed(3)}</td><td>${t[4].toFixed(3)}</td>
  <td class="${t[5]>0?'pos':'neg'}">${t[5].toFixed(0)}</td></tr>`;}).join('');
 Array.prototype.forEach.call(tb.querySelectorAll('tr'),r=>r.onclick=()=>{const i=+r.dataset.i,j=+r.dataset.j;
  const b=D.bars[SYM];const lo=Math.min(b[i].l,b[j].l),hi=Math.max(b[i].h,b[j].h);const pad=(hi-lo)*.4||hi*.002;
  Plotly.relayout('chart',{'xaxis.range':[Math.max(0,i-12),Math.min(CUR.bars.length-1,j+12)],'yaxis.range':[lo-pad,hi+pad]});});}
function cfgTable(){const tb=$('ct').querySelector('tbody');
 let rows=D.cfg.map((c,i)=>Object.assign({idx:i},c));
 if(S.ff!=='all')rows=rows.filter(r=>r.filt===S.ff);
 if(S.fs!=='all')rows=rows.filter(r=>String(r.stop)===S.fs);
 if(S.q)rows=rows.filter(r=>(r.sym+' '+r.filt+' '+r.step+' '+r.cap).toLowerCase().includes(S.q.toLowerCase()));
 rows.sort((a,b)=>{const x=a[S.sort],y=b[S.sort];return (typeof x==='string'?x.localeCompare(y):x-y)*S.dir;});
 tb.innerHTML=rows.map(r=>`<tr data-i="${r.idx}" class="${r.idx===S.cfg?'sel':''}" style="${r.emb?'':'opacity:.55'}"><td>${r.sym}</td><td>${r.step}</td><td>${r.filt}</td><td>${r.cap}</td><td>${r.stop}</td><td>${r.trips}</td>
  <td class="${r.net_tr>0?'pos':'neg'}">${r.net_tr}</td><td class="${r.net_te>0?'pos':'neg'}">${r.net_te}</td><td class="neg">${r.dd}</td><td>${r.wr}</td><td>${r.emb?'встр':'—'}</td></tr>`).join('');
 Array.prototype.forEach.call(tb.querySelectorAll('tr'),r=>r.onclick=()=>{S.cfg=+r.dataset.i;SYM=D.cfg[S.cfg].sym;refresh();});}
function tabs(){ $('tabs').innerHTML=['SiZ6','CRZ6'].map(s=>`<div class="tab ${s===SYM?'on':''}" data-s="${s}">${s}</div>`).join('');
 Array.prototype.forEach.call(document.querySelectorAll('.tab'),b=>b.onclick=()=>{SYM=b.dataset.s;defaultRange();refresh();});}
function refreshRange(){const b=D.bars[SYM],lo=b[0].day,hi=b[b.length-1].day;
 [['d0',lo,S.d0],['d1',hi,S.d1]].forEach(p=>{const el=$(p[0]);el.min=lo;el.max=hi;el.value=p[2]||p[1];});}
function refresh(){computeView();tabs();chips();draw();tradesTable();cfgTable();refreshRange();}
[['ms','ms',1],['eqh','eqh',1],['volh','volh',1]].forEach(([id,k])=>{const el=$(id);el.oninput=()=>{S[k]=+el.value;$('l'+id).textContent=S[k];draw();};});
[['ent','ent'],['exi','exi'],['lnk','lnk'],['grd','grd'],['eq','eq']].forEach(([id,k])=>{$(id).onchange=e=>{S[k]=e.target.checked?1:0;draw();};});
$('d0').onchange=e=>{S.d0=e.target.value||null;refresh();};
$('d1').onchange=e=>{S.d1=e.target.value||null;refresh();};
$('tf').onchange=e=>{S.tf=e.target.value;refresh();};
$('allr').onclick=()=>{S.d0=null;S.d1=null;refresh();};
$('last7').onclick=()=>{defaultRange();refresh();};
$('rst').onclick=()=>{defaultRange();S.tf='auto';S.ms=9;S.eqh=18;S.volh=8;S.ent=S.exi=S.lnk=S.grd=S.eq=1;
 ['ms','eqh','volh'].forEach(id=>{$(id).value=S[id==='ms'?'ms':id];$('l'+id).textContent=S[id==='ms'?'ms':id];});
 ['ent','exi','lnk','grd','eq'].forEach(id=>$(id).checked=true);refresh();};
$('rnd').onclick=()=>{const e=D.cfg.map((c,i)=>c.emb?i:-1).filter(i=>i>=0);S.cfg=e[Math.floor(Math.random()*e.length)];SYM=D.cfg[S.cfg].sym;refresh();};
$('exp').onclick=()=>{if(!D.cfg[S.cfg].emb){alert('Сделки этой конфигурации не встроены в страницу.');return;}const b=D.bars[SYM];const rows=(D.trades[S.cfg]||[]).map(t=>[b[t[0]].t,b[t[1]].t,t[2]>0?'LONG':'SHORT',t[6],t[3],t[4],t[5]].join(','));
 const blob=new Blob(['entry,exit,side,kind,entry_px,exit_px,pnl_rub\n'+rows.join('\n')],{type:'text/csv'});
 const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download='grid_trades_cfg'+S.cfg+'.csv';a.click();};
$('q').oninput=e=>{S.q=e.target.value;cfgTable();};
$('ff').onchange=e=>{S.ff=e.target.value;cfgTable();};
$('fs').onchange=e=>{S.fs=e.target.value;cfgTable();};
Array.prototype.forEach.call(document.querySelectorAll('#ct th'),th=>th.onclick=()=>{const k=th.dataset.k;if(S.sort===k)S.dir*=-1;else{S.sort=k;S.dir=-1;}cfgTable();});
window.addEventListener('resize',()=>{if(CUR)draw();});
S.cfg=D.cfg.reduce((bi,c,i)=>(c.emb&&c.net_te>D.cfg[bi].net_te)?i:bi,D.cfg.findIndex(c=>c.emb));SYM=D.cfg[S.cfg].sym;
defaultRange();refresh();
</script></body></html>'''
out = ROOT / 'grid_trades.html'
out.write_text(TPL.replace('__DATA__', json.dumps(DATA, ensure_ascii=False)), encoding='utf-8')
print('Готово:', out, '|', round(out.stat().st_size / 1024), 'КБ | конфигураций:', len(cfg),
      '| сделок всего:', sum(len(v) for v in TRADES.values()))
