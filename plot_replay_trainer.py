#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Реплей-тренажёр SiZ6 с сентября: пошаговое открытие 5-мин свечей, разметка методики,
сделки по 1 контракту за клик, расчёт P&L/эквити/просадки, сохранение сессии. Только чтение БД."""
import json, sqlite3
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parent
import sys
SYM = sys.argv[1].upper() if len(sys.argv) > 1 else 'SiZ6'
con = sqlite3.connect(ROOT / 'futoi.db')
b = pd.read_sql_query("SELECT begin,open,high,low,close,volume FROM candles_cache "
    "WHERE symbol=? AND period='5min' AND begin>='2026-09-01' ORDER BY begin", con, params=[SYM]).reset_index(drop=True)
tb = pd.read_sql_query("SELECT bar_ts,d_oi FROM trubin_bars WHERE symbol=? AND tradedate>='2026-09-01'", con, params=[SYM]).set_index('bar_ts')
wf = pd.read_sql_query("SELECT bar_ts,side,d_cnt,d_num FROM trubin_whale_flow "
    "WHERE symbol=? AND flag=1 AND tradedate>='2026-09-01'", con, params=[SYM])
dl = pd.read_sql_query("SELECT tradedate,crowd_long,crowd_short,liquidity_case FROM trubin_daily "
    "WHERE symbol=? AND tradedate>='2026-09-01'", con, params=[SYM])
b = b.merge(tb, left_on='begin', right_index=True, how='left')
idx = {t: i for i, t in enumerate(b.begin)}
bars = [dict(t=r.begin, day=r.begin[:10], o=float(r.open), h=float(r.high), l=float(r.low),
             c=float(r.close), v=int(r.volume or 0), oi=float(r.d_oi) if pd.notna(r.d_oi) else 0.0)
        for r in b.itertuples(index=False)]
marks = [dict(i=idx[r.bar_ts], side=r.side, cnt=float(r.d_cnt), num=float(r.d_num))
         for r in wf.itertuples(index=False) if r.bar_ts in idx]
last = {}
for i, d in enumerate(b.begin.str[:10]): last[d] = i
crowd = [dict(i=last[r.tradedate], day=r.tradedate, side='long' if r.crowd_long else 'short', case=r.liquidity_case)
         for r in dl.itertuples(index=False) if (r.crowd_long or r.crowd_short) and r.tradedate in last]
con.close()
COSTS = {'SiZ6': 4.85, 'CRZ6': 1.57}; MULTS = {'SiZ6': 1.0, 'CRZ6': 1000.0}
DATA = dict(bars=bars, marks=marks, crowd=crowd, start=0, cost=COSTS[SYM], mult=MULTS[SYM])
TPL = r'''<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Реплей-тренажёр __SYM__ · сентябрь→</title>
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
.appnav{position:fixed;top:0;left:0;right:0;height:56px;z-index:80;display:flex;align-items:center;gap:6px;
 padding:0 14px;background:color-mix(in srgb,var(--sf) 90%,transparent);backdrop-filter:blur(14px);
 border-bottom:1px solid var(--ln);overflow-x:auto;white-space:nowrap}
.appnav .brand{font-weight:900;margin-right:8px}
.appnav .appitem{font:600 12px/1 Inter,sans-serif;color:var(--dim);padding:7px 9px;border-radius:8px}
.appnav .appitem.on{color:#04070e;background:linear-gradient(120deg,var(--bull),var(--otc));font-weight:800}
.appnav a{font:700 12.5px/1 Inter,sans-serif;color:var(--tx);text-decoration:none;padding:8px 11px;border-radius:8px;border:1px solid var(--ln);background:var(--ov)}
.appnav a:hover{border-color:var(--otc)}
.appnav .sp{flex:1}
#chartsec,#logsec,#legendsec{scroll-margin-top:70px}
header{padding:18px 22px 6px}
header .k{font:800 11px/1 Inter,sans-serif;letter-spacing:.18em;color:var(--otc);text-transform:uppercase}
header h1{margin:8px 0 4px;font-size:clamp(22px,3vw,34px);font-weight:900;letter-spacing:-.6px}
header p{margin:0;color:var(--dim);max-width:960px}
.wrap{display:grid;grid-template-columns:330px 1fr;gap:14px;padding:14px 22px}
.card{background:linear-gradient(180deg,var(--sf),var(--ov));border:1px solid var(--ln);border-radius:16px;overflow:hidden}
.p{padding:14px;position:sticky;top:70px;max-height:calc(100vh - 90px);overflow-y:auto}
.g{margin-bottom:14px;padding-bottom:12px;border-bottom:1px dashed var(--ln)}
.g h3{margin:0 0 8px;font:800 11px/1 Inter,sans-serif;letter-spacing:.14em;text-transform:uppercase;color:var(--dim)}
.c{margin:8px 0}
.c label{display:flex;justify-content:space-between;font:600 12px/1.3 Inter,sans-serif;margin-bottom:4px}
.c label b{color:var(--otc);font-variant-numeric:tabular-nums}
input[type=range]{width:100%;accent-color:var(--otc);height:22px}
input[type=date],select{width:100%;font:600 12px Inter,sans-serif;color:var(--tx);background:var(--sf);border:1px solid var(--ln);border-radius:9px;padding:7px 8px;color-scheme:dark}
.row{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.tg{display:flex;align-items:center;gap:8px;font:600 12px Inter,sans-serif;margin:6px 0;cursor:pointer}
.tg input{accent-color:var(--bull);width:16px;height:16px}
button{font:800 13px Inter,sans-serif;color:#04070e;background:linear-gradient(120deg,var(--bull),var(--otc));
 border:0;border-radius:10px;padding:11px 14px;cursor:pointer;margin:3px 3px 0 0}
button.ghost{background:var(--ov);color:var(--tx);border:1px solid var(--ln)}
button.buy{background:linear-gradient(120deg,var(--bull),#7ef0c8)}
button.sell{background:linear-gradient(120deg,var(--bear),#ff8fa3)}
button:hover{filter:brightness(1.12)}
button:disabled{opacity:.45;cursor:not-allowed}
.chips{display:flex;flex-wrap:wrap;gap:8px;padding:10px 14px}
.chip{font:700 12px Inter,sans-serif;padding:6px 10px;border-radius:999px;border:1px solid var(--ln);background:var(--ov)}
.chip b{color:var(--otc)}
.chip.pos b{color:var(--bull)}.chip.neg b{color:var(--bear)}
.cscroll{overflow-x:auto}
#chart{height:1400px;width:100%;min-width:320px}
h2{margin:20px 22px 8px;font-size:19px;font-weight:900}
h2 span{color:var(--dim);font-weight:600;font-size:13px}
.twrap{margin:0 22px 18px;max-height:380px;overflow:auto;border:1px solid var(--ln);border-radius:14px}
table{width:100%;border-collapse:collapse;font:600 12.5px Inter,sans-serif}
th{position:sticky;top:0;background:var(--ov);color:var(--otc);text-align:left;padding:9px 10px;border-bottom:1px solid var(--ln);z-index:2}
td{padding:7px 10px;border-bottom:1px solid color-mix(in srgb,var(--ln) 55%,transparent);white-space:nowrap;font-variant-numeric:tabular-nums}
tr:hover{background:color-mix(in srgb,var(--blue) 10%,transparent)}
.pos{color:var(--bull)}.neg{color:var(--bear)}
.note{margin:0 22px 22px;color:var(--dim);font-size:13px;max-width:1000px}
kbd{font:700 11px Inter,sans-serif;background:var(--ov);border:1px solid var(--ln);border-radius:6px;padding:2px 6px;color:var(--otc)}
@media(max-width:1000px){.wrap{grid-template-columns:1fr}.p{position:static;max-height:none}#chart{height:820px}}
</style></head><body>
<nav class="appnav"><span class="brand">🎮 Replay Trainer</span>
<span class="appitem">app</span><span class="appitem">📊 Таблица FIZ YUR</span><span class="appitem">🛡️ Хедж сигналы</span>
<span class="appitem">🤖 Trading Bot</span><span class="appitem">📖 FAQ</span><span class="appitem">🧩 Straddle Grid</span>
<span class="appitem">📈 Squeeze Bot</span><span class="appitem">🔧 Управление контрактами</span>
<span class="appitem">📊 VolumeAnalyze</span><span class="appitem">📈 moexmomentumbot sectors</span>
<span class="appitem">₿ momentumbot crypto</span><span class="appitem">📈 Trubin November</span>
<span class="appitem on">🎮 Replay __SYM__</span>
<span class="sp"></span><a href="#chartsec">График</a><a href="#logsec">Сделки</a><a href="#legendsec">Легенда</a></nav>
<header><div class="k">MOEX · __SYM__ · реплей с 01.09.2026 · без подглядывания</div>
<h1>Реплей-тренажёр: свеча за свечой, решения по разметке, 1 клик = 1 контракт</h1>
<p>Свечи открываются по одной (<kbd>Space</kbd>/<kbd>→</kbd> или кнопка). Метки методики появляются только вместе со своей свечой; флаг толпы — когда сутки дооткрыты до конца. Покупка/продажа исполняется по close открытой свечи; закрытие — FIFO по 1 контракту. P&L, эквити и просадка считаются страницей; сессия сохраняется в браузере.</p></header>
<div class="wrap" id="chartsec">
<aside class="card p">
<div class="g"><h3>Реплей</h3>
<button id="next">Свеча →</button><button id="back" class="ghost">← Назад</button>
<button id="play" class="ghost">Авто ▶</button>
<div class="c"><label>Интервал авто, мс <b id="lspd">600</b></label><input type="range" id="spd" min="100" max="2000" step="100" value="600"></div>
<div class="c"><label>Прыжок к дате</label><input type="date" id="jump"></div>
<button id="jumpb" class="ghost">Прыгнуть</button><button id="reset" class="ghost">Сброс сессии</button></div>
<div class="g"><h3>Сделки · 1 клик = 1 контракт</h3>
<button id="buy" class="buy">Купить 1 (B)</button><button id="sell" class="sell">Продать 1 (S)</button>
<button id="close1" class="ghost">Закрыть 1 (C)</button><button id="closeall" class="ghost">Закрыть всё (X)</button>
<div class="note" style="margin:8px 0 0">Комиссия: 1 ₽ брокер + 3.85 ₽ MOEX на сторону; круг 9.70 ₽ на контракт.</div></div>
<div class="g"><h3>Вид</h3>
<label class="tg"><input type="checkbox" id="follow" checked>Следовать за последней свечой</label>
<label class="tg"><input type="checkbox" id="autoy" checked>Авто-масштаб Y</label>
<div class="c"><label>Порог заметности <b id="lvis">0.20</b></label><input type="range" id="vis" min="0" max="0.9" step="0.05" value="0.2"></div>
<button id="v05" class="ghost">0.5</button><button id="v02" class="ghost">0.2</button><button id="v00" class="ghost">все</button>
<label class="tg"><input type="checkbox" id="dup" checked>Скрывать двусторонние бары</label>
<div class="c"><label>Меток на день ≤ <b id="lcap">6</b></label><input type="range" id="cap" min="1" max="30" value="6"></div>
<div class="c"><label>Размер меток <b id="lms">9</b></label><input type="range" id="ms" min="4" max="18" value="9"></div>
<div class="c"><label>Эквити, % <b id="leqh">16</b></label><input type="range" id="eqh" min="0" max="35" value="16"></div>
<div class="c"><label>Объём, % <b id="lvolh">6</b></label><input type="range" id="volh" min="0" max="25" value="6"></div></div>
<div class="g"><h3>Сессия</h3>
<button id="save" class="ghost">Сохранить</button><button id="load" class="ghost">Загрузить</button>
<button id="exp" class="ghost">Экспорт сделок CSV</button></div>
<div class="g"><h3>Клавиши</h3>
<div class="note" style="margin:0"><kbd>Space</kbd>/<kbd>→</kbd> свеча · <kbd>←</kbd> назад · <kbd>B</kbd> купить · <kbd>S</kbd> продать · <kbd>C</kbd> закрыть 1 · <kbd>X</kbd> закрыть всё · <kbd>P</kbd> авто · <kbd>F</kbd> следование</div></div>
</aside>
<div class="card"><div class="chips" id="chips"></div>
<div class="cscroll" id="cscroll"><div id="chart"></div></div></div>
</div>
<h2 id="logsec">Журнал сделок · <span>клик по строке — приблизить участок</span></h2>
<div class="twrap"><table id="lt"><thead><tr><th>вход</th><th>выход</th><th>сторона</th><th>вход</th><th>выход</th><th>P&L ₽</th><th>статус</th></tr></thead><tbody></tbody></table></div>
<h2 id="legendsec">Легенда · <span>разметка методики и мои сделки</span></h2>
<div class="twrap"><table><thead><tr><th>элемент</th><th>вид</th><th>смысл</th></tr></thead><tbody>
<tr><td>Скрытый юрик LONG / SHORT</td><td class="pos">▲</td>/<td class="neg">▼</td><td>много контрактов на мало счетов (Ф)</td></tr>
<tr><td>Обычный юрик LONG / SHORT</td><td class="pos">■</td>/<td class="neg">■</td><td>юрик доминирует на стороне (Ю)</td></tr>
<tr><td>OTC-аномалия</td><td style="color:var(--otc)">●</td><td>|ΔOI|/объём ≥ 2 при объёме ≥ 50</td></tr>
<tr><td>Толпа (сутки)</td><td style="color:var(--amber)">┆ вертикаль</td><td>Δсчетов физиков ≥ 1400; появляется в конце суток</td></tr>
<tr><td>Мой вход LONG / SHORT</td><td style="color:var(--blue)">▲</td>/<td style="color:var(--mag)">▼</td><td>клик «Купить/Продать 1» по close свечи</td></tr>
<tr><td>Моё закрытие</td><td style="color:var(--amber)">✕</td><td>FIFO-закрытие, цвет по знаку P&L</td></tr>
<tr><td>Эквити / объём</td><td style="color:var(--amber)">линия</td> / бары</td><td>накопленный P&L и объём бара</td></tr>
</tbody></table></div>
<p class="note">Исполнение по close открытой свечи; закрытие FIFO по 1 контракту; P&L закрытых сделок включает круг комиссии 9.70 ₽; плавающий P&L показан без комиссий. Метки и флаги не заглядывают вперёд: видно только то, что уже открыто реплеем.</p>
<script>const D=__DATA__;</script>
<script>
const C={bull:'#00e5a0',bear:'#ff3b5c',amber:'#ffb020',otc:'#22d3ee',mag:'#ff4fd8',blue:'#4f8cff',ln:'#20304a',dim:'#8fa3bd'};
const rgba=(h,a)=>{const n=parseInt(h.slice(1),16);return `rgba(${n>>16&255},${n>>8&255},${n&255},${a})`;};
const $=i=>document.getElementById(i);
const B=D.bars,N=B.length;
const S={t:D.start,vis:.2,cap:6,ms:9,follow:1,autoy:1,eqh:16,volh:6,spd:600,playing:0,dup:1};
let actions=[],ST=null,VR=[0,160],YR=null,timer=null,busy=false;
const dayFirst={},dayLast={};
B.forEach((b,i)=>{if(dayFirst[b.day]===undefined)dayFirst[b.day]=i;dayLast[b.day]=i;});
function fresh(){return {lots:[],closed:[],realized:0,eq:[],peak:0,dd:0};}
function unrl(i){return ST.lots.reduce((s,l)=>s+l.side*(B[i].c-l.px)*D.mult,0);}
function applyAt(i){actions.filter(a=>a.i===i).forEach(a=>{
 const px=B[i].c;
 if(a.k==='buy'||a.k==='sell'){const side=a.k==='buy'?1:-1;
  const opp=ST.lots.findIndex(l=>l.side===-side);
  if(opp>=0){const l=ST.lots.splice(opp,1)[0];
   ST.closed.push({ei:l.i,xi:i,side:l.side,epx:l.px,xpx:px,pnl:l.side*(px-l.px)*D.mult-2*D.cost});
   ST.realized+=ST.closed[ST.closed.length-1].pnl;}
  else ST.lots.push({i,px,side});}
 else if(a.k==='close1'){if(ST.lots.length){const l=ST.lots.shift();
   ST.closed.push({ei:l.i,xi:i,side:l.side,epx:l.px,xpx:px,pnl:l.side*(px-l.px)*D.mult-2*D.cost});
   ST.realized+=ST.closed[ST.closed.length-1].pnl;}}
 else if(a.k==='closeall'){while(ST.lots.length){const l=ST.lots.shift();
   ST.closed.push({ei:l.i,xi:i,side:l.side,epx:l.px,xpx:px,pnl:l.side*(px-l.px)*D.mult-2*D.cost});
   ST.realized+=ST.closed[ST.closed.length-1].pnl;}}});}
function pushEq(i){const e=ST.realized+unrl(i);ST.eq[i]=e;ST.peak=Math.max(ST.peak,e);ST.dd=Math.max(ST.dd,ST.peak-e);}
function rebuild(t){ST=fresh();for(let i=D.start;i<=t;i++){applyAt(i);pushEq(i);}S.t=t;}
function act(k){actions.push({i:S.t,k});applyAt(S.t);pushEq(S.t);after();}
function step(){if(S.t>=N-1){stop();return;}S.t++;applyAt(S.t);pushEq(S.t);if(S.follow){VR=[Math.max(0,S.t-160),S.t+6];YR=null;}after();}
function back(){if(S.t<=D.start)return;rebuild(S.t-1);if(S.follow){VR=[Math.max(0,S.t-160),S.t+6];YR=null;}after();}
function after(){chips();draw();log();if(actions.length%20===0)save(true);}
function chips(){const pos=ST.lots.reduce((s,l)=>s+l.side,0);const u=unrl(S.t);const eq=ST.realized+u;
 const wr=ST.closed.length?100*ST.closed.filter(c=>c.pnl>0).length/ST.closed.length:0;
 $('chips').innerHTML=[['свеча',B[S.t].t.slice(5,16)],['бар',S.t+'/'+(N-1)],['позиция',(pos>0?'+':'')+pos],
  ['реализ.',ST.realized.toFixed(0)+' ₽',ST.realized>=0],['плавающ.',u.toFixed(0)+' ₽',u>=0],
  ['эквити',eq.toFixed(0)+' ₽',eq>=0],['просадка',ST.dd.toFixed(0)+' ₽'],
  ['закрыто',ST.closed.length],['win',wr.toFixed(1)+'%'],['открыто',ST.lots.length]]
  .map(c=>`<span class="chip ${c[2]===true?'pos':c[2]===false?'neg':''}">${c[0]} <b>${c[1]}</b></span>`).join('');}
function revealedMarks(){const rv=B.slice(0,S.t+1).map(b=>b.v);
 let ms=D.marks.filter(m=>m.i<=S.t&&(m.cnt/Math.max(1,rv[m.i]))>=S.vis);
 if(S.dup){const dir={};ms.forEach(m=>{const d=dir[m.i]||(dir[m.i]={L:0,S:0});
  if(m.side==='long'||m.side==='yur_long')d.L=1;else d.S=1;});
  ms=ms.filter(m=>!(dir[m.i].L&&dir[m.i].S));}
 const by={};ms.forEach(m=>{const d=B[m.i].day;(by[d]=by[d]||[]).push(m);});
 let out=[];Object.values(by).forEach(l=>{l.sort((a,b)=>Math.abs(b.cnt)-Math.abs(a.cnt));out=out.concat(l.slice(0,S.cap));});
 return out;}
let pending=false;
function draw(){
 if(busy){pending=true;return;}busy=true;
 if(typeof Plotly==='undefined'){$('chips').innerHTML='<span class="chip neg">Plotly CDN не загрузился — при первом открытии нужна сеть</span>';busy=false;return;}
 const a=Math.max(0,Math.floor(VR[0])),b=Math.min(S.t,Math.ceil(VR[1]));
 if(b<a){busy=false;return;}
 const sl=B.slice(a,b+1),n=sl.length,vx=sl.map((_,i)=>a+i);
 const bu={x:[],y:[]},bd={x:[],y:[]},wu={x:[],y:[]},wd={x:[],y:[]},ht=[];
 const lo=Math.min(...sl.map(x=>x.l)),hi=Math.max(...sl.map(x=>x.h));
 const eps=(hi-lo)*0.002||1e-9,h=S.ms/40;
 sl.forEach((bb,k)=>{const i=a+k,up=bb.c>=bb.o,kk=up?bu:bd,w=up?wu:wd;let o=bb.o,c=bb.c;
  if(Math.abs(c-o)<eps)c=o+(up?eps:-eps);
  kk.x.push(i-h,i-h,i+h,i+h,i-h,null);kk.y.push(o,c,c,o,o,null);
  w.x.push(i,i,null);w.y.push(bb.l,bb.h,null);
  ht.push(`${bb.t}<br>O ${bb.o} H ${bb.h}<br>L ${bb.l} C ${bb.c}<br>V ${bb.v}`);});
 const T=[];
 T.push({type:'scatter',mode:'lines',x:vx,y:sl.map(x=>x.c),line:{color:'rgba(0,0,0,0)',width:14},hoverinfo:'text',text:ht,showlegend:false});
 [[wu,C.bull],[wd,C.bear]].forEach(([w,col])=>T.push({type:'scattergl',mode:'lines',x:w.x,y:w.y,line:{color:col,width:1.3},hoverinfo:'skip',showlegend:false}));
 [[bu,C.bull],[bd,C.bear]].forEach(([k,col])=>T.push({type:'scatter',mode:'lines',x:k.x,y:k.y,fill:'toself',fillcolor:rgba(col,.85),line:{color:col,width:1},hoverinfo:'skip',showlegend:false}));
 const vf=S.volh/100,ef=S.eqh/100;
 T.push({type:'bar',x:vx,y:sl.map(x=>x.v),yaxis:'y2',marker:{color:sl.map(x=>x.c>=x.o?rgba(C.bull,.5):rgba(C.bear,.5))},hoverinfo:'skip',showlegend:false});
 if(ef>0){const ex=[],ey=[];for(let i=D.start;i<=S.t;i++){if(ST.eq[i]!==undefined){ex.push(i);ey.push(ST.eq[i]);}}
  T.push({type:'scattergl',mode:'lines',x:ex,y:ey,yaxis:'y3',line:{color:C.amber,width:2},hovertemplate:'эквити %{y:.0f} ₽<extra></extra>',showlegend:false});}
 const ms=revealedMarks().filter(m=>m.i>=a&&m.i<=b);
 const STY={long:['triangle-up',C.bull,-1],short:['triangle-down',C.bear,1],yur_long:['square',C.bull,-1],yur_short:['square',C.bear,1],otc:['circle',C.otc,1]};
 const off=(hi-lo)*0.03||1;
 const g={};ms.forEach(m=>{(g[m.side]=g[m.side]||[]).push(m);});
 Object.keys(g).forEach(k=>{const st=STY[k];T.push({type:'scatter',mode:'markers',x:g[k].map(m=>m.i),
  y:g[k].map(m=>st[2]<0?B[m.i].l-off:B[m.i].h+off),marker:{symbol:st[0],color:st[1],size:S.ms,line:{color:'#04070e',width:1}},
  hovertemplate:k+' %{customdata}<extra></extra>',customdata:g[k].map(m=>m.cnt.toFixed(0)+' контр / '+m.num.toFixed(0)+' счет'),showlegend:false});});
 const myE=ST.closed.map(c=>({i:c.ei,px:c.epx,side:c.side})).concat(ST.lots.map(l=>({i:l.i,px:l.px,side:l.side}))).filter(x=>x.i>=a&&x.i<=b);
 const myX=ST.closed.filter(c=>c.xi>=a&&c.xi<=b);
 [[myE.filter(x=>x.side>0),'triangle-up',C.blue],[myE.filter(x=>x.side<0),'triangle-down',C.mag]].forEach(([arr,sy,col])=>{
  if(arr.length)T.push({type:'scatter',mode:'markers',x:arr.map(x=>x.i),y:arr.map(x=>x.px),marker:{symbol:sy,color:col,size:S.ms+2,line:{color:'#fff',width:1}},hovertemplate:'мой вход %{y}<extra></extra>',showlegend:false});});
 [[myX.filter(c=>c.pnl>0),C.bull],[myX.filter(c=>c.pnl<=0),C.bear]].forEach(([arr,col])=>{
  if(arr.length)T.push({type:'scatter',mode:'markers',x:arr.map(c=>c.xi),y:arr.map(c=>c.xpx),marker:{symbol:'x',color:col,size:S.ms+2},hovertemplate:'моё закрытие %{customdata:.0f} ₽<extra></extra>',customdata:arr.map(c=>c.pnl),showlegend:false});});
 const sh=[];
 Object.keys(dayFirst).forEach(d=>{const i=dayFirst[d];if(i>=a&&i<=b)sh.push({type:'line',xref:'x',yref:'paper',x0:i-.5,x1:i-.5,y0:0,y1:1,line:{color:rgba(C.ln,.9),width:1,dash:'dot'}});});
 D.crowd.forEach(c=>{if(c.i<=S.t&&c.i>=a&&c.i<=b)sh.push({type:'line',xref:'x',yref:'paper',x0:c.i,x1:c.i,y0:0,y1:1,line:{color:rgba(C.amber,.6),width:1.5,dash:'dash'}});});
 B.slice(a,b+1).forEach((bb,k)=>{if(Math.abs(bb.oi)/Math.max(1,bb.v)>=2&&bb.v>=50){const i=a+k;
  T.push({type:'scatter',mode:'markers',x:[i],y:[bb.h+off*1.8],marker:{symbol:'circle',color:C.otc,size:S.ms-1},hovertemplate:'OTC '+ (Math.abs(bb.oi)/bb.v).toFixed(1) +'<extra></extra>',showlegend:false});}});
 const pad=(hi-lo)*.06;
 const tv=[],tt=[];let last=null;
 sl.forEach((bb,k)=>{const i=a+k;if(bb.day!==last){tv.push(i);tt.push(bb.day.slice(8,10)+'.'+bb.day.slice(5,7));last=bb.day;}
  else if(k%Math.max(1,Math.round(n/30))===0){tv.push(i);tt.push(bb.t.slice(11,16));}});
 Plotly.react('chart',T,{paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:rgba('#0d1522',.5),
  font:{color:C.dim,family:'Inter'},margin:{l:10,r:78,t:20,b:34},dragmode:'pan',hovermode:'closest',shapes:sh,
  xaxis:{range:VR,tickvals:tv,ticktext:tt,showgrid:false,zeroline:false,linecolor:C.ln},
  yaxis:{domain:[ef+vf+.05,1],side:'right',tickformat:',.0f',range:YR||[lo-pad,hi+pad],showgrid:true,gridcolor:rgba(C.ln,.6),zeroline:false,linecolor:C.ln},
  yaxis2:{domain:[ef+.02,ef+vf],visible:false,fixedrange:true},
  yaxis3:{domain:[0,ef],visible:false,fixedrange:true}},
  {responsive:true,displayModeBar:false,scrollZoom:'cartesian',doubleClick:'reset'}).then(()=>{busy=false;if(pending){pending=false;draw();}});
}
function log(){const tb=$('lt').querySelector('tbody');
 const rows=ST.closed.map(c=>({ei:c.ei,xi:c.xi,side:c.side,epx:c.epx,xpx:c.xpx,pnl:c.pnl,open:false}))
  .concat(ST.lots.map(l=>({ei:l.i,xi:null,side:l.side,epx:l.px,xpx:null,pnl:null,open:true})));
 tb.innerHTML=rows.map(r=>`<tr data-i="${r.ei}" data-j="${r.xi===null?S.t:r.xi}"><td>${B[r.ei].t.slice(5,16)}</td>
  <td>${r.xi===null?'—':B[r.xi].t.slice(5,16)}</td><td class="${r.side>0?'pos':'neg'}">${r.side>0?'LONG':'SHORT'}</td>
  <td>${r.epx}</td><td>${r.xpx===null?'—':r.xpx}</td>
  <td class="${r.pnl===null?'':r.pnl>0?'pos':'neg'}">${r.pnl===null?'—':r.pnl.toFixed(0)}</td>
  <td>${r.open?'открыта':'закрыта'}</td></tr>`).join('');
 Array.prototype.forEach.call(tb.querySelectorAll('tr'),r=>r.onclick=()=>{const i=+r.dataset.i,j=+r.dataset.j;
  S.follow=0;$('follow').checked=false;VR=[Math.max(0,i-30),Math.min(N-1,j+30)];YR=null;draw();});}
function save(silent){localStorage.setItem('replay___SYMKEY__',JSON.stringify({t:S.t,actions}));if(!silent)chips();}
function load(){const s=localStorage.getItem('replay___SYMKEY__');if(!s){alert('Сохранённой сессии нет.');return;}
 const o=JSON.parse(s);actions=o.actions||[];rebuild(Math.min(o.t,N-1));VR=[Math.max(0,S.t-160),S.t+6];YR=null;after();}
function stop(){S.playing=0;if(timer){clearInterval(timer);timer=null;}$('play').textContent='Авто ▶';}
function play(){if(S.playing){stop();return;}S.playing=1;$('play').textContent='Пауза ⏸';timer=setInterval(step,S.spd);}
$('next').onclick=step;$('back').onclick=back;$('play').onclick=play;
$('buy').onclick=()=>act('buy');$('sell').onclick=()=>act('sell');
$('close1').onclick=()=>act('close1');$('closeall').onclick=()=>act('closeall');
$('reset').onclick=()=>{if(!confirm('Сбросить сессию и все сделки?'))return;actions=[];rebuild(D.start);VR=[0,160];YR=null;stop();after();};
$('jumpb').onclick=()=>{const d=$('jump').value;if(!d||dayFirst[d]===undefined){alert('Нет данных за эту дату.');return;}
 rebuild(dayFirst[d]);VR=[Math.max(0,S.t-160),S.t+6];YR=null;after();};
$('v05').onclick=()=>{S.vis=.5;$('vis').value=.5;$('lvis').textContent='0.50';draw();};
$('v02').onclick=()=>{S.vis=.2;$('vis').value=.2;$('lvis').textContent='0.20';draw();};
$('v00').onclick=()=>{S.vis=0;$('vis').value=0;$('lvis').textContent='0.00';draw();};
$('save').onclick=()=>save(false);$('load').onclick=load;
$('exp').onclick=()=>{const rows=ST.closed.map(c=>[B[c.ei].t,B[c.xi].t,c.side>0?'LONG':'SHORT',c.epx,c.xpx,c.pnl.toFixed(1)].join(','));
 const blob=new Blob(['entry,exit,side,entry_px,exit_px,pnl_rub\n'+rows.join('\n')],{type:'text/csv'});
 const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download='replay_trades.csv';a.click();};
[['vis','vis',2],['cap','cap',0],['ms','ms',0],['eqh','eqh',0],['volh','volh',0],['spd','spd',0]].forEach(([id,k,d])=>{
 $(id).oninput=e=>{S[k]=+e.target.value;$('l'+id).textContent=d?S[k].toFixed(d):S[k];if(k==='spd'&&S.playing){stop();play();}draw();};});
[['follow','follow'],['autoy','autoy'],['dup','dup']].forEach(([id,k])=>{$(id).onchange=e=>{S[k]=e.target.checked?1:0;if(k==='autoy'&&S.autoy)YR=null;draw();};});
document.addEventListener('keydown',e=>{if(/^(INPUT|SELECT|TEXTAREA)$/.test(e.target.tagName))return;
 if(e.code==='Space'||e.code==='ArrowRight'){e.preventDefault();step();}
 else if(e.code==='ArrowLeft'){e.preventDefault();back();}
 else if(e.key==='b'||e.key==='B')act('buy');else if(e.key==='s'||e.key==='S')act('sell');
 else if(e.key==='c'||e.key==='C')act('close1');else if(e.key==='x'||e.key==='X')act('closeall');
 else if(e.key==='p'||e.key==='P')play();else if(e.key==='f'||e.key==='F'){S.follow=S.follow?0:1;$('follow').checked=!!S.follow;}});
window.addEventListener('resize',()=>draw());
rebuild(D.start);VR=[0,160];after();
const el=$('chart');
if(el.on)el.on('plotly_relayout',ev=>{if(busy)return;
 let ch=false;
 if(ev['xaxis.range[0]']!==undefined){const a=ev['xaxis.range[0]'],b=ev['xaxis.range[1]'];
  if(Math.abs(a-VR[0])>1e-9||Math.abs(b-VR[1])>1e-9){VR=[a,b];ch=true;}}
 if(ev['yaxis.range[0]']!==undefined&&!S.autoy){const a=ev['yaxis.range[0]'],b=ev['yaxis.range[1]'];
  if(!YR||Math.abs(a-YR[0])>1e-9||Math.abs(b-YR[1])>1e-9){YR=[a,b];ch=true;}}
 if(ev['xaxis.autorange']){VR=[Math.max(0,S.t-160),S.t+6];ch=true;}
 if(ch)draw();});
</script></body></html>'''
out = ROOT / ('replay_trainer.html' if SYM == 'SiZ6' else f'replay_trainer_{SYM.lower()}.html')
out.write_text(TPL.replace('__DATA__', json.dumps(DATA, ensure_ascii=False))
    .replace('__SYM__', SYM).replace('__SYMKEY__', SYM.lower()), encoding='utf-8')
print('Готово:', out, '|', round(out.stat().st_size / 1024), 'КБ | баров:', len(bars),
      '| меток:', len(marks), '| дней толпы:', len(crowd))
