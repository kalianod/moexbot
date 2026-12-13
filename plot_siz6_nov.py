#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Реальный график SiZ6 за ноябрь 2026: юрики, физики, накопления, действия.
Только чтение БД. Создаёт один автономный HTML (Plotly через CDN)."""
import sqlite3, json
from pathlib import Path
import pandas as pd

DB = Path(__file__).resolve().parent / 'futoi.db'
OUT = Path(__file__).resolve().parent / 'siz6_november.html'
SYM, A, B = 'SiZ6', '2026-11-01', '2026-12-01'
con = sqlite3.connect(DB)

cd = pd.read_sql_query("SELECT begin,open,high,low,close,volume FROM candles_cache "
    "WHERE symbol=? AND period='5min' AND begin>=? AND begin<? ORDER BY begin", con, params=[SYM,A,B])
tb = pd.read_sql_query("SELECT bar_ts,d_oi,vol,COALESCE(otc_suspect,0) otc,"
    "crowd_cum_long_num cl,crowd_cum_short_num cs FROM trubin_bars "
    "WHERE symbol=? AND tradedate>=? AND tradedate<?", con, params=[SYM,A,B])
wf = pd.read_sql_query("SELECT bar_ts,side,d_cnt,d_num,ratio,base_avg FROM trubin_whale_flow "
    "WHERE symbol=? AND tradedate>=? AND tradedate<? AND flag=1", con, params=[SYM,A,B])
dl = pd.read_sql_query("SELECT tradedate,d_fiz_long,d_fiz_short,d_fiz_long_num,d_fiz_short_num,"
    "d_yur_long,d_yur_short,d_oi,liquidity_case,crowd_long,crowd_short,is_clean FROM trubin_daily "
    "WHERE symbol=? AND tradedate>=? AND tradedate<? ORDER BY tradedate", con, params=[SYM,A,B])
con.close()
assert len(cd) > 0, 'нет свечей SiZ6 за ноябрь в candles_cache'

tb = tb.set_index('bar_ts'); wf_g = {k: v for k, v in wf.groupby('bar_ts')}
bars, marks = [], []
for i, r in enumerate(cd.itertuples(index=False)):
    t = tb.loc[r.begin] if r.begin in tb.index else None
    bars.append(dict(t=r.begin, o=float(r.open), h=float(r.high), l=float(r.low),
                     c=float(r.close), v=int(r.volume or 0),
                     cl=float(t.cl) if t is not None and pd.notna(t.cl) else None,
                     cs=float(t.cs) if t is not None and pd.notna(t.cs) else None))
    if r.begin in wf_g:
        for w in wf_g[r.begin].itertuples(index=False):
            marks.append(dict(i=i, t=r.begin, side=w.side, cnt=float(w.d_cnt), num=float(w.d_num),
                              ratio=None if pd.isna(w.ratio) else float(w.ratio),
                              base=None if pd.isna(w.base_avg) else float(w.base_avg)))
    if t is not None and int(t.otc) == 1:
        marks.append(dict(i=i, t=r.begin, side='otc', cnt=float(t.d_oi or 0), num=0, ratio=None, base=None))

day_first = {}
for i, b in enumerate(bars):
    day_first.setdefault(b['t'][:10], i)
events = []
for r in dl.itertuples(index=False):
    if not (r.crowd_long or r.crowd_short):
        continue
    side = 'long' if r.crowd_long else 'short'
    jur = (r.d_yur_short or 0) if side == 'long' else (r.d_yur_long or 0)
    act = ('Толпа в ЛОНГЕ, юрик набрал шорт → ждать пик, сценарий ШОРТ' if side == 'long'
           else 'Толпа в ШОРТЕ, юрик набрал лонг → ждать пик, сценарий ЛОНГ')
    if r.liquidity_case == 'B':
        act += ' · КЕЙС B: юрик закрыл свою сторону — ликвидности нет, вход не подтверждён'
    events.append(dict(day=r.tradedate, i=day_first.get(r.tradedate, 0), side=side,
        dir=('short' if side == 'long' else 'long'), act=act, case=r.liquidity_case,
        dnum=float(r.d_fiz_long_num if side == 'long' else r.d_fiz_short_num),
        dcnt=float(r.d_fiz_long if side == 'long' else r.d_fiz_short),
        jur=float(jur or 0), clean=int(r.is_clean or 0)))
for m in marks:
    if m['side'] in ('long', 'short'):
        events.append(dict(day=m['t'][:10], i=m['i'], side='whale_' + m['side'], dir=m['side'],
            act=('Скрытый юрик в ЛОНГЕ → ждать встряску вниз, вход в лонг по его стороне'
                 if m['side'] == 'long' else 'Скрытый юрик в ШОРТЕ → ждать встряску вверх, вход в шорт'),
            case=None, dnum=m['num'], dcnt=m['cnt'], jur=0, clean=1, ts=m['t']))
events.sort(key=lambda e: (e['day'], e['i']))

summary = dict(bars=len(bars), whale_long=sum(1 for m in marks if m['side'] == 'long'),
    whale_short=sum(1 for m in marks if m['side'] == 'short'),
    yur_long=sum(1 for m in marks if m['side'] == 'yur_long'),
    yur_short=sum(1 for m in marks if m['side'] == 'yur_short'),
    otc=sum(1 for m in marks if m['side'] == 'otc'), events=len(events), days=len(day_first))
print('=== СОБРАНО ИЗ БД ==='); print(json.dumps(summary, ensure_ascii=False, indent=1))
print('=== ДНИ С ФЛАГОМ ТОЛПЫ ===')
print(dl[(dl.crowd_long == 1) | (dl.crowd_short == 1)][['tradedate','d_fiz_long_num','d_fiz_short_num','d_yur_long','d_yur_short','liquidity_case','is_clean']].to_string(index=False))

TPL = r"""<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>SiZ6 · ноябрь 2026 · юрики, физики, накопления</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
:root{--ink:#070b14;--sf:#0d1524;--ov:#131e33;--ln:#1e2c47;--tx:#e8eefc;--dim:#93a3c0;
--bull:#00e5a0;--bear:#ff3b5c;--sig:#ffb020;--ent:#2f81ff;--ext:#ff4fd8;--jur:#8b5cf6;--info:#56ccf2}
*{box-sizing:border-box}body{margin:0;background:var(--ink);color:var(--tx);font:15px/1.55 Inter,system-ui,sans-serif}
*{scrollbar-width:thin;scrollbar-color:var(--ent) var(--sf)}
::-webkit-scrollbar{width:11px;height:11px}::-webkit-scrollbar-track{background:var(--sf)}
::-webkit-scrollbar-thumb{background:linear-gradient(180deg,var(--ent),var(--jur));border:2px solid var(--sf);border-radius:9px}
header{padding:18px 20px;border-bottom:1px solid var(--ln);background:linear-gradient(120deg,var(--ov),var(--sf))}
h1{margin:0 0 6px;font-size:24px;font-weight:900;letter-spacing:-.6px}
.k{font:700 11px/1 'JetBrains Mono',monospace;letter-spacing:.2em;color:var(--sig);text-transform:uppercase}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}
.chip{font:600 12px/1 'JetBrains Mono',monospace;padding:6px 10px;border:1px solid var(--ln);border-radius:8px;background:var(--sf);color:var(--dim)}
.chip b{color:var(--tx)}
.wrap{display:grid;grid-template-columns:minmax(0,1fr) 320px;gap:14px;padding:14px 20px 40px;max-width:1600px;margin:0 auto}
.card{background:linear-gradient(165deg,var(--ov),var(--sf));border:1px solid var(--ln);border-radius:14px}
.cscroll{overflow-x:auto;overflow-y:hidden;border-radius:12px}
#chart{height:720px;width:100%;min-width:320px}
body.wide .wrap{grid-template-columns:1fr}
body.wide aside.p{display:none}
.zbtns{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}
.zbtns button{padding:7px 4px;font-size:12px}
.p{padding:14px;position:sticky;top:14px;max-height:calc(100vh - 28px);overflow:auto}
h3{margin:0 0 10px;font:800 11px/1 'JetBrains Mono',monospace;letter-spacing:.16em;text-transform:uppercase;color:var(--sig)}
.c{margin-bottom:10px}.c label{display:flex;justify-content:space-between;font-size:12.5px;color:var(--dim);font-weight:600;margin-bottom:4px}
.c label b{color:var(--tx);font-family:'JetBrains Mono',monospace}
input[type=range]{width:100%;height:5px;-webkit-appearance:none;background:linear-gradient(90deg,var(--ent),var(--jur));border-radius:4px}
input[type=range]::-webkit-slider-thumb{-webkit-appearance:none;width:15px;height:15px;border-radius:50%;background:var(--tx);border:3px solid var(--ent);cursor:pointer}
select,button{width:100%;font:600 13px Inter,sans-serif;color:var(--tx);background:var(--sf);border:1px solid var(--ln);border-radius:9px;padding:8px 10px;cursor:pointer}
button:hover{border-color:var(--ent)}button.pri{background:linear-gradient(120deg,var(--ent),var(--jur));border:0;color:#fff}
.sw{display:flex;justify-content:space-between;align-items:center;font-size:12.5px;color:var(--dim);font-weight:600;padding:6px 0;cursor:pointer}
.sw input{display:none}.tr{width:38px;height:21px;border-radius:99px;background:var(--sf);border:1px solid var(--ln);position:relative}
.tr::after{content:"";position:absolute;left:2px;top:2px;width:15px;height:15px;border-radius:50%;background:var(--dim);transition:.2s}
.sw input:checked+.tr{border-color:var(--bull)}.sw input:checked+.tr::after{left:19px;background:var(--bull)}
.g{border-top:1px dashed var(--ln);margin-top:12px;padding-top:12px}
table{width:100%;border-collapse:collapse;font-size:13px;margin:0 20px 30px;max-width:1560px}
th{text-align:left;font:700 10.5px/1 'JetBrains Mono',monospace;letter-spacing:.14em;text-transform:uppercase;color:var(--sig);padding:9px 10px;border-bottom:1px solid var(--ln)}
td{padding:9px 10px;border-bottom:1px solid var(--ln);vertical-align:top}
.sw2{display:inline-block;width:30px;border-top-width:3px;vertical-align:middle;margin-right:7px}
.mono{font-family:'JetBrains Mono',monospace;font-size:12px}
.note{margin:0 20px 24px;color:var(--dim);font-size:12.5px;max-width:1100px}
@media(max-width:1000px){.wrap{grid-template-columns:1fr}.p{position:static;max-height:none}#chart{height:520px}}
</style></head><body>
<header><div class="k">MOEX · SiZ6 · USD/RUB · реальные данные из futoi.db</div>
<h1>Ноябрь 2026 · действия юриков и физиков, накопления, точки методики</h1>
<div class="chips" id="chips"></div></header>
<div class="wrap"><div class="card"><div class="cscroll" id="cscroll"><div id="chart"></div></div></div>
<aside class="card p">
<h3>Сценарий</h3>
<div class="c"><label>Точка</label><select id="ev"></select></div>
<div class="c"><label>Что рисовать</label><select id="mk"><option value="all">Всё</option><option value="v">Только вертикали</option><option value="h">Только уровни</option><option value="none">Нет</option></select></div>
<div class="c"><label>Стоп, б.п. <b id="lsl">90</b></label><input type="range" id="sl" min="10" max="320" step="5" value="90"></div>
<div class="c"><label>Тейк, б.п. <b id="ltp">220</b></label><input type="range" id="tp" min="20" max="700" step="5" value="220"></div>
<div class="c"><label>Удержание, баров <b id="lhd">12</b></label><input type="range" id="hd" min="1" max="60" value="12"></div>
<div class="g"><h3>Свечи</h3>
<div class="c"><label>Ширина тела <b id="lw">0.62</b></label><input type="range" id="w" min="0.15" max="0.94" step="0.01" value="0.62"></div>
<div class="c"><label>Фитиль, px <b id="lwk">1.6</b></label><input type="range" id="wk" min="0.6" max="5" step="0.1" value="1.6"></div>
<div class="c"><label>Насыщенность <b id="lop">0.82</b></label><input type="range" id="op" min="0.15" max="1" step="0.01" value="0.82"></div>
<div class="c"><label>Объём, % <b id="lvol">18</b></label><input type="range" id="vol" min="0" max="30" value="18"></div>
<div class="c"><label>Накопление, % <b id="lacc">16</b></label><input type="range" id="acc" min="0" max="30" value="16"></div>
<div class="c"><label>Меток на день, не более <b id="ltop">6</b></label><input type="range" id="top" min="1" max="30" value="6"></div>
<div class="c"><label>Порог заметности (набор/объём) <b id="lvis">0.50</b></label><input type="range" id="vis" min="0" max="0.9" step="0.05" value="0.5"></div>
<label class="sw">Сетка<input type="checkbox" id="grid" checked><span class="tr"></span></label>
<label class="sw">Лог-шкала<input type="checkbox" id="log"><span class="tr"></span></label>
<label class="sw">Маркеры<input type="checkbox" id="pts" checked><span class="tr"></span></label>
<label class="sw">Подписи<input type="checkbox" id="lbl" checked><span class="tr"></span></label>
</div>
<div class="g"><h3>Зум и полотно</h3>
<div class="zbtns"><button id="zxin">X +</button><button id="zxout">X −</button><button id="zall">Вся история</button>
<button id="zyin">Y +</button><button id="zyout">Y −</button><button id="zauto">Авто Y</button></div>
<div class="c" style="margin-top:10px"><label>Колесо мыши</label><select id="wheel"><option value="cartesian">Зум по обеим осям</option><option value="x">Только горизонталь</option><option value="y">Только вертикаль</option><option value="false">Выключено</option></select></div>
<div class="c"><label>Перетаскивание</label><select id="drag"><option value="pan">Панорама (сдвиг)</option><option value="zoom">Рамка зума</option><option value="select">Выделение областью</option></select></div>
<div class="c"><label>Ширина полотна, % экрана <b id="lwide">100</b></label><input type="range" id="wide" min="100" max="400" step="10" value="100"></div>
<label class="sw">Полоса навигации снизу<input type="checkbox" id="rs"><span class="tr"></span></label>
<label class="sw">Во всю ширину (скрыть панель)<input type="checkbox" id="fw"><span class="tr"></span></label>
</div>
<div class="g"><button class="pri" id="png">Скачать PNG</button>
<button style="margin-top:8px" id="fit">Вписать</button>
<button style="margin-top:8px" id="rst">Сброс</button></div>
</aside></div>
<table id="lg"><thead><tr><th>Элемент</th><th>Образец</th><th>Цвет</th><th>Стиль</th><th>Позиция</th></tr></thead><tbody></tbody></table>
<p class="note"><b>Действия</b> в аннотациях — это правила методики автора (ждать пик, входить по стороне юрика, кейс B = ликвидности нет), а не торговая рекомендация. Статистического подтверждения преимущества на проверенных данных не найдено — см. TRUBIN_VALIDATION.md.</p>
<script>const D=__DATA__;</script>
<script>
const B=D.bars,M=D.marks,E=D.events;
const C={bull:'#00e5a0',bear:'#ff3b5c',sig:'#ffb020',ent:'#2f81ff',ext:'#ff4fd8',jur:'#8b5cf6',info:'#56ccf2',dim:'#93a3c0',ln:'#1e2c47',sf:'#0d1524',tx:'#e8eefc'};
const $=i=>document.getElementById(i);
function rngOf(B){let lo=Infinity,hi=-Infinity;for(const b of B){if(b.l<lo)lo=b.l;if(b.h>hi)hi=b.h;}return (hi-lo)||1;}

const rgba=(h,a)=>{const n=parseInt(h.slice(1),16);return`rgba(${n>>16&255},${n>>8&255},${n&255},${a})`};
const S={w:.62,wk:1.6,op:.82,vol:18,acc:16,sl:90,tp:220,hd:12,mk:'all',grid:1,log:0,pts:1,lbl:1,ev:0,wide:100,rs:0,fw:0,wheel:'cartesian',drag:'pan',top:6,vis:0.5};
const CFG={responsive:true,displayModeBar:false,scrollZoom:'cartesian',doubleClick:'reset'};
$('chips').innerHTML=[['баров',D.summary.bars],['дней',D.summary.days],['скрытый юрик ↑',D.summary.whale_long],['скрытый юрик ↓',D.summary.whale_short],['обычный юрик ↑',D.summary.yur_long],['обычный юрик ↓',D.summary.yur_short],['OTC',D.summary.otc],['точек сценария',D.summary.events]].map(x=>`<span class="chip">${x[0]} <b>${x[1]}</b></span>`).join('');
$('ev').innerHTML=E.map((e,i)=>`<option value="${i}">${e.day} · ${e.side==='whale_long'?'скрытый ↑':e.side==='whale_short'?'скрытый ↓':'толпа '+(e.side==='long'?'↑':'↓')}</option>`).join('');
const LG=[['Свеча ↑','bull','toself','полигон (i±w, o/c)'],['Свеча ↓','bear','toself','полигон (i±w, o/c)'],
['Скрытый юрик LONG','jur','triangle-up','под low бара, whale_flow long flag=1'],['Скрытый юрик SHORT','ext','triangle-down','над high, whale_flow short flag=1'],
['Обычный юрик LONG','ent','square','ниже low, yur_long flag=1'],['Обычный юрик SHORT','sig','square','выше high, yur_short flag=1'],
['OTC-аномалия','info','circle','над high, otc_suspect=1'],['Вертикаль «Сигнал»','sig','dash 2px','первый бар дня с crowd-флагом'],
['Вертикаль «Вход»','ent','solid 2.6px','сигнал + 1 бар'],['Вертикаль «Выход»','ext','dashdot 2px','вход + удержание'],
['Горизонталь «Стоп»','bear','dot 1.9px','вход ∓ SL б.п.'],['Горизонталь «Тейк»','bull','dot 1.9px','вход ± TP б.п.'],
['Накопление лонг','bull','линия','crowd_cum_long_num, сброс в 00:00'],['Накопление шорт','bear','линия','crowd_cum_short_num']];
document.querySelector('#lg tbody').innerHTML=LG.map(r=>`<tr><td><b>${r[0]}</b></td><td><span class="sw2" style="border-top-style:${r[2].includes('dash')?'dashed':'solid'};border-top-color:${C[r[1]]}"></span></td><td class="mono">${C[r[1]]}</td><td class="mono">${r[2]}</td><td>${r[3]}</td></tr>`).join('');
function draw(){
 const src=M.filter(m=>{const v=B[m.i]&&B[m.i].v;return !v||(m.cnt/v)>=S.vis;});
 const byDay={}; src.forEach(m=>{(byDay[m.t.slice(0,10)]=byDay[m.t.slice(0,10)]||[]).push(m);});
 const MK=[]; Object.values(byDay).forEach(l=>{l.sort((a,b)=>Math.abs(b.cnt)-Math.abs(a.cnt)); MK.push(...l.slice(0,S.top));});
 const half=S.w/2,bx={u:[],d:[]},by={u:[],d:[]},wx={u:[],d:[]},wy={u:[],d:[]},vx=[],vy=[],vc=[],ht=[],clx=[],cly=[],csx=[],csy=[];
 B.forEach((b,i)=>{const up=b.c>=b.o,k=up?'u':'d';let o=b.o,c=b.c;if(Math.abs(c-o)<(B.__eps||(B.__eps=rngOf(B)*0.002)))c=o+(up?B.__eps:-B.__eps);
  bx[k].push(i-half,i+half,i+half,i-half,i-half,null);by[k].push(o,o,c,c,o,null);
  wx[k].push(i,i,null,i,i,null);wy[k].push(b.l,Math.min(o,c),null,Math.max(o,c),b.h,null);
  vx.push(i);vy.push(b.v);vc.push(up?rgba(C.bull,.45):rgba(C.bear,.45));
  ht.push(`${b.t}<br>O ${b.o} H ${b.h}<br>L ${b.l} C ${b.c}<br>Vol ${b.v.toLocaleString('ru')}<br>накопл ↑ ${b.cl??'—'} ↓ ${b.cs??'—'}`);
  clx.push(i);cly.push(b.cl);csx.push(i);csy.push(b.cs);});
 const T=[];
 ['u','d'].forEach(k=>{const col=k==='u'?C.bull:C.bear;
  T.push({type:'scatter',mode:'lines',x:wx[k],y:wy[k],line:{color:col,width:S.wk},hoverinfo:'skip',showlegend:false});
  T.push({type:'scatter',mode:'lines',x:bx[k],y:by[k],fill:'toself',fillcolor:rgba(col,S.op),line:{color:col,width:1},hoverinfo:'skip',showlegend:false});});
 T.push({type:'scatter',mode:'lines',x:vx,y:B.map(b=>b.c),line:{color:'rgba(0,0,0,0)',width:12},text:ht,hovertemplate:'%{text}<extra></extra>',showlegend:false});
 const vf=S.vol/100,af=S.acc/100;
 if(vf>0)T.push({type:'bar',x:vx,y:vy,yaxis:'y2',marker:{color:vc},width:S.w,hoverinfo:'skip',showlegend:false});
 if(af>0){T.push({type:'scatter',mode:'lines',x:clx,y:cly,yaxis:'y3',line:{color:C.bull,width:1.6},name:'накопл ↑',hovertemplate:'лонг %{y}<extra></extra>',showlegend:false});
  T.push({type:'scatter',mode:'lines',x:csx,y:csy,yaxis:'y3',line:{color:C.bear,width:1.6},name:'накопл ↓',hovertemplate:'шорт %{y}<extra></extra>',showlegend:false});}
 if(S.pts){const g={long:[],short:[],yur_long:[],yur_short:[],otc:[]};
  MK.forEach(m=>{const b=B[m.i];const R2=rngOf(B); const y={long:b.l-0.02*R2,short:b.h+0.02*R2,yur_long:b.l-0.045*R2,yur_short:b.h+0.045*R2,otc:b.h+0.07*R2}[m.side];
   g[m.side].push({x:m.i,y,t:`<b>${m.side}</b><br>${b.t}<br>контрактов ${m.cnt.toLocaleString('ru')}<br>счетов ${m.num}${m.ratio?'<br>на счёт '+m.ratio.toFixed(1)+' (база '+(m.base||0).toFixed(1)+')':''}`});});
  const st={long:['triangle-up',C.jur,13],short:['triangle-down',C.ext,13],yur_long:['square',C.ent,10],yur_short:['square',C.sig,10],otc:['circle',C.info,7]};
  Object.keys(g).forEach(k=>{if(!g[k].length)return;T.push({type:'scatter',mode:'markers',x:g[k].map(p=>p.x),y:g[k].map(p=>p.y),text:g[k].map(p=>p.t),
   hovertemplate:'%{text}<extra></extra>',marker:{symbol:st[k][0],color:st[k][1],size:st[k][2],line:{color:'#fff',width:.8}},showlegend:false});});}
 const sh=[],an=[];const e=E[S.ev];
 if(e){const sig=e.i,ent=Math.min(sig+1,B.length-1),ex=Math.min(ent+S.hd,B.length-1),px=B[ent].o,dir=e.dir==='long'?1:-1;
  const sl=px*(1-dir*S.sl/1e4),tp=px*(1+dir*S.tp/1e4);
  const V=(x,c,d,w)=>sh.push({type:'line',xref:'x',yref:'paper',x0:x,x1:x,y0:0,y1:1,line:{color:c,width:w,dash:d}});
  const H=(y,c,d,w)=>sh.push({type:'line',xref:'paper',yref:'y',x0:0,x1:1,y0:y,y1:y,line:{color:c,width:w,dash:d}});
  if(S.mk==='all'||S.mk==='v'){V(sig,C.sig,'dash',2);V(ent,C.ent,'solid',2.6);V(ex,C.ext,'dashdot',2);
   if(S.lbl){an.push({x:sig,y:1,yref:'paper',text:'СИГНАЛ',showarrow:false,bgcolor:C.sig,font:{size:10,color:'#04070e'},borderpad:3,yanchor:'bottom'});
    an.push({x:ent,y:.95,yref:'paper',text:'ВХОД '+(dir>0?'LONG':'SHORT'),showarrow:false,bgcolor:C.ent,font:{size:10,color:'#fff'},borderpad:3,yanchor:'bottom'});
    an.push({x:ex,y:.9,yref:'paper',text:'ВЫХОД',showarrow:false,bgcolor:C.ext,font:{size:10,color:'#fff'},borderpad:3,yanchor:'bottom'});
    an.push({x:sig,y:B[sig].l-60,text:e.act,showarrow:true,arrowhead:2,arrowcolor:C.sig,ax:0,ay:56,font:{size:10.5,color:C.tx},bgcolor:rgba(C.sf,.92),bordercolor:C.sig,borderwidth:1,borderpad:4,align:'left'});}}
  if(S.mk==='all'||S.mk==='h'){H(sl,C.bear,'dot',1.9);H(tp,C.bull,'dot',1.9);H(px,C.ent,'dashdot',1.2);
   if(S.lbl){[[sl,'СТОП '+sl.toFixed(0),C.bear],[tp,'ТЕЙК '+tp.toFixed(0),C.bull],[px,'ВХОД '+px.toFixed(0),C.ent]].forEach(a=>
    an.push({x:1,xref:'paper',y:a[0],text:a[1],showarrow:false,xanchor:'right',font:{size:10,color:a[2]},bgcolor:rgba(C.sf,.9),bordercolor:a[2],borderwidth:1,borderpad:3}));}}}
 const tv=[],tt=[];let last='';B.forEach((b,i)=>{const d=b.t.slice(0,10);if(d!==last){tv.push(i);tt.push(d.slice(8,10)+'.'+d.slice(5,7));last=d;}});
 const lo=Math.min(...B.map(b=>b.l)),hi=Math.max(...B.map(b=>b.h)),pad=(hi-lo)*.07;
 Plotly.react('chart',T,{paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:rgba(C.sf,.5),font:{family:'Inter',color:C.dim,size:11},
  margin:{l:10,r:78,t:16,b:34},dragmode:S.drag,hovermode:'closest',shapes:sh,annotations:an,showlegend:false,bargap:.15,
  hoverlabel:{bgcolor:'#131e33',bordercolor:C.ln,font:{family:'JetBrains Mono',size:11,color:C.tx}},
  xaxis:{type:'linear',tickvals:tv,ticktext:tt,showgrid:S.grid,gridcolor:rgba(C.ln,.8),zeroline:false,linecolor:C.ln,rangeslider:{visible:!!S.rs,height:.07}},
  yaxis:{domain:[vf+af+.03,1],type:S.log?'log':'linear',range:S.log?undefined:[lo-pad,hi+pad],side:'right',tickformat:(hi<100?',.2f':',.0f'),showgrid:S.grid,gridcolor:rgba(C.ln,.7),zeroline:false,linecolor:C.ln},
  yaxis2:{domain:[af+.015,af+vf],visible:false,fixedrange:true},
  yaxis3:{domain:[0,af],visible:false,fixedrange:true}},
  CFG);
}
function bind(id,k,f){const el=$(id);el.oninput=()=>{S[k]=el.type==='checkbox'?(el.checked?1:0):parseFloat(el.value);
 const l=$('l'+id);if(l)l.textContent=el.type==='checkbox'?'':(Number.isInteger(S[k])?S[k]:S[k].toFixed(2));draw();};}
['w','wk','op','vol','acc','sl','tp','hd','top','vis'].forEach(k=>bind(k,k));
['grid','log','pts','lbl'].forEach(k=>bind(k,k));
$('mk').onchange=e=>{S.mk=e.target.value;draw()};$('ev').onchange=e=>{S.ev=+e.target.value;draw()};
$('png').onclick=()=>Plotly.downloadImage('chart',{format:'png',width:2000,height:1100,filename:'siz6_nov'});
$('fit').onclick=()=>Plotly.relayout('chart',{'xaxis.autorange':true,'yaxis.autorange':true});
$('rst').onclick=()=>location.reload();
function zoom(ax,f){const gd=$('chart'),L=gd.layout&&gd.layout[ax];
 let r=L&&L.range;if(!r)r=gd._fullLayout&&gd._fullLayout[ax]&&gd._fullLayout[ax].range;if(!r)return;
 const a=r[0],b=r[1],c=(a+b)/2,h=(b-a)*f/2,o={};
 o[ax+'.range']=[c-h,c+h];o[ax+'.autorange']=false;Plotly.relayout(gd,o);}
$('zxin').onclick=()=>zoom('xaxis',.6);$('zxout').onclick=()=>zoom('xaxis',1/.6);
$('zyin').onclick=()=>zoom('yaxis',.6);$('zyout').onclick=()=>zoom('yaxis',1/.6);
$('zall').onclick=()=>Plotly.relayout('chart',{'xaxis.autorange':true});
$('zauto').onclick=()=>Plotly.relayout('chart',{'yaxis.autorange':true});
$('wheel').onchange=e=>{const v=e.target.value;CFG.scrollZoom=v==='false'?false:v;
 Plotly.react($('chart'),$('chart').data,$('chart').layout,CFG);};
$('drag').onchange=e=>{S.drag=e.target.value;Plotly.relayout('chart',{dragmode:S.drag});};
function setWide(){const k=S.wide/100,cw=$('cscroll').clientWidth||$('cscroll').getBoundingClientRect().width;
 $('chart').style.width=Math.max(320,Math.round(cw*k))+'px';Plotly.Plots.resize('chart');}
$('wide').oninput=e=>{S.wide=+e.target.value;$('lwide').textContent=S.wide;setWide();};
$('rs').onchange=e=>{S.rs=e.target.checked?1:0;Plotly.relayout('chart',{'xaxis.rangeslider.visible':!!S.rs});};
$('fw').onchange=e=>{S.fw=e.target.checked?1:0;document.body.classList.toggle('wide',!!S.fw);setTimeout(setWide,60);};
draw();setWide();
addEventListener('resize',()=>{Plotly.Plots.resize('chart');setWide();});
</script></body></html>"""
OUT.write_text(TPL.replace('__DATA__', json.dumps(dict(bars=bars, marks=marks, events=events, summary=summary), ensure_ascii=False)), encoding='utf-8')
print('\nГотово:', OUT, '| размер:', round(OUT.stat().st_size/1024), 'КБ')
