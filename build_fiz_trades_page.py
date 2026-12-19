#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
build_fiz_trades_page.py — автономная HTML-страница сделок «против толпы».

Данные: futoi.db (futoi_data FIZ + candles_cache 5min).
Симуляция всех вариантов выполняется в браузере, чтобы контролы были живыми.
Python отдаёт бары, сессии и эталонные счётчики для сверки.
"""
from __future__ import annotations
import argparse, json, sqlite3
from pathlib import Path
import numpy as np
import pandas as pd

from backtest_fiz_fade_tp import load, session_table, simulate, simulate_option
from fiz_tp_sweep import sweep, pick, TPS

BASE = Path(__file__).resolve().parent
DB = BASE / 'futoi.db'



def _clean(d):
    """[FIX nan] В JSON не должно быть NaN: pandas .where(..., None) на float-колонке
    возвращает NaN обратно, потому что dtype остаётся float64. Приводим явно."""
    out = []
    for r in d.to_dict('records'):
        o = {}
        for k, v in r.items():
            if v is None:
                o[k] = None
            elif isinstance(v, (bool, np.bool_)):
                o[k] = bool(v)
            elif isinstance(v, (int, np.integer)):
                o[k] = int(v)
            elif isinstance(v, (float, np.floating)):
                f = float(v)
                o[k] = f if np.isfinite(f) else None
            elif isinstance(v, str):
                o[k] = v
            else:
                o[k] = str(v)
        out.append(o)
    return out

def pack(sym):
    m = load(sym)
    if m.empty:
        return None, None
    c = sqlite3.connect(str(DB))
    k = pd.read_sql_query("SELECT begin, open, volume FROM candles_cache "
                          "WHERE symbol=? AND period='5min'", c, params=[sym])
    c.close()
    k['begin'] = pd.to_datetime(k['begin'], errors='coerce')
    m = m.merge(k, on='begin', how='left', suffixes=('', '_k'))
    m['open'] = pd.to_numeric(m['open'], errors='coerce').fillna(m['close'])
    m['volume'] = pd.to_numeric(m['volume'], errors='coerce').fillna(0)
    m = m.sort_values('dt').reset_index(drop=True)
    st = session_table(m)
    pos = {s: (g.index[0], g.index[-1]) for s, g in m.groupby('sess', sort=True)}
    sess = []
    for _, r in st.iterrows():
        bi, ei = pos[r['sess']]
        sess.append({'s': r['sess'], 'bi': int(bi), 'ei': int(ei),
                     'buy': round(float(r['buy_plus']), 1),
                     'sell': round(float(r['sell_plus']), 1)})
    blob = {'t': (m['dt'].astype('int64') // 10**9).tolist(),
            'o': [round(float(x)) for x in m['open']],
            'h': [round(float(x)) for x in m['high']],
            'l': [round(float(x)) for x in m['low']],
            'c': [round(float(x)) for x in m['close']],
            'v': [int(x) for x in m['volume']],
            'sessions': sess}
    return blob, (m, st)


def reference(m, st):
    """Эталон из проверенного Python-кода — для сверки с браузером."""
    ref = {}
    for col, d, lab in (('buy_plus', 'short', 'buy'), ('sell_plus', 'long', 'sell')):
        f = simulate(m, st, col, d, 200, 0, 3, 1.0, 10, False, 5.0)
        s = simulate(m, st, col, d, 200, 400, 3, 1.0, 10, False, 5.0)
        b = simulate_option(m, st, col, d, 200, 4, 400, 1.0, 5.0, 1.0, 10)
        # [FIX empty] при малом числе сессий сделок нет и DataFrame пустой,
        # колонки 'pnl' в нём не существует — суммировать нечего.
        def tot(d):
            return round(float(d['pnl'].sum())) if len(d) and 'pnl' in d.columns else 0
        ref[lab] = {'sessions': len(st),
                    'fut_nostop_n': len(f), 'fut_nostop_sum': tot(f),
                    'fut_sl400_n': len(s), 'fut_sl400_sum': tot(s),
                    'bin_n': len(b), 'bin_sum': tot(b)}
    return ref


HTML = r'''<!DOCTYPE html>
<html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>FUTOI · Сделки против толпы</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js" charset="utf-8"></script>
<style>
:root{--ink:#070b12;--sf:#0d1522;--ov:#121c2d;--ln:#20304a;--tx:#e8f0fb;--dim:#8fa3bd;
--bull:#00e5a0;--bear:#ff3b5c;--amber:#ffb020;--otc:#22d3ee;--mag:#ff4fd8;--blue:#4f8cff;--vio:#9d7bff}
html{background:var(--ink);color-scheme:dark}
*{box-sizing:border-box}
body{margin:0;background:var(--ink);color:var(--tx);font:14px/1.5 Inter,system-ui,sans-serif}
nav{position:fixed;top:0;left:0;right:0;height:56px;display:flex;align-items:center;gap:18px;
padding:0 18px;background:rgba(7,11,18,.94);border-bottom:1px solid var(--ln);z-index:50;backdrop-filter:blur(8px)}
nav .brand{font-weight:900;letter-spacing:-.03em;font-size:15px}
nav a{color:var(--dim);text-decoration:none;font-size:12px;font-weight:700}
nav a:hover,nav a.on{color:var(--tx)}
.wrap{padding:70px 18px 40px;max-width:1720px;margin:0 auto}
section{scroll-margin-top:70px}
.kicker{font-size:11px;text-transform:uppercase;letter-spacing:.18em;color:var(--dim);font-weight:800}
h1{font-size:26px;font-weight:900;letter-spacing:-.04em;margin:6px 0 4px}
h2{font-size:17px;font-weight:900;letter-spacing:-.03em;margin:0 0 10px}
.card{background:linear-gradient(180deg,var(--sf),var(--ov));border:1px solid var(--ln);
border-radius:16px;padding:14px}
.grid{display:grid;grid-template-columns:300px 1fr;gap:14px}
.side{position:sticky;top:70px;align-self:start;max-height:calc(100vh - 90px);overflow:auto}
.grp{padding:10px 0;border-bottom:1px dashed var(--ln)}
.grp:last-child{border:0}
.row{display:flex;justify-content:space-between;align-items:center;gap:8px;margin:7px 0}
.row label{color:var(--dim);font-size:12px;font-weight:700}
.row output{font-variant-numeric:tabular-nums;font-weight:800;font-size:12px}
select,input[type=number],input[type=date],input[type=text]{background:var(--ink);color:var(--tx);
border:1px solid var(--ln);border-radius:8px;padding:5px 7px;font:12px Inter,system-ui;width:100%}
input[type=range]{width:130px;accent-color:var(--blue)}
button{background:var(--ov);color:var(--tx);border:1px solid var(--ln);border-radius:9px;
padding:6px 10px;font:12px Inter,system-ui;font-weight:800;cursor:pointer}
button:hover{border-color:var(--blue)}
button.on{background:var(--blue);border-color:var(--blue);color:#04101f}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin:10px 0}
.chip{background:var(--ov);border:1px solid var(--ln);border-radius:11px;padding:7px 11px}
.chip b{display:block;font-size:17px;font-variant-numeric:tabular-nums;letter-spacing:-.02em}
.chip span{font-size:10px;text-transform:uppercase;letter-spacing:.13em;color:var(--dim);font-weight:800}
.pos b{color:var(--bull)}.neg b{color:var(--bear)}
table{width:100%;border-collapse:collapse;font-size:12px;font-variant-numeric:tabular-nums}
th,td{padding:6px 8px;border-bottom:1px solid var(--ln);text-align:right;white-space:nowrap}
th:first-child,td:first-child,th.l,td.l{text-align:left}
thead th{position:sticky;top:0;background:var(--ov);cursor:pointer;font-size:10px;
text-transform:uppercase;letter-spacing:.1em;color:var(--dim);z-index:2}
tbody tr:hover{background:#16233a}tbody tr.sel{background:#1d2f4d;outline:1px solid var(--blue)}
.scroll{max-height:420px;overflow:auto;border:1px solid var(--ln);border-radius:12px}
.note{color:var(--dim);font-size:12px;line-height:1.7}
.note b{color:var(--tx)}
.warn{border-left:3px solid var(--amber);padding-left:10px;margin:10px 0}
.bad{border-left:3px solid var(--bear);padding-left:10px;margin:10px 0}
::-webkit-scrollbar{width:10px;height:10px}
::-webkit-scrollbar-track{background:var(--ink)}
::-webkit-scrollbar-thumb{background:var(--ln);border-radius:6px}
::-webkit-scrollbar-thumb:hover{background:#2c4166}
.legend td:first-child{width:150px}
.g{display:inline-block;width:12px;height:12px;vertical-align:-2px;margin-right:6px}
@media(max-width:1000px){.grid{grid-template-columns:1fr}.side{position:static;max-height:none}}
</style></head><body>
<nav><span class="brand">FUTOI · Fade the crowd</span>
<a href="#chart" class="on">График</a><a href="#journal">Журнал</a>
<a href="#tpopt">Тейк</a><a href="#legend">Легенда</a><a href="#method">Методология</a>
<span style="margin-left:auto;color:var(--dim);font-size:11px" id="navinfo"></span></nav>
<div class="wrap">
<section id="chart"><div class="kicker">MOEX · futoi.db · fiz</div>
<h1>Сделки против толпы: вход на закрытии сессии</h1>
<div class="note">buy+ выше среднего прошлых дней → шорт/PUT; sell+ выше среднего → лонг/CALL.
Единицы: пункты SiZ6, <b>1 пункт = 1 ₽ на контракт</b> (MINSTEP=1.0, STEPPRICE=1.0, проверено на ISS).</div>
<div class="chips" id="chips"></div>
<div class="grid"><div class="card side">
<div class="grp"><div class="kicker">Инструмент и период</div>
<div class="row"><label>Символ</label><select id="sym"></select></div>
<div class="row"><label>С</label><input type="date" id="d0"></div>
<div class="row"><label>По</label><input type="date" id="d1"></div>
<div class="row"><button id="all">Весь срок</button><button id="last7">7 дней</button></div>
<div class="row"><label>Гранулярность</label><select id="gran">
<option value="1">5 мин</option><option value="3">15 мин</option>
<option value="12">1 час</option><option value="48">4 часа</option></select></div></div>
<div class="grp"><div class="kicker">Выплата</div>
<div class="row"><label>Вариант</label><select id="mode">
<option value="fut">Фьючерс</option><option value="bin">Бинарная эмуляция</option>
<option value="real">Реальный опцион</option></select></div>
<div class="row"><label>Тейк, п.</label><input type="range" id="tp" min="50" max="1200" step="50" value="200"><output id="tpo">200</output></div>
<div class="row" id="rsl"><label>Стоп, п. (0=нет)</label><input type="range" id="sl" min="0" max="1200" step="50" value="0"><output id="slo">0</output></div>
<div class="row"><label>Окно, сессий</label><input type="range" id="win" min="1" max="8" step="1" value="3"><output id="wino">3</output></div>
<div class="row" id="rprem"><label>Премия, ₽</label><input type="number" id="prem" value="400" step="50"></div>
<div class="row" id="rten"><label>Срок опциона, дн.</label><input type="number" id="ten" value="7" step="1"></div>
<div class="row" id="riv"><label>IV, %</label><input type="number" id="iv" value="13" step="0.5"></div>
<div class="row" id="rspr"><label>Спред опциона, ₽</label><input type="number" id="spr" value="27" step="1"></div>
<div class="row"><label>Издержки, п.</label><input type="number" id="cost" value="5" step="1"></div></div>
<div class="grp"><div class="kicker">Сигнал</div>
<div class="row"><label>Порог × среднее</label><input type="range" id="mult" min="0" max="2" step="0.1" value="1"><output id="multo">1.0</output></div>
<div class="row"><label>Разогрев, дней</label><input type="number" id="warm" value="10" step="1"></div>
<div class="row"><label>Сторона</label><select id="side">
<option value="both">обе</option><option value="buy">buy+ → шорт</option>
<option value="sell">sell+ → лонг</option></select></div></div>
<div class="grp"><div class="kicker">Панели, %</div>
<div class="row"><label>Цена</label><input type="range" id="h1" min="30" max="80" value="56"><output id="h1o">56</output></div>
<div class="row"><label>Счета</label><input type="range" id="h2" min="10" max="45" value="24"><output id="h2o">24</output></div>
<div class="row"><label>Эквити</label><input type="range" id="h3" min="10" max="45" value="20"><output id="h3o">20</output></div></div>
<div class="grp"><div class="kicker">Вид</div>
<div class="row"><button id="follow">Следить</button><button id="autoy" class="on">Авто-Y</button></div>
<div class="row"><button id="reset">Сброс (R)</button><button id="rnd">Случайная</button></div>
<div class="row"><button id="replay">Replay</button><button id="step">Шаг →</button></div>
<div class="row"><label>Курсор</label><input type="range" id="cur" min="0" max="100" value="100"></div>
<div class="note" id="rp"></div></div>
</div>
<div><div class="card"><div id="plot" style="height:760px"></div></div>
<div class="card" style="margin-top:14px"><div class="kicker">Сводка по вариантам · одинаковые сигналы</div>
<div class="scroll" style="max-height:230px"><table id="cmp"></table></div></div></div></div></section>

<section id="journal" style="margin-top:22px"><div class="card">
<h2>Журнал сделок</h2>
<div class="row" style="justify-content:flex-start;gap:8px;flex-wrap:wrap">
<input type="text" id="q" placeholder="поиск по дате / результату" style="width:230px">
<select id="fdir" style="width:150px"><option value="">все стороны</option>
<option value="short">шорт</option><option value="long">лонг</option></select>
<select id="fres" style="width:170px"><option value="">все исходы</option>
<option value="take">тейк</option><option value="stop">стоп</option>
<option value="timeout">по времени</option><option value="win">премия сохранена</option>
<option value="loss">премия сгорела</option></select>
<button id="csv">Экспорт CSV</button><button id="clr">Сброс фильтров</button>
<span class="note" id="cnt"></span></div>
<div class="scroll" style="margin-top:10px"><table id="tbl"></table></div>
<div class="note" id="embednote"></div></div></section>

<section id="tpopt" style="margin-top:22px"><div class="card">
<h2>Оптимизация тейка: выбор по train, проверка по test</h2>
<div class="row" style="justify-content:flex-start;gap:8px;flex-wrap:wrap">
<select id="swside" style="width:170px"></select>
<select id="swvar" style="width:210px"></select>
<button id="swapply">Применить лучший по train</button>
<span class="note" id="swcut"></span></div>
<div id="swplot" style="height:340px;margin-top:10px"></div>
<div id="maeplot" style="height:240px"></div>
<div class="kicker" style="margin-top:12px">Лучший тейк по train и его проверка</div>
<div class="scroll" style="max-height:220px"><table id="swpick"></table></div>
<div class="kicker" style="margin-top:12px">Полная сетка</div>
<div class="row" style="justify-content:flex-start;gap:8px">
<input type="text" id="swq" placeholder="поиск" style="width:200px">
<button id="swcsv">Экспорт CSV</button><span class="note" id="swcnt"></span></div>
<div class="scroll" style="max-height:320px"><table id="swtbl"></table></div>
<div class="note" id="swnote"></div></div></section>

<section id="legend" style="margin-top:22px"><div class="card">
<h2>Легенда</h2><div class="scroll" style="max-height:330px"><table class="legend" id="lg"></table></div></div></section>

<section id="method" style="margin-top:22px"><div class="card">
<h2>Методология и ограничения</h2><div class="note" id="mnote"></div></div></section>
</div>
<script>
const DATA=__DATA__, REF=__REF__, META=__META__, SW=__SWEEP__;
const $=id=>document.getElementById(id);
const CV=k=>getComputedStyle(document.documentElement).getPropertyValue(k).trim();
const nf=(x,d=0)=>x==null||!isFinite(x)?'—':x.toLocaleString('ru-RU',{minimumFractionDigits:d,maximumFractionDigits:d});
function erf(x){const s=x<0?-1:1;x=Math.abs(x);const t=1/(1+.3275911*x);
const y=1-((((1.061405429*t-1.453152027)*t+1.421413741)*t-.284496736)*t+.254829592)*t*Math.exp(-x*x);return s*y;}
const ncdf=x=>.5*(1+erf(x/Math.SQRT2));
function b76(F,K,T,sig,kind){if(T<=0||sig<=0)return Math.max(0,kind==='C'?F-K:K-F);
const v=sig*Math.sqrt(T),d1=(Math.log(F/K)+.5*v*v)/v,d2=d1-v;
return kind==='C'?F*ncdf(d1)-K*ncdf(d2):K*ncdf(-d2)-F*ncdf(-d1);}
function wilson(k,n){if(!n)return[NaN,NaN];const z=1.96,p=k/n,d=1+z*z/n;
const c=(p+z*z/(2*n))/d,h=z*Math.sqrt(p*(1-p)/n+z*z/(4*n*n))/d;return[Math.max(0,c-h),Math.min(1,c+h)];}
function boot(v,B=3000){if(v.length<3)return[NaN,NaN];const m=[];
for(let b=0;b<B;b++){let s=0;for(let i=0;i<v.length;i++)s+=v[Math.floor(Math.random()*v.length)];m.push(s/v.length);}
m.sort((a,b)=>a-b);return[m[Math.floor(.025*B)],m[Math.floor(.975*B)]];}

function params(){return{mode:$('mode').value,tp:+$('tp').value,sl:+$('sl').value,
window:+$('win').value,prem:+$('prem').value,ten:+$('ten').value,iv:+$('iv').value/100,
spr:+$('spr').value,cost:+$('cost').value,mult:+$('mult').value,warm:+$('warm').value,
side:$('side').value};}

function sim(sym,p,side){
const S=DATA[sym],ss=S.sessions,dir=side==='buy'?'short':'long',
kind=side==='buy'?'P':'C',col=side==='buy'?'buy':'sell',out=[];
for(let i=0;i<ss.length;i++){
 if(i<p.warm)continue;
 let sum=0;for(let j=0;j<i;j++)sum+=ss[j][col];
 const avg=sum/i, val=ss[i][col];
 if(val<=avg*p.mult)continue;
 const st=ss[i].ei, en=ss[Math.min(i+p.window,ss.length-1)].ei, F0=S.c[st];
 let hit=false,slhit=false,jx=en,reason='timeout',amb=0,mae=0,mfe=0;
 const K=Math.round(F0/500)*500, T0=p.ten/365, half=p.spr/2;
 const ask=b76(F0,K,T0,p.iv,kind)+half;
 for(let j=st+1;j<=en;j++){
  const hi=S.h[j],lo=S.l[j];
  const fav=dir==='short'?F0-lo:hi-F0, adv=dir==='short'?hi-F0:F0-lo;
  if(fav>mfe)mfe=fav; if(adv>mae)mae=adv;
  const tpHit=dir==='short'?lo<=F0-p.tp:hi>=F0+p.tp;
  const slHit=p.mode==='fut'&&p.sl>0&&(dir==='short'?hi>=F0+p.sl:lo<=F0-p.sl);
  if(tpHit&&slHit){amb++;slhit=true;jx=j;reason='stop';break;}
  if(slHit){slhit=true;jx=j;reason='stop';break;}
  if(tpHit){hit=true;jx=j;reason='take';break;}
 }
 let pnl,px,extra={};
 if(p.mode==='fut'){
  px=reason==='take'?(dir==='short'?F0-p.tp:F0+p.tp)
    :reason==='stop'?(dir==='short'?F0+p.sl:F0-p.sl):S.c[jx];
  pnl=(dir==='short'?F0-px:px-F0)-p.cost;
 }else if(p.mode==='bin'){
  reason=hit?'win':'loss';px=hit?(dir==='short'?F0-p.tp:F0+p.tp):S.c[jx];
  pnl=(hit?p.tp*p.unit:-p.prem)-p.cost*p.unit;
 }else{
  const el=(S.t[jx]-S.t[st])/86400, Tx=Math.max(0,T0-el/365);
  const Fx=hit?(dir==='short'?F0-p.tp:F0+p.tp):S.c[jx];
  const bid=Math.max(0,b76(Fx,K,Tx,p.iv,kind)-half);
  pnl=bid-ask;px=Fx;reason=hit?'win':'loss';
  extra={K,ask:Math.round(ask),bid:Math.round(bid),days:+el.toFixed(2)};
 }
 out.push({i:out.length,sess:ss[i].s,side:dir,kind,val,avg,entry:F0,exit:px,
  st,en:jx,pnl,reason,mae,mfe,amb,...extra});
}
return out;}

function allTrades(sym,p){
 p.unit=META.unit[sym]||1;
 let a=[];
 if(p.side!=='sell')a=a.concat(sim(sym,p,'buy'));
 if(p.side!=='buy')a=a.concat(sim(sym,p,'sell'));
 a.sort((x,y)=>x.st-y.st);a.forEach((t,i)=>t.i=i);
 return a;}

let SYM=null,GRAN=1,AG=null,IMAP=null,TR=[],SEL=null,FOLLOW=false,AUTOY=true,
    REPLAY=false,CUR=1,BUSY=false,SORT={k:'i',d:1};

function aggregate(sym,g){
 const S=DATA[sym],n=S.c.length,ag={t:[],o:[],h:[],l:[],c:[],v:[],idx:[]},imap=new Array(n);
 for(let i=0;i<n;i+=g){const e=Math.min(i+g,n);let hi=-1e18,lo=1e18,v=0;
  for(let j=i;j<e;j++){if(S.h[j]>hi)hi=S.h[j];if(S.l[j]<lo)lo=S.l[j];v+=S.v[j];imap[j]=ag.c.length;}
  ag.t.push(S.t[i]);ag.o.push(S.o[i]);ag.h.push(hi);ag.l.push(lo);ag.c.push(S.c[e-1]);ag.v.push(v);ag.idx.push(i);}
 return{ag,imap};}

function range(){const S=DATA[SYM];
 const d0=$('d0').value?Date.parse($('d0').value+'T00:00:00Z')/1000:S.t[0];
 const d1=$('d1').value?Date.parse($('d1').value+'T23:59:59Z')/1000:S.t[S.t.length-1];
 let a=0,b=S.t.length-1;
 while(a<b&&S.t[a]<d0)a++; while(b>a&&S.t[b]>d1)b--;
 return[a,b];}

function draw(){
 if(BUSY)return;BUSY=true;
 const S=DATA[SYM],[a,b]=range();
 const cut=REPLAY?Math.floor(a+(b-a)*CUR):b;
 const {ag,imap}=aggregate(SYM,GRAN);AG=ag;IMAP=imap;
 let ia=imap[a],ib=imap[Math.min(cut,b)];
 if(ib-ia>800){const st=Math.ceil((ib-ia)/800);
  const s2={t:[],o:[],h:[],l:[],c:[],v:[],idx:[]};
  for(let i=ia;i<=ib;i+=st){const e=Math.min(i+st,ib+1);let hi=-1e18,lo=1e18,v=0;
   for(let j=i;j<e;j++){if(ag.h[j]>hi)hi=ag.h[j];if(ag.l[j]<lo)lo=ag.l[j];v+=ag.v[j];}
   s2.t.push(ag.t[i]);s2.o.push(ag.o[i]);s2.h.push(hi);s2.l.push(lo);s2.c.push(ag.c[e-1]);s2.v.push(v);s2.idx.push(ag.idx[i]);}
  AG=s2;const m2=new Array(S.c.length);for(let k=0;k<S.c.length;k++)m2[k]=Math.min(s2.idx.length-1,Math.floor(imap[k]/st));IMAP=m2;
  ia=0;ib=AG.c.length-1;}
 const X=[],TXT=[],O=[],H=[],L=[],C=[],V=[];
 for(let i=ia;i<=ib;i++){X.push(i);O.push(AG.o[i]);H.push(AG.h[i]);L.push(AG.l[i]);C.push(AG.c[i]);V.push(AG.v[i]);
  TXT.push(new Date(AG.t[i]*1000).toISOString().slice(0,16).replace('T',' '));}
 const eps=(Math.max(...H)-Math.min(...L))*0.002||1;
 const bt=[],bb=[],up=[],dn=[];
 for(let i=0;i<X.length;i++){const o=O[i],c=C[i];
  let lo=Math.min(o,c),hi=Math.max(o,c);
  if(hi-lo<eps){const m=(hi+lo)/2;lo=m-eps/2;hi=m+eps/2;}
  (c>=o?up:dn).push([X[i],lo,hi]);}
 const traces=[];
 const mk=(arr,col)=>{const x=[],y=[];arr.forEach(([xi,lo,hi])=>{
   x.push(xi-.32,xi+.32,xi+.32,xi-.32,null);y.push(lo,lo,hi,hi,null);});
  traces.push({type:'scatter',mode:'lines',x,y,fill:'toself',fillcolor:col,line:{width:0},
   hoverinfo:'skip',showlegend:false,yaxis:'y'});};
 mk(up,CV('--bull'));mk(dn,CV('--bear'));
 const wx=[],wy=[];for(let i=0;i<X.length;i++){wx.push(X[i],X[i],null);wy.push(L[i],H[i],null);}
 traces.push({type:'scatter',mode:'lines',x:wx,y:wy,line:{color:CV('--dim'),width:1},
  hoverinfo:'skip',showlegend:false,yaxis:'y'});
 traces.push({type:'scatter',mode:'lines',x:X,y:C,line:{color:'rgba(0,0,0,0)',width:14},
  text:TXT.map((t,i)=>`${t}<br>O ${nf(O[i])} H ${nf(H[i])} L ${nf(L[i])} C ${nf(C[i])}<br>объём ${nf(V[i])}`),
  hovertemplate:'%{text}<extra></extra>',showlegend:false,yaxis:'y'});
 const ss=DATA[SYM].sessions;
 const bx=[],by=[],sx=[],sy=[],bt2=[],st2=[];
 ss.forEach(s=>{if(s.bi<a||s.bi>cut)return;const xi=IMAP[s.bi];
  bx.push(xi);by.push(s.buy);sx.push(xi);sy.push(-s.sell);
  bt2.push(new Date(S.t[s.bi]*1000).toISOString().slice(0,10));});
 traces.push({type:'bar',x:bx,y:by,marker:{color:CV('--bull')},name:'buy+ счетов',
  text:bt2,hovertemplate:'%{text}<br>открыто лонг-счетов %{y}<extra></extra>',yaxis:'y2'});
 traces.push({type:'bar',x:sx,y:sy,marker:{color:CV('--bear')},name:'sell+ счетов',
  text:bt2,hovertemplate:'%{text}<br>открыто шорт-счетов %{customdata}<extra></extra>',
  customdata:sy.map(v=>-v),yaxis:'y2'});
 const shown=TR.filter(t=>t.st<=cut);
 const ex=[],ey=[],ec=[],et=[],nx=[],ny=[],nc=[],nt=[],lx=[],ly=[],lc=[];
 shown.forEach(t=>{const xi=IMAP[t.st],xj=IMAP[t.en],col=t.pnl>=0?CV('--bull'):CV('--bear');
  ex.push(xi);ey.push(t.entry);ec.push(col);
  et.push(`${t.sess} · ${t.side==='short'?'ШОРТ':'ЛОНГ'}<br>открыто ${nf(t.val)} при среднем ${nf(t.avg,1)}<br>вход ${nf(t.entry)} → выход ${nf(t.exit)}<br>итог ${nf(t.pnl,1)} · ${t.reason}<br>MAE ${nf(t.mae)} MFE ${nf(t.mfe)}`);
  nx.push(xj);ny.push(t.exit);nc.push(col);
  nt.push(`выход ${t.sess}<br>${t.reason} · ${nf(t.pnl,1)}`);
  lx.push(xi,xj,null);ly.push(t.entry,t.exit,null);lc.push(col);});
 traces.push({type:'scatter',mode:'lines',x:lx,y:ly,line:{color:CV('--blue'),width:1},
  opacity:.5,hoverinfo:'skip',showlegend:false,yaxis:'y'});
 traces.push({type:'scatter',mode:'markers',x:ex,y:ey,
  marker:{symbol:'diamond',size:9,color:CV('--amber'),line:{color:CV('--tx'),width:1.4}},
  text:et,hovertemplate:'%{text}<extra></extra>',name:'вход',yaxis:'y'});
 traces.push({type:'scatter',mode:'markers',x:nx,y:ny,
  marker:{symbol:'circle',size:8,color:nc,line:{color:CV('--ink'),width:1}},
  text:nt,hovertemplate:'%{text}<extra></extra>',name:'выход',yaxis:'y'});
 let cum=0;const qx=[],qy=[],qt=[];
 shown.slice().sort((p,q)=>p.en-q.en).forEach(t=>{cum+=t.pnl;qx.push(IMAP[t.en]);qy.push(cum);
  qt.push(`${t.sess}<br>накоплено ${nf(cum,1)}`);});
 traces.push({type:'scattergl',mode:'lines',x:qx,y:qy,line:{color:CV('--otc'),width:2},
  text:qt,hovertemplate:'%{text}<extra></extra>',name:'эквити',yaxis:'y3'});
 const shapes=[];
 ss.forEach(s=>{if(s.bi<a||s.bi>cut)return;
  shapes.push({type:'line',x0:IMAP[s.bi],x1:IMAP[s.bi],yref:'paper',y0:0,y1:1,
   line:{color:'rgba(143,163,189,.18)',width:1,dash:'dot'}});});
 const p=params();
 const h1=+$('h1').value/100,h2=+$('h2').value/100,h3=+$('h3').value/100,tot=h1+h2+h3;
 const H1=h1/tot,H2=h2/tot,H3=h3/tot;
 const lay={paper_bgcolor:CV('--sf'),plot_bgcolor:CV('--sf'),
  font:{color:CV('--tx'),family:'Inter,system-ui',size:11},
  margin:{l:62,r:62,t:14,b:34},showlegend:false,hovermode:'closest',
  dragmode:'pan',bargap:.25,
  xaxis:{domain:[0,1],anchor:'y3',rangeslider:{visible:false},gridcolor:'rgba(32,48,74,.5)',
   tickvals:X.filter((_,i)=>i%Math.max(1,Math.floor(X.length/9))===0),
   ticktext:X.filter((_,i)=>i%Math.max(1,Math.floor(X.length/9))===0).map(i=>TXT[i].slice(5,16)),
   range:[ia-.5,ib+.5]},
  yaxis:{domain:[1-H1,1],title:'цена',gridcolor:'rgba(32,48,74,.5)',fixedrange:!AUTOY},
  yaxis2:{domain:[H3,1-H1-.03],title:'счета',gridcolor:'rgba(32,48,74,.35)',fixedrange:false},
  yaxis3:{domain:[0,H3-.03],title:'эквити',gridcolor:'rgba(32,48,74,.35)',fixedrange:false},
  shapes};
 Plotly.react('plot',traces,lay,{displayModeBar:false,responsive:true,scrollZoom:true,
  doubleClick:'reset'}).then(()=>{BUSY=false;});
 $('navinfo').textContent=`${SYM} · баров ${nf(cut-a+1)} из ${nf(b-a+1)} · сделок ${shown.length}`;
 $('rp').textContent=REPLAY?`Replay: курсор ${Math.round(CUR*100)}%, видно сделок ${shown.length} из ${TR.length}`:'Replay выключен';
 renderTable(shown);renderChips(shown);
}

function renderChips(sh){
 const s=sh.reduce((a,t)=>a+t.pnl,0),n=sh.length,
 w=sh.filter(t=>t.pnl>0).length;
 const v=sh.map(t=>t.pnl),[lo,hi]=boot(v);
 const k=sh.filter(t=>t.reason==='take'||t.reason==='win').length;
 const [wl,wh]=wilson(k,n);
 const cur=p.mode==='fut'?'п.':'₽';
 const items=[['сделок',nf(n),''],['итог',nf(s,1)+' '+cur,s>=0?'pos':'neg'],
  ['на сделку',n?nf(s/n,1):'—',s>=0?'pos':'neg'],
  ['интервал',n?`${nf(lo,1)} … ${nf(hi,1)}`:'—',''],
  ['прибыльных',n?`${w}/${n}`:'—',''],
  ['цель достигнута',n?`${nf(100*k/n,1)}%`:'—',''],
  ['интервал доли',n?`${nf(100*wl,1)}–${nf(100*wh,1)}%`:'—',''],
  ['худшая',n?nf(Math.min(...v),1):'—','neg']];
 $('chips').innerHTML=items.map(([l,val,c])=>`<div class="chip ${c}"><b>${val}</b><span>${l}</span></div>`).join('');
}

const COLS=[['i','#','l'],['sess','сессия','l'],['side','сторона','l'],['val','открыто',''],
 ['avg','среднее',''],['entry','вход',''],['exit','выход',''],['pnl','итог',''],
 ['reason','исход','l'],['mae','MAE',''],['mfe','MFE',''],['amb','неоднозн.','']];
function renderTable(sh){
 const q=$('q').value.toLowerCase(),fd=$('fdir').value,fr=$('fres').value;
 let r=sh.filter(t=>(!fd||t.side===fd)&&(!fr||t.reason===fr)&&
  (!q||(t.sess+' '+t.reason+' '+t.side).toLowerCase().includes(q)));
 r=r.slice().sort((a,b)=>{const k=SORT.k,x=a[k],y=b[k];
  return (typeof x==='string'?x.localeCompare(y):(x-y))*SORT.d;});
 $('tbl').innerHTML='<thead><tr>'+COLS.map(([k,l,c])=>
  `<th class="${c}" data-k="${k}">${l}${SORT.k===k?(SORT.d>0?' ▲':' ▼'):''}</th>`).join('')+'</tr></thead><tbody>'+
  r.map(t=>`<tr data-i="${t.i}" class="${SEL===t.i?'sel':''}">`+COLS.map(([k,l,c])=>{
   let v=t[k];
   if(k==='side')v=t.side==='short'?'шорт':'лонг';
   else if(k==='pnl')return `<td class="${t.pnl>=0?'':''}" style="color:${t.pnl>=0?CV('--bull'):CV('--bear')}">${nf(t.pnl,1)}</td>`;
   else if(typeof v==='number')v=nf(v,k==='avg'?1:0);
   return `<td class="${c}">${v}</td>`;}).join('')+'</tr>').join('')+'</tbody>';
 $('cnt').textContent=`показано ${r.length} из ${sh.length}`;
 $('tbl').querySelectorAll('thead th').forEach(th=>th.onclick=()=>{
  const k=th.dataset.k;SORT.d=SORT.k===k?-SORT.d:1;SORT.k=k;draw();});
 $('tbl').querySelectorAll('tbody tr').forEach(tr=>tr.onclick=()=>{
  SEL=+tr.dataset.i;const t=TR[SEL];
  const ia=IMAP[t.st],ib=IMAP[t.en];
  Plotly.relayout('plot',{'xaxis.range':[ia-12,ib+12]});draw();});
}

function comparison(){
 const p=params(),rows=[];
 const modes=[['fut','Фьючерс без стопа',{sl:0}],['fut','Фьючерс стоп 400',{sl:400}],
  ['bin','Бинарная эмуляция',{}],['real','Реальный опцион',{}]];
 modes.forEach(([m,label,ov])=>{
  const q={...p,...ov,mode:m,side:'both'};
  const t=allTrades(SYM,q),n=t.length,s=t.reduce((a,x)=>a+x.pnl,0);
  const [lo,hi]=boot(t.map(x=>x.pnl));
  rows.push({label,n,s,per:n?s/n:NaN,lo,hi,unit:m==='fut'?'п.':'₽'});});
 $('cmp').innerHTML='<thead><tr><th class="l">вариант</th><th>сделок</th><th>итог</th>'+
  '<th>на сделку</th><th>интервал</th><th>значимо</th></tr></thead><tbody>'+
  rows.map(r=>`<tr><td class="l">${r.label}</td><td>${nf(r.n)}</td>
   <td style="color:${r.s>=0?CV('--bull'):CV('--bear')}">${nf(r.s,1)} ${r.unit}</td>
   <td>${nf(r.per,1)}</td><td>${nf(r.lo,1)} … ${nf(r.hi,1)}</td>
   <td>${r.lo>0||r.hi<0?'да':'нет'}</td></tr>`).join('')+'</tbody>';
}

function legend(){
 const L=[['Свеча вверх','<span class="g" style="background:'+CV('--bull')+'"></span>','закрытие ≥ открытия, 5 мин или агрегат'],
 ['Свеча вниз','<span class="g" style="background:'+CV('--bear')+'"></span>','закрытие < открытия'],
 ['Фитиль','<span class="g" style="background:'+CV('--dim')+'"></span>','диапазон high–low бара'],
 ['buy+','<span class="g" style="background:'+CV('--bull')+'"></span>','валовые открывания лонг-счетов за сессию, верхняя панель'],
 ['sell+','<span class="g" style="background:'+CV('--bear')+'"></span>','валовые открывания шорт-счетов, вниз от нуля'],
 ['Вход','◆ жёлтый с обводкой','закрытие сигнальной сессии, против толпы'],
 ['Выход','● цвет по знаку','тейк / стоп / истечение окна'],
 ['Связь','— синяя линия','вход → выход одной сделки'],
 ['Эквити','— голубая линия','накопленный итог по порядку выходов'],
 ['Граница сессии','┊ пунктир','начало торговой сессии, счётчики сброшены'],
 ['Неоднозначный бар','счётчик в таблице','бар задел и тейк, и стоп; порядок неизвестен, взят стоп']];
 $('lg').innerHTML='<thead><tr><th class="l">элемент</th><th class="l">вид</th><th class="l">смысл</th></tr></thead><tbody>'+
  L.map(([a,b,c])=>`<tr><td class="l">${a}</td><td class="l">${b}</td><td class="l">${c}</td></tr>`).join('')+'</tbody>';
}

function method(){
 const p=params();
 $('mnote').innerHTML=`
 <p><b>Сигнал.</b> Валовые открывания счетов физлиц за сессию: сумма положительных приростов
 <code>pos_long_num</code> (buy+) и <code>|pos_short_num|</code> (sell+). Приросты и накопление
 считаются внутри сессии — как в <code>fiz_cumulative.py</code>, где <code>diff()</code> и
 <code>cumsum()</code> сгруппированы по <code>session_id</code>. Первый бар сессии не наследует вчера.</p>
 <p><b>Порог.</b> Среднее только по прошлым сессиям (расширяющееся окно), разогрев ${p.warm} дней.
 Заглядывания вперёд нет.</p>
 <p><b>Единицы.</b> SiZ6: MINSTEP=1.0, STEPPRICE=1.0 → 1 пункт = 1 ₽ на контракт.
 Издержки фьючерса ${p.cost} п. — <b>оценка</b>, не измерена по сделкам.
 Спред опциона ${p.spr} ₽ — наблюдён в цепочке MOEX 16.12.2026.</p>
 <p><b>Три выплаты.</b> Фьючерс: тейк ${p.tp} п., стоп ${p.sl||'нет'}, окно ${p.window} сессий.
 Бинарная эмуляция: премия ${p.prem} ₽ сгорает без тейка, при тейке возвращается — <b>такого
 инструмента на MOEX нет</b>, это расчётная конструкция. Реальный опцион: покупка по ask,
 переоценка Блэком-76 при IV ${p.iv*100}%, срок ${p.ten} дн., выход по bid.</p>
 <div class="bad"><b>Главное ограничение.</b> Бинарная эмуляция даёт +133 ₽ на сделку,
 реальный опцион на тех же сигналах — −27 ₽. Причина: дельта около 0.5, поэтому ход
 базового актива на 200 пунктов приносит опциону ~100 ₽ грязными и ~55 ₽ после спреда и
 тетры, а премия не возвращается. 31 сделка из 39 прибыльна, но итог отрицательный.</div>
 <div class="warn"><b>Не смоделировано.</b> Динамика IV: при падении рынка волатильность
 обычно растёт, и пут дорожает сильнее, чем на одну дельту — это единственный механизм,
 способный улучшить результат PUT. Исторических котировок опционов в проекте нет, IV
 взята константой из текущей цепочки. Проскальзывание на входе по цене закрытия не учтено.
 Плата за перенос маржи через ночь и выходные не учтена.</div>
 <div class="warn"><b>Выборка.</b> ${DATA[SYM].sessions.length} сессий, один направленный
 режим — снижение SiZ6. Сравнивайте варианты на одинаковых сигналах: таблица сверху.
 Интервалы — бутстрап 3000 пересэмплирований; для доли попаданий — интервал Уилсона.
 При переборе многих настроек лучшая клетка выбрана после просмотра, это не доказательство.</div>
 <p><b>Экспирация.</b> SiZ6 истекает 17.12.2026. Живой перенос возможен только на SiH7;
 опционы в цепочке висят на серии Si-3.27.</p>
 <p><b>Эталон Python для сверки:</b> <code>${JSON.stringify(REF[SYM]||{})}</code></p>`;
}


const SWK=['сторона','вариант','тейк','сделок','попаданий_%','train_на_сделку',
 'test_на_сделку','всё_на_сделку','CI_низ','CI_верх','худшая','медиана_MAE','единица'];
let SWSORT={k:'тейк',d:1};
function swRows(){const s=SW[SYM];return s?s.grid:[];}
function renderSweep(){
 const s=SW[SYM];
 if(!s||!s.grid.length){$('swnote').innerHTML=
  '<div class="warn">Для '+SYM+' сетка пуста: сессий меньше разогрева, сделок нет.</div>';
  ['swplot','maeplot'].forEach(i=>Plotly.purge(i));
  $('swpick').innerHTML='';$('swtbl').innerHTML='';return;}
 const sides=[...new Set(s.grid.map(r=>r['сторона']))];
 const vars=[...new Set(s.grid.map(r=>r['вариант']))];
 if(!$('swside').options.length){
  $('swside').innerHTML=sides.map(x=>`<option>${x}</option>`).join('');
  $('swvar').innerHTML=vars.map(x=>`<option>${x}</option>`).join('');}
 const side=$('swside').value||sides[0], va=$('swvar').value||vars[0];
 const g=s.grid.filter(r=>r['сторона']===side&&r['вариант']===va).sort((a,b)=>a['тейк']-b['тейк']);
 const X=g.map(r=>r['тейк']), unit=g.length?g[0]['единица']:'п.';
 const tr=[
  {x:X,y:g.map(r=>r['всё_на_сделку']),mode:'lines+markers',name:'всё',
   line:{color:CV('--otc'),width:2.5}},
  {x:X,y:g.map(r=>r['train_на_сделку']),mode:'lines+markers',name:'train',
   line:{color:CV('--blue'),width:2,dash:'dash'}},
  {x:X,y:g.map(r=>r['test_на_сделку']),mode:'lines+markers',name:'test',
   line:{color:CV('--amber'),width:2,dash:'dot'}},
  {x:X.concat(X.slice().reverse()),
   y:g.map(r=>r['CI_верх']).concat(g.map(r=>r['CI_низ']).reverse()),
   fill:'toself',fillcolor:'rgba(34,211,238,.10)',line:{width:0},
   name:'интервал с поправкой',hoverinfo:'skip'}];
 Plotly.react('swplot',tr,{paper_bgcolor:CV('--sf'),plot_bgcolor:CV('--sf'),
  font:{color:CV('--tx'),family:'Inter,system-ui',size:11},
  margin:{l:62,r:20,t:24,b:40},hovermode:'x unified',dragmode:'pan',
  title:{text:'Среднее на сделку против тейка, '+unit,font:{size:12}},
  xaxis:{title:'тейк, пунктов',gridcolor:'rgba(32,48,74,.5)'},
  yaxis:{title:unit,gridcolor:'rgba(32,48,74,.5)',zeroline:true,
   zerolinecolor:CV('--dim'),zerolinewidth:1},
  legend:{orientation:'h',y:1.14}},{displayModeBar:false,responsive:true,scrollZoom:true});
 const mg=g.filter(r=>r['медиана_MAE']!=null);
 Plotly.react('maeplot',[
  {x:mg.map(r=>r['тейк']),y:mg.map(r=>r['медиана_MAE']),mode:'lines+markers',
   name:'медиана MAE',line:{color:CV('--mag'),width:2.5}},
  {x:mg.map(r=>r['тейк']),y:mg.map(r=>r['тейк']),mode:'lines',name:'тейк = MAE',
   line:{color:CV('--dim'),width:1,dash:'dot'}}],
  {paper_bgcolor:CV('--sf'),plot_bgcolor:CV('--sf'),
   font:{color:CV('--tx'),family:'Inter,system-ui',size:11},
   margin:{l:62,r:20,t:24,b:40},hovermode:'x unified',dragmode:'pan',
   title:{text:'Ход против позиции до выхода: медиана MAE против тейка',font:{size:12}},
   xaxis:{title:'тейк, пунктов',gridcolor:'rgba(32,48,74,.5)'},
   yaxis:{title:'пунктов',gridcolor:'rgba(32,48,74,.5)'},
   legend:{orientation:'h',y:1.18}},{displayModeBar:false,responsive:true});
 const pk=s.pick;
 $('swpick').innerHTML='<thead><tr>'+Object.keys(pk[0]||{}).map(k=>
  `<th class="${typeof pk[0][k]==='number'?'':'l'}">${k.replace(/_/g,' ')}</th>`).join('')+
  '</tr></thead><tbody>'+pk.map(r=>'<tr>'+Object.entries(r).map(([k,v])=>{
   const col=k==='значимо_с_поправкой'?(v==='да'?CV('--bull'):CV('--bear'))
    :(typeof v==='number'&&v<0?CV('--bear'):'inherit');
   return `<td class="${typeof v==='number'?'':'l'}" style="color:${col}">${typeof v==='number'?nf(v,1):v}</td>`;
  }).join('')+'</tr>').join('')+'</tbody>';
 const q=$('swq').value.toLowerCase();
 let rows=s.grid.filter(r=>!q||JSON.stringify(r).toLowerCase().includes(q));
 rows=rows.slice().sort((a,b)=>{const x=a[SWSORT.k],y=b[SWSORT.k];
  if(x==null)return 1; if(y==null)return -1;
  return (typeof x==='string'?x.localeCompare(y):x-y)*SWSORT.d;});
 $('swtbl').innerHTML='<thead><tr>'+SWK.map(k=>
  `<th class="${k==='сторона'||k==='вариант'||k==='единица'?'l':''}" data-k="${k}">${k.replace(/_/g,' ')}${SWSORT.k===k?(SWSORT.d>0?' ▲':' ▼'):''}</th>`).join('')+
  '</tr></thead><tbody>'+rows.map(r=>'<tr>'+SWK.map(k=>{
   const v=r[k],num=typeof v==='number';
   const col=num&&v<0?CV('--bear'):(num&&v>0&&(k.includes('на_сделку')||k==='CI_низ')?CV('--bull'):'inherit');
   return `<td class="${num?'':'l'}" style="color:${col}">${v==null?'—':(num?nf(v,1):v)}</td>`;
  }).join('')+'</tr>').join('')+'</tbody>';
 $('swcnt').textContent=`строк ${rows.length} из ${s.grid.length}`;
 $('swtbl').querySelectorAll('thead th').forEach(th=>th.onclick=()=>{
  const k=th.dataset.k;SWSORT.d=SWSORT.k===k?-SWSORT.d:1;SWSORT.k=k;renderSweep();});
 $('swcut').textContent=`граница train/test: ${s.cut} · проверено тейков ${s.tps.length} · α Бонферрони ${(0.05/s.tps.length).toFixed(4)}`;
 const sig=s.pick.filter(r=>r['значимо_с_поправкой']==='да').length;
 $('swnote').innerHTML=`<div class="${sig?'warn':'bad'}"><b>Значимых с поправкой: ${sig} из ${s.pick.length}.</b>
  Train и test регулярно расходятся по знаку — например у толпы в лонг без стопа тейк 200
  дал train −35.6 и test +140.3. Это признак шума, а не устойчивого оптимума.
  Согласованная по знаку пара есть только у толпы в шорт без стопа на тейке 600
  (train +165.3, test +167.5), но test — 15 сделок, интервал накрывает ноль,
  худшая сделка −2198 при цели 600.</div>
  <div class="warn"><b>Практический вывод по MAE.</b> Медианный ход против позиции
  примерно равен цели: тейк 200 требует пересидеть 218 пунктов, тейк 600 — 690.
  Стоп ближе ~250 пунктов отсекает большинство сделок, поэтому вариант
  «стоп = 2×тейк» почти везде отрицателен.</div>`;
}

function refresh(){TR=allTrades(SYM,params());SEL=null;comparison();method();renderSweep();draw();}
function setSym(s){SYM=s;const S=DATA[s];
 const d=t=>new Date(t*1000).toISOString().slice(0,10);
 $('d1').value=d(S.t[S.t.length-1]);
 $('d0').value=d(S.t[Math.max(0,S.t.length-1-7*86400)]);
 localStorage.setItem('fizsym',s);refresh();}

function init(){
 const syms=Object.keys(DATA);
 $('sym').innerHTML=syms.map(s=>`<option>${s}</option>`).join('');
 SYM=localStorage.getItem('fizsym')||syms[0];
 if(!DATA[SYM])SYM=syms[0];
 $('sym').value=SYM;
 const S=DATA[SYM],d=t=>new Date(t*1000).toISOString().slice(0,10);
 $('d1').value=d(S.t[S.t.length-1]);
 $('d0').value=d(S.t[Math.max(0,S.t.length-1-7*86400)]);
 const sync=()=>{$('tpo').textContent=$('tp').value;$('slo').textContent=$('sl').value;
  $('wino').textContent=$('win').value;$('multo').textContent=(+$('mult').value).toFixed(1);
  $('h1o').textContent=$('h1').value;$('h2o').textContent=$('h2').value;$('h3o').textContent=$('h3').value;
  const m=$('mode').value;
  $('rsl').style.display=m==='fut'?'':'none';
  $('rprem').style.display=m==='bin'?'':'none';
  ['rten','riv','rspr'].forEach(i=>$(i).style.display=m==='real'?'':'none');};
 ['tp','sl','win','mult','h1','h2','h3'].forEach(i=>$(i).oninput=()=>{sync();refresh();});
 ['mode','side','gran','prem','ten','iv','spr','cost','warm','d0','d1'].forEach(i=>
  $(i).onchange=()=>{sync();GRAN=+$('gran').value;refresh();});
 $('sym').onchange=()=>setSym($('sym').value);
 $('all').onclick=()=>{const T=DATA[SYM].t;
  $('d0').value=new Date(T[0]*1000).toISOString().slice(0,10);
  $('d1').value=new Date(T[T.length-1]*1000).toISOString().slice(0,10);refresh();};
 $('last7').onclick=()=>{const T=DATA[SYM].t;
  $('d1').value=new Date(T[T.length-1]*1000).toISOString().slice(0,10);
  $('d0').value=new Date(Math.max(T[0],T[T.length-1]-7*86400)*1000).toISOString().slice(0,10);refresh();};
 $('reset').onclick=()=>{Plotly.relayout('plot',{'xaxis.autorange':true,'yaxis.autorange':true});draw();};
 $('autoy').onclick=()=>{AUTOY=!AUTOY;$('autoy').classList.toggle('on',AUTOY);draw();};
 $('follow').onclick=()=>{FOLLOW=!FOLLOW;$('follow').classList.toggle('on',FOLLOW);
  if(FOLLOW&&TR.length){const t=TR[TR.length-1];
   Plotly.relayout('plot',{'xaxis.range':[IMAP[t.st]-20,IMAP[t.en]+20]});}draw();};
 $('rnd').onclick=()=>{if(!TR.length)return;SEL=Math.floor(Math.random()*TR.length);
  const t=TR[SEL];Plotly.relayout('plot',{'xaxis.range':[IMAP[t.st]-15,IMAP[t.en]+15]});draw();};
 $('replay').onclick=()=>{REPLAY=!REPLAY;$('replay').classList.toggle('on',REPLAY);
  if(REPLAY)CUR=0;else CUR=1;$('cur').value=CUR*100;
  localStorage.setItem('fizreplay',REPLAY?'1':'0');draw();};
 $('step').onclick=()=>{CUR=Math.min(1,CUR+.02);$('cur').value=CUR*100;draw();};
 $('cur').oninput=()=>{CUR=+$('cur').value/100;if(!REPLAY){REPLAY=true;$('replay').classList.add('on');}draw();};
 ['q','fdir','fres'].forEach(i=>$(i).oninput=()=>draw());
 $('clr').onclick=()=>{$('q').value='';$('fdir').value='';$('fres').value='';draw();};
 $('csv').onclick=()=>{const rows=[COLS.map(c=>c[0]).join(',')].concat(
  TR.map(t=>COLS.map(c=>t[c[0]]).join(','))).join('\n');
  const a=document.createElement('a');
  a.href=URL.createObjectURL(new Blob(['\ufeff'+rows],{type:'text/csv'}));
  a.download='fiz_trades_'+SYM+'.csv';a.click();};
 document.onkeydown=e=>{const k=e.key.toLowerCase();
  if(e.target.tagName==='INPUT'||e.target.tagName==='SELECT')return;
  if(k==='r')$('reset').click(); if(k==='f')$('follow').click();
  if(k==='y')$('autoy').click(); if(k==='e')$('csv').click();
  if(k===' '){e.preventDefault();$('step').click();}
  if(k==='arrowright')$('step').click();
  if(k==='arrowleft'){CUR=Math.max(0,CUR-.02);$('cur').value=CUR*100;draw();}};
 let rt=null;
 $('plot').on('plotly_relayout',ev=>{
  if(BUSY)return;
  if(ev['xaxis.range[0]']!==undefined||ev['xaxis.autorange']){
   clearTimeout(rt);rt=setTimeout(()=>{if(!BUSY)draw();},140);}});
 REPLAY=localStorage.getItem('fizreplay')==='1';
 $('replay').classList.toggle('on',REPLAY);CUR=REPLAY?0:1;$('cur').value=CUR*100;
 $('swside').onchange=renderSweep;$('swvar').onchange=renderSweep;
 $('swq').oninput=renderSweep;
 $('swapply').onclick=()=>{const s=SW[SYM];if(!s||!s.pick.length)return;
  const side=$('swside').value,va=$('swvar').value;
  const r=s.pick.find(x=>x['сторона']===side&&x['вариант']===va);
  if(!r)return;
  $('tp').value=r['тейк_по_train'];
  $('sl').value=va.indexOf('стоп=2')>=0?2*r['тейк_по_train']:0;
  $('mode').value=va.indexOf('опцион')>=0?'real':'fut';
  $('side').value=side.indexOf('лонг')>=0?'buy':'sell';
  $('tp').dispatchEvent(new Event('input'));};
 $('swcsv').onclick=()=>{const s=SW[SYM];if(!s||!s.grid.length)return;
  const rows=[SWK.join(',')].concat(s.grid.map(r=>SWK.map(k=>r[k]==null?'':r[k]).join(','))).join('\n');
  const a=document.createElement('a');
  a.href=URL.createObjectURL(new Blob(['\ufeff'+rows],{type:'text/csv'}));
  a.download='fiz_tp_sweep_'+SYM+'.csv';a.click();};
 sync();legend();refresh();
 $('embednote').innerHTML=`Встроены все сделки и все бары. `+
  Object.keys(DATA).map(s=>{const n=DATA[s].sessions.length;
   return `${s}: ${nf(DATA[s].c.length)} баров, ${n} сессий`+
    (n<+$('warm').value?` — <b style="color:${CV('--amber')}">меньше разогрева, сделок не будет</b>`:'');
  }).join(' · ');
}
init();
</script></body></html>
'''


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbols', default='SiZ6,SiH7')
    ap.add_argument('--out', default='fiz_trades.html')
    a = ap.parse_args()
    data, ref, meta, sw = {}, {}, {'unit': {}}, {}
    for sym in [x.strip() for x in a.symbols.split(',') if x.strip()]:
        blob, ms = pack(sym)
        if blob is None:
            print(f'{sym}: нет данных, пропущен'); continue
        data[sym] = blob
        ref[sym] = reference(*ms)
        meta['unit'][sym] = 1.0
        print(f'{sym}: баров {len(blob["c"])}, сессий {len(blob["sessions"])}')
        print(f'   эталон {ref[sym]}')
        g, cut = sweep(*ms)
        if not g.empty:
            pk = pick(g)
            sw[sym] = {'grid': _clean(g), 'pick': _clean(pk),
                       'cut': cut, 'tps': [int(x) for x in TPS]}
            print(f'   сетка тейка: {len(g)} строк, граница train/test {cut}')
            print(f'   значимых с поправкой: '
                  f'{int((pk["значимо_с_поправкой"] == "да").sum())} из {len(pk)}')
        else:
            sw[sym] = {'grid': [], 'pick': [], 'cut': None, 'tps': list(TPS)}
            print('   сетка тейка пуста: сделок нет')
    if not data:
        print('нечего встраивать'); return 1
    html = (HTML.replace('__DATA__', json.dumps(data, separators=(',', ':')))
                .replace('__REF__', json.dumps(ref, separators=(',', ':')))
                .replace('__META__', json.dumps(meta, separators=(',', ':')))
                .replace('__SWEEP__', json.dumps(sw, separators=(',', ':'), allow_nan=False)))
    p = BASE / a.out
    p.write_text(html, encoding='utf-8')
    print(f'\nфайл {p}  размер {p.stat().st_size/1e6:.2f} МБ')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
