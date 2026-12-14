#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Реальный график-декодер: SiZ6 и CRZ6, 19/20/23 ноября 2026.
Все обозначения (скрытый/обычный юрик, OTC, толпа, сценарий) на настоящих барах.
Только чтение БД. Создаёт один автономный HTML (Plotly через CDN)."""
import sqlite3, json
from pathlib import Path
import pandas as pd

DB = Path(__file__).resolve().parent / 'futoi.db'
OUT = Path(__file__).resolve().parent / 'PLACEHOLDER_OUT'
import argparse
ap = argparse.ArgumentParser(description='График-декодер по дням')
ap.add_argument('--from', dest='a', default='2026-01-01')
ap.add_argument('--to', dest='b', default='2026-12-31')
ap.add_argument('--out', default=None)
ap.add_argument('--days', default=None, help='явный список дней через запятую, напр. 2026-11-19,2026-11-20,2026-11-23')
A = ap.parse_args()
SYMS = ['SiZ6', 'CRZ6']
DAYS = [x.strip() for x in A.days.split(',')] if A.days else pd.date_range(A.a, A.b, freq='D').strftime('%Y-%m-%d').tolist()
OUT = Path(__file__).resolve().parent / (A.out or 'trubin_app_page.html')
RT = 'Trubin · весь срок контракта · SiZ6 / CRZ6'
RH = 'SiZ6 и CRZ6 · весь срок контракта · диапазон и таймфрейм выбираются вручную'
con = sqlite3.connect(DB)
DATA = {}
for sym in SYMS:
    ph = ','.join('?' * len(DAYS))
    cd = pd.read_sql_query(f"SELECT begin,open,high,low,close,volume FROM candles_cache "
        f"WHERE symbol=? AND period='5min' AND substr(begin,1,10) IN ({ph}) ORDER BY begin",
        con, params=[sym] + DAYS)
    tb = pd.read_sql_query(f"SELECT bar_ts,d_oi,vol,COALESCE(otc_suspect,0) otc,"
        f"crowd_cum_long_num cl,crowd_cum_short_num cs,"
        f"d_fiz_long fl,d_fiz_short fs,d_fiz_long_num fln,d_fiz_short_num fsn FROM trubin_bars "
        f"WHERE symbol=? AND tradedate IN ({ph})", con, params=[sym] + DAYS).set_index('bar_ts')
    wf = pd.read_sql_query(f"SELECT bar_ts,side,d_cnt,d_num,ratio,base_avg FROM trubin_whale_flow "
        f"WHERE symbol=? AND tradedate IN ({ph}) AND flag=1", con, params=[sym] + DAYS)
    dl = pd.read_sql_query(f"SELECT tradedate,d_fiz_long,d_fiz_short,d_fiz_long_num,d_fiz_short_num,"
        f"d_yur_long,d_yur_short,d_oi,liquidity_case,crowd_long,crowd_short,is_clean FROM trubin_daily "
        f"WHERE symbol=? AND tradedate IN ({ph}) ORDER BY tradedate", con, params=[sym] + DAYS)
    assert len(cd), f'нет свечей {sym} за указанные дни'
    wfg = {k: v for k, v in wf.groupby('bar_ts')}
    bars, marks, daystart = [], [], {}
    for r in cd.itertuples(index=False):
        day = r.begin[:10]
        if day not in daystart: daystart[day] = len(bars)
        t = tb.loc[r.begin] if r.begin in tb.index else None
        bars.append(dict(t=r.begin, day=day, o=float(r.open), h=float(r.high), l=float(r.low),
                         c=float(r.close), v=int(r.volume or 0),
                         cl=float(t.cl) if t is not None and pd.notna(t.cl) else None,
                         cs=float(t.cs) if t is not None and pd.notna(t.cs) else None,
                         oi=float(t.d_oi) if t is not None and pd.notna(t.d_oi) else 0.0,
                         fl=int(t.fl) if t is not None and pd.notna(t.fl) else None,
                         fs=int(t.fs) if t is not None and pd.notna(t.fs) else None,
                         fln=int(t.fln) if t is not None and pd.notna(t.fln) else None,
                         fsn=int(t.fsn) if t is not None and pd.notna(t.fsn) else None))
        i = len(bars) - 1
        if r.begin in wfg:
            for w in wfg[r.begin].itertuples(index=False):
                marks.append(dict(i=i, t=r.begin, side=w.side, cnt=float(w.d_cnt), num=float(w.d_num),
                                  ratio=None if pd.isna(w.ratio) else float(w.ratio),
                                  base=None if pd.isna(w.base_avg) else float(w.base_avg)))
        if t is not None and int(t.otc) == 1:
            marks.append(dict(i=i, t=r.begin, side='otc', cnt=float(t.d_oi or 0), num=0, ratio=None, base=None))
    days, events = [], []
    for r in dl.itertuples(index=False):
        side = 'long' if r.crowd_long else ('short' if r.crowd_short else None)
        act = None
        if side:
            jur = (r.d_yur_short or 0) if side == 'long' else (r.d_yur_long or 0)
            act = ('Толпа в ЛОНГЕ, юрик набрал шорт → ждать пик, сценарий ШОРТ' if side == 'long'
                   else 'Толпа в ШОРТЕ, юрик набрал лонг → ждать пик, сценарий ЛОНГ')
            if r.liquidity_case == 'B':
                act += ' · КЕЙС B: юрик закрыл свою сторону — вход не подтверждён'
        days.append(dict(day=r.tradedate, i=daystart.get(r.tradedate, 0), crowd=side, act=act,
                         case=r.liquidity_case, clean=int(r.is_clean or 0),
                         dl=float(r.d_fiz_long or 0), ds=float(r.d_fiz_short or 0),
                         dln=float(r.d_fiz_long_num or 0), dsn=float(r.d_fiz_short_num or 0),
                         yl=float(r.d_yur_long or 0), ys=float(r.d_yur_short or 0), doi=float(r.d_oi or 0)))
        if side:
            events.append(dict(label=r.tradedate[5:] + ' толпа ' + ('↑' if side == 'long' else '↓'),
                               i=daystart.get(r.tradedate, 0), dir=('short' if side == 'long' else 'long'), act=act))
    top = sorted([m for m in marks if m['side'] in ('long', 'short')], key=lambda m: -abs(m['cnt']))[:6]
    for m in top:
        events.append(dict(label=m['t'][5:16] + ' скрытый ' + ('↑' if m['side'] == 'long' else '↓'),
                           i=m['i'], dir=m['side'],
                           act=('Скрытый юрик в ЛОНГЕ → ждать встряску вниз, вход в лонг'
                                if m['side'] == 'long' else 'Скрытый юрик в ШОРТЕ → ждать встряску вверх, вход в шорт')))
    counts = {k: sum(1 for m in marks if m['side'] == k) for k in ('long', 'short', 'yur_long', 'yur_short', 'otc')}
    DATA[sym] = dict(bars=bars, marks=marks, days=days, events=events, counts=counts, nbars=len(bars))
con.close()
print('=== СОБРАНО ===')
for sym in SYMS:
    d = DATA[sym]
    print(sym, '| баров', d['nbars'], '| меток', d['counts'], '| дней с толпой',
          [x['day'][5:] for x in d['days'] if x['crowd']])

TPL = r"""<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>__RT__</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
:root{--ink:#060a12;--sf:#0c1322;--ov:#121c30;--ln:#1f2e4a;--tx:#e9eefb;--dim:#94a4c2;--cool:#7c8ba8;
--bull:#00e5a0;--bear:#ff3b5c;--jur:#8b5cf6;--whs:#ff4fd8;--ent:#2f81ff;--sig:#ffb020;--otc:#56ccf2}
html{background:var(--ink);color-scheme:dark}
input[type=date]{width:100%;font:600 12px Inter,sans-serif;color:var(--tx);background:var(--sf);border:1px solid var(--ln);border-radius:9px;padding:7px 8px;color-scheme:dark}
*{box-sizing:border-box}body{margin:0;padding-top:56px;background:var(--ink);color:var(--tx);font:15px/1.55 Inter,system-ui,sans-serif}
.appnav{position:fixed;top:0;left:0;right:0;height:56px;z-index:80;display:flex;align-items:center;gap:6px;padding:0 14px;background:color-mix(in srgb,var(--sf) 90%,transparent);backdrop-filter:blur(14px);border-bottom:1px solid var(--ln);overflow-x:auto;white-space:nowrap}
.appnav .brand{font-weight:900;letter-spacing:-.3px;margin-right:8px;color:var(--tx)}
.appnav .appitem{font:600 12px/1 Inter,sans-serif;color:var(--dim);padding:7px 9px;border-radius:8px}
.appnav .appitem.on{color:#04070e;background:linear-gradient(120deg,var(--bull),var(--otc));font-weight:800}
.appnav a{font:700 12.5px/1 Inter,sans-serif;color:var(--tx);text-decoration:none;padding:8px 11px;border-radius:8px;border:1px solid var(--ln);background:var(--ov)}
.appnav a:hover{border-color:var(--ent)}
.appnav .sp{flex:1}
#chartsec,#dayssec,#legendsec{scroll-margin-top:70px}

*{scrollbar-width:thin;scrollbar-color:var(--ent) var(--sf)}
::-webkit-scrollbar{width:12px;height:12px}::-webkit-scrollbar-track{background:var(--sf)}
::-webkit-scrollbar-thumb{background:linear-gradient(180deg,var(--ent),var(--jur));border:3px solid var(--sf);border-radius:10px}
header{padding:16px 20px;border-bottom:1px solid var(--ln);background:linear-gradient(120deg,var(--ov),var(--sf))}
.k{font:700 11px/1 'JetBrains Mono',monospace;letter-spacing:.22em;text-transform:uppercase;color:var(--sig)}
h1{margin:8px 0 4px;font-size:clamp(22px,3vw,34px);font-weight:900;letter-spacing:-1px}
.tabs{display:flex;gap:8px;margin-top:12px;flex-wrap:wrap}
.tab{font:800 14px Inter,sans-serif;padding:9px 18px;border-radius:10px;border:1px solid var(--ln);background:var(--sf);color:var(--dim);cursor:pointer}
.tab.on{color:#04070e;background:linear-gradient(120deg,var(--bull),var(--otc));border-color:transparent}
.chips{display:flex;flex-wrap:wrap;gap:8px;margin-top:12px}
.chip{font:600 12px/1 'JetBrains Mono',monospace;padding:7px 10px;border:1px solid var(--ln);border-radius:8px;background:var(--sf);color:var(--dim)}
.chip b{color:var(--tx)}
.wrap{display:grid;grid-template-columns:minmax(0,1fr) 330px;gap:14px;padding:14px 20px 30px;max-width:1700px;margin:0 auto}
body.wide .wrap{grid-template-columns:1fr}body.wide aside{display:none}
.card{background:linear-gradient(165deg,var(--ov),var(--sf));border:1px solid var(--ln);border-radius:14px}
.cscroll{overflow-x:auto;overflow-y:hidden}
#chart{height:1400px;width:100%;min-width:320px}
.p{padding:14px;position:sticky;top:14px;max-height:calc(100vh - 28px);overflow:auto}
h3{margin:0 0 9px;font:800 11px/1 'JetBrains Mono',monospace;letter-spacing:.16em;text-transform:uppercase;color:var(--sig)}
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
.zb{display:grid;grid-template-columns:repeat(3,1fr);gap:6px}.zb button{padding:7px 3px;font-size:12px}
.row{display:grid;grid-template-columns:1fr 1fr;gap:8px}
h2{font-size:22px;font-weight:900;letter-spacing:-.6px;margin:34px 20px 8px;max-width:1660px}
h2 span{color:var(--sig)}
.dgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:12px;margin:0 20px;max-width:1660px}
.dcard{background:linear-gradient(165deg,var(--ov),var(--sf));border:1px solid var(--ln);border-left:4px solid var(--acc,var(--ent));border-radius:13px;padding:14px}
.dcard .d{font:700 11px/1 'JetBrains Mono',monospace;color:var(--acc,var(--ent));letter-spacing:.08em}
.dcard h4{margin:7px 0 5px;font-size:15px;font-weight:800}
.dcard dl{display:grid;grid-template-columns:auto auto;gap:3px 10px;margin:0;font:600 11.5px/1.5 'JetBrains Mono',monospace}
.dcard dt{color:var(--cool)}.dcard dd{margin:0;text-align:right}
.dcard .act{margin-top:9px;font-size:12px;color:var(--dim);border-top:1px dashed var(--ln);padding-top:8px}
table{width:100%;border-collapse:collapse;font-size:13px;margin:12px 0 0}
th{text-align:left;font:700 10.5px/1 'JetBrains Mono',monospace;letter-spacing:.13em;text-transform:uppercase;color:var(--sig);padding:9px 10px;border-bottom:1px solid var(--ln)}
td{padding:9px 10px;border-bottom:1px solid var(--ln);vertical-align:top}
.sw2{display:inline-block;width:30px;border-top-width:3px;vertical-align:middle;margin-right:7px}
.mono{font-family:'JetBrains Mono',monospace;font-size:12px}
.tblw{margin:0 20px;max-width:1660px;overflow-x:auto;padding:4px 14px 14px}
.note{margin:14px 20px 30px;color:var(--dim);font-size:12.5px;max-width:1100px}
@media(max-width:1000px){.wrap{grid-template-columns:1fr}.p{position:static;max-height:none}#chart{height:860px}}
</style></head><body>
<nav class="appnav"><span class="brand">📊 Trubin November</span><span class="appitem">app</span><span class="appitem">📊 Таблица FIZ YUR</span><span class="appitem">🛡️ Хедж сигналы</span><span class="appitem">🤖 Trading Bot</span><span class="appitem">📖 FAQ</span><span class="appitem">🧩 Straddle Grid</span><span class="appitem">📈 Squeeze Bot</span><span class="appitem">🔧 Управление контрактами</span><span class="appitem">📊 VolumeAnalyze</span><span class="appitem">📈 moexmomentumbot sectors</span><span class="appitem">₿ momentumbot crypto</span><span class="appitem on">📈 Trubin November</span><span class="sp"></span><a href="#chartsec">График</a><a href="#dayssec">Дни</a><a href="#legendsec">Легенда</a></nav>
<header><div class="k">MOEX · реальные данные futoi.db · __RT__</div>
<h1>__RH__</h1>
<div class="tabs" id="tabs"></div><div class="chips" id="chips"></div></header>
<div class="wrap" id="chartsec"><div class="card"><div class="cscroll" id="cscroll"><div id="chart"></div></div></div>
<aside class="card p">
<div class="g"><h3>Диапазон и таймфрейм</h3><div class="row"><div class="c"><label>С</label><input type="date" id="d0"></div><div class="c"><label>По</label><input type="date" id="d1"></div></div><div class="c"><label>Таймфрейм</label><select id="tf"><option value="auto">Авто (агрегация)</option><option value="5">5 мин</option><option value="15">15 мин</option><option value="30">30 мин</option><option value="60">1 час</option></select></div><button id="allr">Весь срок контракта</button></div><h3>Сценарий</h3>
<div class="c"><label>Точка</label><select id="ev"></select></div>
<div class="c"><label>Разметка</label><select id="mk"><option value="all">Вертикали + уровни</option><option value="v">Только вертикали</option><option value="h">Только уровни</option><option value="none">Нет</option></select></div>
<div class="c"><label>Стоп, б.п. <b id="lsl">60</b></label><input type="range" id="sl" min="10" max="300" step="5" value="60"></div>
<div class="c"><label>Тейк, б.п. <b id="ltp">150</b></label><input type="range" id="tp" min="20" max="600" step="5" value="150"></div>
<div class="c"><label>Удержание, баров <b id="lhd">12</b></label><input type="range" id="hd" min="1" max="60" value="12"></div>
<div class="g"><h3>Свечи и панели</h3>
<div class="c"><label>Ширина тела <b id="lw">0.6</b></label><input type="range" id="w" min="0.15" max="0.94" step="0.01" value="0.6"></div>
<div class="c"><label>Фитиль, px <b id="lwk">1.6</b></label><input type="range" id="wk" min="0.6" max="5" step="0.1" value="1.6"></div>
<div class="c"><label>Насыщенность <b id="lop">0.82</b></label><input type="range" id="op" min="0.15" max="1" step="0.01" value="0.82"></div>
<div class="c"><label>Объём, % <b id="lvol">4</b></label><input type="range" id="vol" min="0" max="30" value="4"></div>
<div class="c"><label>Накопление, % <b id="lacc">10</b></label><input type="range" id="acc" min="0" max="30" value="10"></div>
<div class="c"><label>OTC, % <b id="lotc">12</b></label><input type="range" id="otc" min="0" max="30" value="12"></div>
<div class="c"><label>Меток на день, не более <b id="ltop">6</b></label><input type="range" id="top" min="1" max="30" value="6"></div>
<div class="c"><label>Порог заметности (набор/объём) <b id="lvis">0.50</b></label><input type="range" id="vis" min="0" max="0.9" step="0.05" value="0.5"></div>
<label class="sw">Сетка<input type="checkbox" id="grid" checked><span class="tr"></span></label>
<label class="sw">Подписи<input type="checkbox" id="lbl" checked><span class="tr"></span></label>
</div>
<div class="g"><h3>Зум и полотно</h3>
<div class="zb"><button id="zxin">X +</button><button id="zxout">X −</button><button id="zall">Всё</button>
<button id="zyin">Y +</button><button id="zyout">Y −</button><button id="zauto">Авто Y</button></div>
<div class="c" style="margin-top:9px"><label>Колесо мыши</label><select id="wheel"><option value="cartesian">Обе оси</option><option value="x">Горизонталь</option><option value="y">Вертикаль</option><option value="false">Выкл</option></select></div>
<div class="c"><label>Перетаскивание</label><select id="drag"><option value="pan">Панорама</option><option value="zoom">Рамка зума</option><option value="select">Выделение</option></select></div>
<div class="c"><label>Ширина полотна, % <b id="lwide">100</b></label><input type="range" id="wide" min="100" max="400" step="10" value="100"></div>
<label class="sw">Полоса навигации<input type="checkbox" id="rs"><span class="tr"></span></label>
<label class="sw">Во всю ширину<input type="checkbox" id="fw"><span class="tr"></span></label>
</div>
<div class="g"><div class="row"><button class="pri" id="png">PNG</button><button id="svg">SVG</button></div>
<button style="margin-top:8px" id="rst">Сброс</button></div>
</aside></div>
<h2 id="dayssec">Дни и действия · <span>реальные строки trubin_daily</span></h2>
<div class="dgrid" id="dgrid"></div>
<h2 id="legendsec">Легенда обозначений · <span>форма, цвет, позиция, источник</span></h2>
<div class="card tblw"><table id="lg"><thead><tr><th>Элемент</th><th>Образец</th><th>Цвет</th><th>Стиль</th><th>Позиция</th><th>За 3 дня</th></tr></thead><tbody></tbody></table></div>
<p class="note">Действия в аннотациях — правила методики автора (ждать пик, входить по стороне юрика, кейс B = ликвидности нет), не торговая рекомендация. Статистически подтверждённого преимущества на проверенных данных не найдено — см. TRUBIN_VALIDATION.md.</p>
<script>const D=__DATA__;</script>
<script>
const C={bull:'#00e5a0',bear:'#ff3b5c',jur:'#8b5cf6',whs:'#ff4fd8',ent:'#2f81ff',sig:'#ffb020',otc:'#56ccf2',cool:'#7c8ba8',ln:'#1f2e4a',sf:'#0c1322',tx:'#e9eefb',dim:'#94a4c2'};
const $=i=>document.getElementById(i);
function rngOf(B){let lo=Infinity,hi=-Infinity;for(const b of B){if(b.l<lo)lo=b.l;if(b.h>hi)hi=b.h;}return (hi-lo)||1;}

const rgba=(h,a)=>{const n=parseInt(h.slice(1),16);return`rgba(${n>>16&255},${n>>8&255},${n&255},${a})`};
const nf=n=>Number(n).toLocaleString('ru-RU');
let SYM='SiZ6';
const S={w:.6,wk:1.6,op:.82,vol:4,acc:10,sl:60,tp:150,hd:12,mk:'all',grid:1,lbl:1,wide:100,rs:0,fw:0,ev:0,top:6,vis:0.5,d0:null,d1:null,tf:'auto',otc:12};
const CFG={responsive:true,displayModeBar:false,scrollZoom:'cartesian',doubleClick:'reset'};
let CUR=null;
function computeView(){
 const src=D[SYM], b=src.bars;
 let i0=0,i1=b.length-1;
 if(S.d0){while(i0<b.length&&b[i0].day<S.d0)i0++;}
 if(S.d1){while(i1>=0&&b[i1].day>S.d1)i1--;}
 if(i1<i0){i0=0;i1=b.length-1;}
 const n=i1-i0+1;
 const tf=S.tf==='auto'?(n>12000?60:(n>3000?30:5)):+S.tf;
 let bars,imap=null;
 if(tf>5){
  bars=[];imap=new Array(b.length);
  let cur=null,bk=null;
  for(let i=i0;i<=i1;i++){
   const t=b[i],ms=Date.parse(t.t.replace(' ','T')),kk=Math.floor(ms/(tf*60000));
   if(cur===null||kk!==bk){if(cur)bars.push(cur);cur={t:t.t,day:t.day,o:t.o,h:t.h,l:t.l,c:t.c,v:t.v,cl:t.cl,cs:t.cs,oi:t.oi||0,fl:t.fl,fs:t.fs,fln:t.fln,fsn:t.fsn};bk=kk;}
   else{cur.h=Math.max(cur.h,t.h);cur.l=Math.min(cur.l,t.l);cur.c=t.c;cur.v+=t.v;cur.fl=(cur.fl||0)+(t.fl||0);cur.fs=(cur.fs||0)+(t.fs||0);cur.fln=(cur.fln||0)+(t.fln||0);cur.fsn=(cur.fsn||0)+(t.fsn||0);cur.cl=t.cl;cur.cs=t.cs;cur.oi=(cur.oi||0)+(t.oi||0);}
   imap[i]=bars.length;
  }
  if(cur)bars.push(cur);
 } else { bars=b.slice(i0,i1+1); }
 const mi=i=>imap?imap[i]:(i-i0);
 const lo=S.d0||b[0].day, hi=S.d1||b[b.length-1].day;
 const marks=src.marks.filter(m=>m.i>=i0&&m.i<=i1).map(m=>Object.assign({},m,{i:mi(m.i),v0:b[m.i].v}));
 const days=src.days.filter(d=>d.day>=lo&&d.day<=hi).map(d=>Object.assign({},d,{i:mi(d.i)}));
 const events=src.events.filter(e=>{const dd=b[e.i].day;return dd>=lo&&dd<=hi;}).map(e=>Object.assign({},e,{i:mi(e.i)}));
 const counts={};marks.forEach(m=>counts[m.side]=(counts[m.side]||0)+1);
 CUR={bars:bars,marks:marks,days:days,events:events,counts:counts,nbars:bars.length,tf:tf};
}
function defaultRange(){const b=D[SYM].bars;const hi=b[b.length-1].day;const d=new Date(hi+'T00:00:00Z');d.setUTCDate(d.getUTCDate()-6);S.d1=hi;S.d0=d.toISOString().slice(0,10);}
function refreshRange(){
 const b=D[SYM].bars,lo=b[0].day,hi=b[b.length-1].day;
 [['d0',lo,S.d0],['d1',hi,S.d1]].forEach(function(pr){const el=$(pr[0]);el.min=lo;el.max=hi;el.value=pr[2]||pr[1];});
}

const LG=[['Свеча ↑','bull','полигон toself','close ≥ open','—'],['Свеча ↓','bear','полигон toself','close < open','—'],
['Скрытый юрик LONG','jur','triangle-up под low','whale_flow long flag=1','long'],
['Скрытый юрик SHORT','whs','triangle-down над high','whale_flow short flag=1','short'],
['Обычный юрик LONG','ent','square ниже low','whale_flow yur_long flag=1','yur_long'],
['Обычный юрик SHORT','sig','square выше high','whale_flow yur_short flag=1','yur_short'],
['OTC-аномалия','otc','circle выше всех','trubin_bars otc_suspect=1','otc'],
['Вертикаль «Сигнал»','sig','dash 2px','первый бар дня с crowd-флагом / бар whale','—'],
['Вертикаль «Вход»','ent','solid 2.6px','сигнал + 1 бар','—'],['Вертикаль «Выход»','whs','dashdot 2px','вход + удержание','—'],
['Горизонталь «Стоп»','bear','dot 1.9px','вход ∓ SL б.п.','—'],['Горизонталь «Тейк»','bull','dot 1.9px','вход ± TP б.п.','—'],
['Разделитель дня','cool','dotted 1px','первый бар каждых суток','—'],
['Накопление ↑/↓','bull','две линии','crowd_cum_long_num / crowd_cum_short_num','—'],
 ['Гистограмма OTC','otc','бары |ΔOI|/vol','пороги 2 и 4 пунктиром','—']];
function tabs(){ $('tabs').innerHTML=Object.keys(D).map(s=>`<button class="tab${s===SYM?' on':''}" data-s="${s}">${s}</button>`).join('');
 Array.prototype.forEach.call(document.querySelectorAll('.tab'),b=>b.onclick=()=>{SYM=b.dataset.s;S.ev=0;defaultRange();computeView();refreshRange();tabs();chips();days();legend();evSel();draw();}); }
function chips(){ const c=CUR.counts;
 $('chips').innerHTML=[['баров',CUR.nbars],['тф',CUR.tf+'м'],['скрытый ↑',c.long],['скрытый ↓',c.short],['юрик ↑',c.yur_long],['юрик ↓',c.yur_short],['OTC',c.otc],['точек сценария',CUR.events.length]].map(x=>`<span class="chip">${x[0]} <b>${nf(x[1])}</b></span>`).join(''); }
function days(){ $('dgrid').innerHTML=CUR.days.filter(d=>d.crowd||CUR.days.length<=4).map(d=>{
 const acc=d.crowd==='long'?C.bull:d.crowd==='short'?C.bear:C.cool;
 return `<div class="dcard" style="--acc:${acc}"><div class="d">${d.day} · ${SYM}${d.clean?'':' · НЕЧИСТЫЕ СУТКИ'}</div>
 <h4>${d.crowd?('Толпа в '+d.crowd.toUpperCase()):'Флаг толпы не выставлен'}${d.case?' · кейс '+d.case:''}</h4>
 <dl><dt>Δконтр. FIZ лонг</dt><dd>${nf(d.dl)}</dd><dt>Δконтр. FIZ шорт</dt><dd>${nf(d.ds)}</dd>
 <dt>Δсчетов лонг</dt><dd>${nf(d.dln)}</dd><dt>Δсчетов шорт</dt><dd>${nf(d.dsn)}</dd>
 <dt>Δ YUR лонг</dt><dd>${nf(d.yl)}</dd><dt>Δ YUR шорт</dt><dd>${nf(d.ys)}</dd>
 <dt>ΔOI за сутки</dt><dd>${nf(d.doi)}</dd></dl>
 <div class="act">${d.act||'Действия по методике нет: порог числа счетов не пройден.'}</div></div>`; }).join(''); }
function legend(){ const c=CUR.counts;
 $('lg').querySelector('tbody').innerHTML=LG.map(r=>{
  const col=C[r[1]], n=r[5]&&c[r[5]]!==undefined?nf(c[r[5]]):'—';
  const st=r[2].includes('dash')||r[2].includes('dot')?'dashed':'solid';
  return `<tr><td><b>${r[0]}</b></td><td><span class="sw2" style="border-top-style:${st};border-top-color:${col}"></span></td><td class="mono">${col}</td><td class="mono">${r[2]}</td><td>${r[3]}</td><td class="mono">${n}</td></tr>`; }).join(''); }
function evSel(){ $('ev').innerHTML=CUR.events.map((e,i)=>`<option value="${i}">${e.label}</option>`).join(''); $('ev').value=S.ev; }
function draw(){
 const d=CUR,B=d.bars; if(!B.length)return;
 const src=d.marks.filter(m=>{const v=m.v0||(B[m.i]&&B[m.i].v);return !v||(m.cnt/v)>=S.vis;});
 const byDay={}; src.forEach(m=>{(byDay[m.t.slice(0,10)]=byDay[m.t.slice(0,10)]||[]).push(m);});
 const MK=[]; Object.values(byDay).forEach(list=>{list.sort((a,b)=>Math.abs(b.cnt)-Math.abs(a.cnt)); MK.push(...list.slice(0,S.top));});
 const half=S.w/2, bu={x:[],y:[]},bd={x:[],y:[]},wu={x:[],y:[]},wd={x:[],y:[]},vx=[],vy=[],vc=[],ht=[],ax=[],ay=[],ax2=[],ay2=[];
 B.forEach((b,i)=>{const up=b.c>=b.o,k=up?bu:bd,wk=up?wu:wd;let o=b.o,c=b.c;if(Math.abs(c-o)<(B.__eps||(B.__eps=rngOf(B)*0.002)))c=o+(up?B.__eps:-B.__eps);
  k.x.push(i-half,i+half,i+half,i-half,i-half,null);k.y.push(o,o,c,c,o,null);
  wk.x.push(i,i,null,i,i,null);wk.y.push(b.l,Math.min(o,c),null,Math.max(o,c),b.h,null);
  vx.push(i);vy.push(b.v);vc.push(up?rgba(C.bull,.45):rgba(C.bear,.45));
  ht.push(`${b.t}<br>O ${b.o} H ${b.h}<br>L ${b.l} C ${b.c}<br>Vol ${nf(b.v)}<br>накопл ↑ ${b.cl??'—'} ↓ ${b.cs??'—'}`);
  ax.push(i);ay.push(b.cl);ax2.push(i);ay2.push(b.cs);});
 const T=[];
 [[wu,C.bull],[wd,C.bear]].forEach(([w,col])=>T.push({type:'scatter',mode:'lines',x:w.x,y:w.y,line:{color:col,width:S.wk},hoverinfo:'skip',showlegend:false}));
 [[bu,C.bull],[bd,C.bear]].forEach(([b,col])=>T.push({type:'scatter',mode:'lines',x:b.x,y:b.y,fill:'toself',fillcolor:rgba(col,S.op),line:{color:col,width:1},hoverinfo:'skip',showlegend:false}));
 T.push({type:'scatter',mode:'lines',x:vx,y:B.map(b=>b.c),line:{color:'rgba(0,0,0,0)',width:12},text:ht,hovertemplate:'%{text}<extra></extra>',showlegend:false});
 const vf=S.vol/100,af=S.acc/100,of=S.otc/100;
 if(vf>0)T.push({type:'bar',x:vx,y:vy,yaxis:'y2',marker:{color:vc},width:S.w,hoverinfo:'skip',showlegend:false});
 if(af>0){T.push({type:'scatter',mode:'lines',x:ax,y:ay,yaxis:'y3',line:{color:C.bull,width:1.6},connectgaps:false,hoverinfo:'skip',showlegend:false});
  T.push({type:'scatter',mode:'lines',x:ax2,y:ay2,yaxis:'y3',line:{color:C.bear,width:1.6},connectgaps:false,hoverinfo:'skip',showlegend:false});}
 const R=rngOf(B); const ST={long:['triangle-up',C.jur,-0.02*R],short:['triangle-down',C.whs,0.02*R],yur_long:['square',C.ent,-0.045*R],yur_short:['square',C.sig,0.045*R],otc:['circle',C.otc,0.07*R]};
 const g={long:[],short:[],yur_long:[],yur_short:[],otc:[]};
 MK.forEach(m=>{const b=B[m.i],off=ST[m.side][2];g[m.side].push({x:m.i,y:off<0?b.l+off:b.h+off,
  t:`<b>${m.side}</b><br>${b.t}<br>контрактов ${nf(m.cnt)}<br>счетов ${nf(m.num)}${m.ratio?'<br>на счёт '+m.ratio.toFixed(1):''}`});});
 Object.keys(g).forEach(k=>{if(!g[k].length)return;const st=ST[k];
  T.push({type:'scatter',mode:'markers',x:g[k].map(p=>p.x),y:g[k].map(p=>p.y),text:g[k].map(p=>p.t),hovertemplate:'%{text}<extra></extra>',
   marker:{symbol:st[0],color:st[1],size:k==='otc'?8:13,line:{color:'#fff',width:.8}},showlegend:false});});
 const sh=[],an=[]; const e=CUR.events[S.ev];
 if(of>0){const ov=B.map(b=>Math.abs(b.oi||0)/Math.max(1,b.v));
  T.push({type:'bar',x:vx,y:ov,yaxis:'y4',marker:{color:ov.map(v=>v>=4?C.bear:v>=2?C.sig:rgba(C.otc,.35))},width:S.w,hovertemplate:'OTC %{y:.2f}<extra></extra>',showlegend:false});
  sh.push({type:'line',xref:'paper',yref:'y4',x0:0,x1:1,y0:2,y1:2,line:{color:C.sig,width:1,dash:'dot'}});
  sh.push({type:'line',xref:'paper',yref:'y4',x0:0,x1:1,y0:4,y1:4,line:{color:C.bear,width:1,dash:'dot'}});}
 const showV=S.mk==='all'||S.mk==='v',showH=S.mk==='all'||S.mk==='h';
 d.days.forEach(dd=>{sh.push({type:'line',xref:'x',yref:'paper',x0:dd.i,x1:dd.i,y0:0,y1:1,line:{color:C.cool,width:1,dash:'dot'}});
  if(S.lbl)an.push({x:dd.i,y:1.005,yref:'paper',text:dd.day.slice(5),showarrow:false,font:{size:11,color:C.cool},xanchor:'left'});});
 if(e&&showV){const sig=e.i,ent=Math.min(sig+1,B.length-1),ex=Math.min(ent+S.hd,B.length-1),px=B[ent].o,dir=e.dir==='long'?1:-1;
  const sl=px*(1-dir*S.sl/1e4),tp=px*(1+dir*S.tp/1e4);
  const V=(x,c,da,w)=>sh.push({type:'line',xref:'x',yref:'paper',x0:x,x1:x,y0:0,y1:1,line:{color:c,width:w,dash:da}});
  V(sig,C.sig,'dash',2);V(ent,C.ent,'solid',2.6);V(ex,C.whs,'dashdot',2);
  if(S.lbl){an.push({x:sig,y:1,yref:'paper',text:'СИГНАЛ',showarrow:false,bgcolor:C.sig,font:{size:10,color:'#04070e'},borderpad:3,yanchor:'bottom'});
   an.push({x:ent,y:.95,yref:'paper',text:'ВХОД '+(dir>0?'LONG':'SHORT'),showarrow:false,bgcolor:C.ent,font:{size:10,color:'#fff'},borderpad:3,yanchor:'bottom'});
   an.push({x:ex,y:.9,yref:'paper',text:'ВЫХОД',showarrow:false,bgcolor:C.whs,font:{size:10,color:'#fff'},borderpad:3,yanchor:'bottom'});
   an.push({x:sig,y:.55,yref:'paper',text:e.act,showarrow:false,font:{size:10.5,color:C.tx},bgcolor:rgba(C.sf,.92),bordercolor:C.sig,borderwidth:1,borderpad:4,align:'left',xanchor:'left'});}
  if(showH){const H=(y,c,da,w)=>sh.push({type:'line',xref:'paper',yref:'y',x0:0,x1:1,y0:y,y1:y,line:{color:c,width:w,dash:da}});
   H(sl,C.bear,'dot',1.9);H(tp,C.bull,'dot',1.9);H(px,C.ent,'dashdot',1.2);
   if(S.lbl){[[sl,'СТОП '+Math.round(sl),C.bear],[tp,'ТЕЙК '+Math.round(tp),C.bull],[px,'ВХОД '+Math.round(px),C.ent]].forEach(a=>
    an.push({x:1,xref:'paper',y:a[0],text:a[1],showarrow:false,xanchor:'right',font:{size:10,color:a[2]},bgcolor:rgba(C.sf,.9),bordercolor:a[2],borderwidth:1,borderpad:3}));}}}
 const tv=[],tt=[];let last='';
 B.forEach((b,i)=>{const day=b.day;if(day!==last){tv.push(i);tt.push(day.slice(8,10)+'.'+day.slice(5,7));last=day;}
  else if(i%Math.max(1,Math.round(B.length/40))===0){tv.push(i);tt.push(b.t.slice(11,16));}});
 const lo=Math.min(...B.map(b=>b.l)),hi=Math.max(...B.map(b=>b.h)),pad=(hi-lo)*.08;
 Plotly.react('chart',T,{paper_bgcolor:'rgba(0,0,0,0)',plot_bgcolor:rgba(C.sf,.5),font:{family:'Inter',color:C.dim,size:11},
  margin:{l:10,r:78,t:26,b:34},dragmode:S.drag,hovermode:'closest',shapes:sh,annotations:an,showlegend:false,bargap:.15,
  hoverlabel:{bgcolor:'#121c30',bordercolor:C.ln,font:{family:'JetBrains Mono',size:11,color:C.tx}},
  xaxis:{type:'linear',tickvals:tv,ticktext:tt,showgrid:S.grid,gridcolor:rgba(C.ln,.8),zeroline:false,linecolor:C.ln,rangeslider:{visible:!!S.rs,height:.07}},
  yaxis:{domain:[of+af+vf+.045,1],side:'right',tickformat:(hi<100?',.2f':',.0f'),range:[lo-pad,hi+pad],showgrid:S.grid,gridcolor:rgba(C.ln,.7),zeroline:false,linecolor:C.ln},
  yaxis2:{domain:[of+af+.03,of+af+vf],visible:false,fixedrange:true},
  yaxis3:{domain:[of+.015,of+af],visible:false,fixedrange:true},
  yaxis4:{domain:[0,of],visible:false,fixedrange:true}},CFG);
}
function setWide(){const k=S.wide/100,cw=$('cscroll').clientWidth||$('cscroll').getBoundingClientRect().width;
 $('chart').style.width=Math.max(320,Math.round(cw*k))+'px';Plotly.Plots.resize('chart');}
function zoom(ax,f){const gd=$('chart'),L=gd.layout&&gd.layout[ax];let r=L&&L.range;
 if(!r)r=gd._fullLayout&&gd._fullLayout[ax]&&gd._fullLayout[ax].range;if(!r)return;
 const a=r[0],b=r[1],c=(a+b)/2,h=(b-a)*f/2,o={};o[ax+'.range']=[c-h,c+h];o[ax+'.autorange']=false;Plotly.relayout(gd,o);}
function sync(){$('lw').textContent=S.w.toFixed(2);$('lwk').textContent=S.wk.toFixed(1);$('lop').textContent=S.op.toFixed(2);
 $('lvol').textContent=S.vol;$('lacc').textContent=S.acc;$('lsl').textContent=S.sl;$('ltp').textContent=S.tp;$('lhd').textContent=S.hd;$('lwide').textContent=S.wide;$('ltop').textContent=S.top;$('lvis').textContent=S.vis.toFixed(2);$('lotc').textContent=S.otc;}
function bind(id,k,int){const el=$(id);if(el.type==='checkbox'){el.checked=!!S[k];el.onchange=()=>{S[k]=el.checked?1:0;draw();};}
 else{el.value=S[k];el.oninput=()=>{S[k]=int?parseInt(el.value,10):parseFloat(el.value);sync();draw();};}}
['w','wk','op'].forEach(k=>bind(k,k,false));['vol','acc','sl','tp','hd','wide','top','otc'].forEach(k=>bind(k,k,true));
bind('vis','vis',false);
['grid','lbl','rs','fw'].forEach(k=>bind(k,k));
$('mk').onchange=e=>{S.mk=e.target.value;draw()};$('ev').onchange=e=>{S.ev=+e.target.value;draw()};
$('zxin').onclick=()=>zoom('xaxis',.6);$('zxout').onclick=()=>zoom('xaxis',1/.6);
$('zyin').onclick=()=>zoom('yaxis',.6);$('zyout').onclick=()=>zoom('yaxis',1/.6);
$('zall').onclick=()=>Plotly.relayout('chart',{'xaxis.autorange':true});
$('zauto').onclick=()=>Plotly.relayout('chart',{'yaxis.autorange':true});
$('wheel').onchange=e=>{const v=e.target.value;CFG.scrollZoom=v==='false'?false:v;Plotly.react($('chart'),$('chart').data,$('chart').layout,CFG);};
$('drag').onchange=e=>{S.drag=e.target.value;Plotly.relayout('chart',{dragmode:S.drag});};
$('wide').oninput=e=>{S.wide=+e.target.value;sync();setWide();};
$('fw').onchange=e=>{S.fw=e.target.checked?1:0;document.body.classList.toggle('wide',!!S.fw);setTimeout(setWide,60);};
$('rst').onclick=()=>location.reload();
$('png').onclick=()=>Plotly.downloadImage('chart',{format:'png',width:2200,height:1100,filename:SYM+'_19_20_23_nov'});
$('svg').onclick=()=>{const el=$('chart').querySelector('svg').cloneNode(true);
 el.setAttribute('xmlns','http://www.w3.org/2000/svg');
 const blob=new Blob(['<?xml version="1.0"?>'+new XMLSerializer().serializeToString(el)],{type:'image/svg+xml'});
 const u=URL.createObjectURL(blob),a=document.createElement('a');a.href=u;a.download=SYM+'_19_20_23_nov.svg';a.click();setTimeout(()=>URL.revokeObjectURL(u),1200);};
$('d0').onchange=e=>{S.d0=e.target.value||null;computeView();chips();days();legend();evSel();draw();};
$('d1').onchange=e=>{S.d1=e.target.value||null;computeView();chips();days();legend();evSel();draw();};
$('tf').onchange=e=>{S.tf=e.target.value;computeView();chips();days();legend();evSel();draw();};
$('allr').onclick=()=>{S.d0=null;S.d1=null;$('d0').value='';$('d1').value='';refreshRange();computeView();chips();days();legend();evSel();draw();};
defaultRange();computeView();refreshRange();tabs();chips();days();legend();evSel();sync();draw();setWide();
addEventListener('resize',()=>{Plotly.Plots.resize('chart');setWide();});

/* [ADD] Физики — правила 1:1 из app.py (674–730):
   порог по СЧЁТАМ (d_fiz_*_num), фильтр |контрактов| >= k*|счетов|,
   buy (лонг физиков) — НАД high, sell (шорт физиков) — ПОД low,
   buy+ triangle-up / buy- triangle-down (#26A69A),
   sell+ triangle-down / sell- triangle-up (#EF5350). */
(function(){
  var KEY='trubin_fiz_v2';
  var F={bp:0,sp:0,bm:0,sm:0,thr:50,k:1.5,lbl:0,dyn:1};
  try{var o=JSON.parse(localStorage.getItem(KEY)||'{}');for(var q in o)F[q]=o[q];}catch(e){}
  var aside=document.querySelector('aside'); if(!aside)return;
  var BUY='#26A69A', SELL='#EF5350';
  var css=document.createElement('style');
  css.textContent=
   '.fizgrp{margin-top:14px;padding-top:12px;border-top:1px dashed var(--ln)}'+
   '.fizgrp h3{margin:0 0 8px;font:800 11px/1 Inter,sans-serif;letter-spacing:.14em;text-transform:uppercase;color:var(--dim)}'+
   '.fizgrid{display:grid;grid-template-columns:1fr 1fr;gap:6px;margin:6px 0}'+
   '.fizbtn{font:800 11.5px Inter,sans-serif;padding:9px 6px;border-radius:9px;border:1px solid var(--ln);background:var(--ov);color:var(--dim);cursor:pointer;margin:0;transition:.15s}'+
   '.fizbtn:hover{filter:brightness(1.18)}'+
   '.fizbtn.on{color:#04070e;border-color:transparent}'+
   '.fizbtn[data-f="bp"].on,.fizbtn[data-f="bm"].on{background:linear-gradient(120deg,#26A69A,#00e5a0)}'+
   '.fizbtn[data-f="sp"].on,.fizbtn[data-f="sm"].on{background:linear-gradient(120deg,#EF5350,#ff3b5c)}'+
   '.fizgrp label{display:flex;justify-content:space-between;font:600 12px Inter,sans-serif;margin:8px 0 4px;color:var(--tx)}'+
   '.fizgrp label b{color:var(--otc);font-variant-numeric:tabular-nums}'+
   '.fizgrp input[type=range]{width:100%;accent-color:var(--otc);height:22px}'+
   '.fiztg{display:flex;align-items:center;gap:8px;font:600 12px Inter,sans-serif;margin:6px 0;cursor:pointer;color:var(--tx)}'+
   '.fiztg input{accent-color:var(--bull);width:15px;height:15px}'+
   '.fizreset{width:100%;font:800 11.5px Inter,sans-serif;padding:8px;border-radius:9px;border:1px solid var(--ln);background:var(--ov);color:var(--tx);cursor:pointer;margin-top:8px}'+
   '.fizhint{font:600 11px/1.5 Inter,sans-serif;color:var(--dim);margin-top:8px}'+
   '.fizhint b{color:var(--otc)}';
  document.head.appendChild(css);

  var g=document.createElement('div'); g.className='fizgrp';
  g.innerHTML='<h3>Физики · открытие / закрытие</h3><div class="fizgrid">'+
    '<button class="fizbtn" data-f="bp">🟢 Ф buy +</button>'+
    '<button class="fizbtn" data-f="sp">🔴 Ф sell +</button>'+
    '<button class="fizbtn" data-f="bm">🟢 Ф buy −</button>'+
    '<button class="fizbtn" data-f="sm">🔴 Ф sell −</button></div>'+
    '<label>Порог счетов <b id="lfthr">'+F.thr+'</b></label>'+
    '<input type="range" id="fthr" min="10" max="200" step="5" value="'+F.thr+'">'+
    '<label>Контрактов на счёт ≥ <b id="lfk">'+F.k+'</b></label>'+
    '<input type="range" id="fk" min="1" max="5" step="0.1" value="'+F.k+'">'+
    '<label class="fiztg"><input type="checkbox" id="flbl"'+(F.lbl?' checked':'')+'>Подписи Δсчетов</label>'+
    '<label class="fiztg"><input type="checkbox" id="fdyn"'+(F.dyn?' checked':'')+'>Размер по объёму</label>'+
    '<button class="fizreset" id="freset">✖ Сбросить физиков</button>'+
    '<div class="fizhint" id="fhint">кнопки выключены</div>';
  function findAnchor(root){
    var hs=root.querySelectorAll('h1,h2,h3,h4,h5,summary');
    for(var i=0;i<hs.length;i++){
      if(/сценар/i.test(hs[i].textContent||'')){
        return hs[i].closest('.g,.card,section,.blk')||hs[i].parentElement;
      }
    }
    return null;
  }
  function placeGroup(){
    var a=findAnchor(aside)||findAnchor(document.body);
    if(a&&a.parentNode){a.parentNode.insertBefore(g,a.nextSibling);return true;}
    aside.appendChild(g);return false;
  }
  var placed=placeGroup(),pt=0;
  (function retry(){if(placed||pt++>15)return;setTimeout(function(){placed=placeGroup();retry();},250);})();

  function save(){try{localStorage.setItem(KEY,JSON.stringify(F));}catch(e){}}
  function paint(){Array.prototype.forEach.call(g.querySelectorAll('.fizbtn'),function(b){b.classList.toggle('on',!!F[b.dataset.f]);});}
  function any(){return F.bp||F.sp||F.bm||F.sm;}
  function hint(t){var h=document.getElementById('fhint'); if(h)h.innerHTML=t;}

  function collect(){
    if(typeof CUR==='undefined'||!CUR||!CUR.bars||!CUR.bars.length)return null;
    var B=CUR.bars, lo=Infinity, hi=-Infinity, i;
    for(i=0;i<B.length;i++){if(B[i].l<lo)lo=B[i].l;if(B[i].h>hi)hi=B[i].h;}
    var gap=(hi-lo)*0.035||1, maxC=1;
    for(i=0;i<B.length;i++){
      var a=Math.abs(B[i].fl||0), b2=Math.abs(B[i].fs||0);
      if(a>maxC)maxC=a; if(b2>maxC)maxC=b2;
    }
    // bp/bm: лонг физиков (fln счета, fl контракты) — над high
    // sp/sm: шорт физиков (fsn счета, fs контракты) — под low
    var defs=[['bp','fln','fl', 1,'triangle-up',  BUY,'Ф buy +', 'top center'],
              ['bm','fln','fl',-1,'triangle-down',BUY,'Ф buy −', 'top center'],
              ['sp','fsn','fs', 1,'triangle-down',SELL,'Ф sell +','bottom center'],
              ['sm','fsn','fs',-1,'triangle-up',  SELL,'Ф sell −','bottom center']];
    var out=[], counts={};
    defs.forEach(function(d){
      var x=[],y=[],cd=[],tx=[],sz=[];
      if(F[d[0]]){
        for(var j=0;j<B.length;j++){
          var b=B[j], n=b[d[1]], c=b[d[2]];
          if(n===null||n===undefined||c===null||c===undefined)continue;
          if(d[3]>0){ if(n < F.thr) continue; } else { if(n > -F.thr) continue; }
          if(Math.abs(c) < F.k*Math.abs(n)) continue;
          var isLong=(d[0]==='bp'||d[0]==='bm');
          x.push(j); y.push(isLong ? b.h+gap : b.l-gap);
          cd.push([n,c,b.t]); tx.push(String(n));
          sz.push(F.dyn ? Math.round(8+12*Math.sqrt(Math.abs(c)/maxC)) : 11);
        }
      }
      counts[d[0]]=x.length;
      if(!x.length)return;
      out.push({type:'scatter',mode:F.lbl?'markers+text':'markers',x:x,y:y,name:'FIZ:'+d[0],
        text:tx,textposition:d[7],textfont:{size:9,color:d[5],family:'Inter'},
        marker:{symbol:d[4],color:d[5],size:sz,line:{color:'#04070e',width:1}},
        customdata:cd,showlegend:false,
        hovertemplate:d[6]+' %{customdata[0]} счетов<br>контракты %{customdata[1]}<br>%{customdata[2]}<extra></extra>'});
    });
    return {traces:out,counts:counts};
  }

  function addFiz(){
    var gd=document.getElementById('chart'); if(!gd)return;
    var r=collect(); if(!r)return;
    var tot=r.counts.bp+r.counts.sp+r.counts.bm+r.counts.sm;
    hint(any()
      ? ('buy+ <b>'+r.counts.bp+'</b> · sell+ <b>'+r.counts.sp+'</b> · buy− <b>'+r.counts.bm+'</b> · sell− <b>'+r.counts.sm+'</b><br>всего <b>'+tot+'</b> · порог '+F.thr+' счетов, контрактов ≥ '+F.k+'×')
      : 'кнопки выключены');
    if(r.traces.length)Plotly.addTraces(gd,r.traces);
  }

  var busy=false;
  function handler(){
    if(busy||!any())return;
    var gd=document.getElementById('chart'); if(!gd||!gd.data)return;
    for(var i=0;i<gd.data.length;i++){if((gd.data[i].name||'').indexOf('FIZ:')===0)return;}
    busy=true; try{addFiz();} finally{busy=false;}
  }
  function rebuild(){
    var gd=document.getElementById('chart'); if(!gd||!gd.data)return;
    var keep=gd.data.filter(function(t){return (t.name||'').indexOf('FIZ:')!==0;});
    busy=true;
    Plotly.react(gd,keep,gd.layout,gd._context).then(function(){busy=false;handler();});
  }
  var deb=null;
  function later(){if(deb)clearTimeout(deb);deb=setTimeout(rebuild,70);}

  var tries=0;
  function attach(){
    var gd=document.getElementById('chart');
    if(gd&&typeof gd.on==='function'){gd.on('plotly_afterplot',handler);handler();}
    else if(tries++<50){setTimeout(attach,200);}
  }
  Array.prototype.forEach.call(g.querySelectorAll('.fizbtn'),function(b){
    b.onclick=function(){F[b.dataset.f]=F[b.dataset.f]?0:1;save();paint();rebuild();};
  });
  document.getElementById('fthr').oninput=function(e){F.thr=+e.target.value;document.getElementById('lfthr').textContent=F.thr;save();later();};
  document.getElementById('fk').oninput=function(e){F.k=+e.target.value;document.getElementById('lfk').textContent=F.k;save();later();};
  document.getElementById('flbl').onchange=function(e){F.lbl=e.target.checked?1:0;save();rebuild();};
  document.getElementById('fdyn').onchange=function(e){F.dyn=e.target.checked?1:0;save();rebuild();};
  document.getElementById('freset').onclick=function(){F.bp=F.sp=F.bm=F.sm=0;save();paint();rebuild();hint('кнопки выключены');};
  paint();attach();
})();

</script></body></html>"""
# [ADD] атомарная запись: читатель (Streamlit) не увидит недописанный файл
_tmp = OUT.with_name(OUT.name + '.tmp')
_tmp.write_text(TPL.replace('__DATA__', json.dumps(DATA, ensure_ascii=False)), encoding='utf-8')
_tmp.replace(OUT)
print('Готово:', OUT, '|', round(OUT.stat().st_size/1024), 'КБ')
