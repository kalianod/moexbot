#!/usr/bin/env python3
"""
backtest_engine.py — движок бэктеста 2026 для двух сигнальных ботов:
  - momentum_c1_hedge_bot  (ROC252, TOP-10, SMA10/50, SMA100, ATR trailing 4.0, хедж IMOEX2)
  - moexmomentumbot_sectors (секторный отбор TOP-3, weights 0.4/0.35/0.25, ATR 2.0)

Режимы дней:
  A — индикаторы и сделки только в будни (пн-пт)
  B — индикаторы по будням, сделки исполняются в любой день (включая выходные)

Исполнение: сигнал по close(t), вход/выход по open(t+1). No look-ahead.
Комиссия 0.05% + slippage 0.1% на сторону.

Запуск:  ./venv/bin/python backtest_engine.py
Вывод:   папка backtest_results/ с CSV + summary_all.csv
"""
import sqlite3, json, os, sys, time
from datetime import datetime, date
from collections import defaultdict
from pathlib import Path
import numpy as np

# ---------- Config ----------
BASE_DIR     = Path(__file__).resolve().parent
DB_FILE      = BASE_DIR / 'backtest_2026.db'
SECTORS_FILE = BASE_DIR / 'sectors_config.json'
OUT_DIR      = BASE_DIR / 'backtest_results'
OUT_DIR.mkdir(exist_ok=True)

START_DATE       = date(2026, 1, 1)
END_DATE         = date(2026, 11, 5)
INITIAL_CAPITAL  = 1_000_000.0
COMMISSION       = 0.0005
SLIPPAGE         = 0.001
TOTAL_COST       = COMMISSION + SLIPPAGE  # одна сторона
HEDGE_INDEX      = 'IMOEX2'
BENCHMARK        = 'MCFTR'
# ----------------------------

def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


# ---------- DataLoader ----------
class DataLoader:
    def __init__(self, db_path):
        self.conn = sqlite3.connect(db_path)
        self.data = self._load_all()
        self.calendars = self._build_calendars()
        self._cache = {}  # (symbol, mode) -> np arrays

    def _load_all(self):
        cur = self.conn.execute(
            "SELECT symbol,date,open,high,low,close,volume FROM daily_candles ORDER BY symbol,date")
        d = defaultdict(list)
        for sym, dt, o, h, l, c, v in cur.fetchall():
            d[sym].append((dt, o, h, l, c, v))
        return d

    def _build_calendars(self):
        all_days = sorted({r[0] for r in self.data.get(HEDGE_INDEX, [])})
        trading = sorted({d for d in all_days if date.fromisoformat(d).weekday() < 5})
        return {'A': trading, 'B': all_days}

    def history(self, symbol, mode='A'):
        """Возвращает (dates, open, high, low, close) для режима mode. Кэширует."""
        key = (symbol, mode)
        if key in self._cache:
            return self._cache[key]
        rows = self.data.get(symbol, [])
        if mode == 'A':
            rows = [r for r in rows if date.fromisoformat(r[0]).weekday() < 5]
        if not rows:
            self._cache[key] = None
            return None
        arr = np.array([(r[1], r[2], r[3], r[4]) for r in rows], dtype=float)
        dates = [r[0] for r in rows]
        self._cache[key] = (dates, arr[:,0], arr[:,1], arr[:,2], arr[:,3])
        return self._cache[key]

    def bar_on(self, symbol, dt):
        """Возвращает (o,h,l,c) за конкретный день или None."""
        for r in self.data.get(symbol, []):
            if r[0] == dt:
                return (r[1], r[2], r[3], r[4])
        return None


# ---------- Portfolio ----------
class Portfolio:
    def __init__(self, capital):
        self.cash = capital
        self.positions = {}   # sym -> {'qty','entry','stop','high'}
        self.hedge = None     # {'qty','entry'} если активен
        self.trades = []      # log
        self.equity_curve = []  # [(date, equity)]

    def equity(self):
        # [FIX v2] Возвращает последнее известное equity из equity_curve,
        # а не только cash (иначе buy/open_hedge видели заниженный equity)
        if self.equity_curve:
            return self.equity_curve[-1][1]
        return self.cash

    def mark(self, dt, prices):
        """Пересчитывает equity на дату dt по текущим ценам."""
        eq = self.cash
        for sym, p in self.positions.items():
            px = prices.get(sym)
            if px: eq += p['qty'] * px
        if self.hedge:
            px = prices.get(HEDGE_INDEX)
            if px:
                # [FIX v2] Хедж учитываем как unrealized PnL, не как notional.
                # Шорт: PnL = (entry - current) * |qty|
                eq += (self.hedge['entry'] - px) * abs(self.hedge['qty'])
        self.equity_curve.append((dt, eq))
        return eq

    def buy(self, dt, sym, price, target_weight, total_eq, reason):
        qty = int((total_eq * target_weight) / (price * (1 + TOTAL_COST)))
        if qty <= 0: return None
        cost = qty * price * (1 + TOTAL_COST)
        if cost > self.cash: return None
        self.cash -= cost
        self.positions[sym] = {
            'qty': qty, 'entry': price, 'stop': None, 'high': price,
            'entry_date': dt, 'reason': reason,
        }
        self.trades.append(dict(date=dt, symbol=sym, action='BUY', price=price,
                                 qty=qty, reason=reason, profit_pct=0.0))
        return qty

    def sell(self, dt, sym, price, reason):
        if sym not in self.positions: return
        p = self.positions[sym]
        proceeds = p['qty'] * price * (1 - TOTAL_COST)
        self.cash += proceeds
        pnl_pct = (price - p['entry']) / p['entry'] * 100
        self.trades.append(dict(date=dt, symbol=sym, action='SELL', price=price,
                                 qty=p['qty'], reason=reason, profit_pct=pnl_pct))
        del self.positions[sym]

    def open_hedge(self, dt, price, total_eq):
        qty = -int(total_eq / price) if price > 0 else 0
        if qty == 0: return
        self.hedge = {'qty': qty, 'entry': price, 'entry_date': dt}
        self.trades.append(dict(date=dt, symbol=HEDGE_INDEX, action='HEDGE_OPEN',
                                 price=price, qty=abs(qty), reason='hedge', profit_pct=0.0))

    def close_hedge(self, dt, price):
        if not self.hedge: return
        # [FIX v2] Реализованный PnL шорта зачисляем в cash
        realized = (self.hedge['entry'] - price) * abs(self.hedge['qty'])
        self.cash += realized
        pnl_pct = (self.hedge['entry'] - price) / self.hedge['entry'] * 100
        self.trades.append(dict(date=dt, symbol=HEDGE_INDEX, action='HEDGE_CLOSE',
                                 price=price, qty=abs(self.hedge['qty']),
                                 reason='hedge_close', profit_pct=pnl_pct))
        self.hedge = None


# ---------- Utils ----------
def sma(arr, n):
    if len(arr) < n: return None
    return float(np.mean(arr[-n:]))

def roc(arr, n):
    if len(arr) <= n: return None
    return (arr[-1] / arr[-1-n] - 1) * 100

def atr(high, low, close, n=14):
    if len(close) < n + 1: return None
    tr = np.maximum(high[1:] - low[1:],
         np.maximum(np.abs(high[1:] - close[:-1]),
                    np.abs(low[1:] - close[:-1])))
    return float(np.mean(tr[-n:]))

def d2s(d): return d.isoformat() if hasattr(d, 'isoformat') else str(d)


# ---------- Strategy C1 ----------
class BacktestC1:
    params = dict(top_n=10, rebalance_days=40,
                  sma_fast=10, sma_slow=50, sma_entry=100,
                  atr_mult=4.0, atr_period=14,
                  hedge_sma=200, hedge_thr=0.005)

    def __init__(self, loader, mode, universe, sectors_map=None):
        self.loader = loader
        self.mode = mode
        self.universe = universe
        self.pf = Portfolio(INITIAL_CAPITAL)
        self.last_rebalance = None
        self.reject_stats = defaultdict(int)
        self.pending = []  # list of (action, sym, weight, reason)

    def _calc_snapshot(self, sym, upto_date):
        h = self.loader.history(sym, mode=self.mode)
        if h is None: return None
        dates, o, hi, lo, c = h
        # индекс дня t: первый индекс, где dates[i] > upto_date - 1
        idx = None
        for i, d in enumerate(dates):
            if d > upto_date: break
            idx = i
        if idx is None or idx < 252: return None
        close = c[:idx+1]
        roc252 = roc(close, 252)
        sf = sma(close, self.params['sma_fast'])
        ss = sma(close, self.params['sma_slow'])
        se = sma(close, self.params['sma_entry'])
        at = atr(hi[:idx+1], lo[:idx+1], close, self.params['atr_period'])
        if None in (roc252, sf, ss, se, at): return None
        return dict(sym=sym, price=close[-1], roc252=roc252, sf=sf, ss=ss, se=se, atr=at)

    def _check_hedge(self, dt):
        h = self.loader.history(HEDGE_INDEX, mode=self.mode)
        if h is None: return
        dates, o, hi, lo, c = h
        # найти idx дня dt
        idx = None
        for i, d in enumerate(dates):
            if d > dt: break
            idx = i
        if idx is None or idx < self.params['hedge_sma'] + 1: return
        close = c[idx]
        prev_low = lo[idx-1]
        prev_high = hi[idx-1]
        sma200 = sma(c[:idx+1], self.params['hedge_sma'])
        if sma200 is None: return
        enabled = close > sma200
        thr = self.params['hedge_thr']
        if enabled and self.pf.hedge is None and close < prev_low*(1-thr):
            self.pending.append(('HEDGE_OPEN', HEDGE_INDEX, None, 'hedge_signal'))
        elif self.pf.hedge and close > prev_high*(1+thr):
            self.pending.append(('HEDGE_CLOSE', HEDGE_INDEX, None, 'hedge_close'))

    def _check_exits(self, dt, snapshots):
        for sym in list(self.pf.positions.keys()):
            p = self.pf.positions[sym]
            snap = snapshots.get(sym)
            if not snap: continue
            px = snap['price']
            if px > p['high']: p['high'] = px
            # ATR trailing
            if p['high'] - self.params['atr_mult'] * snap['atr'] > px:
                self.pending.append(('SELL', sym, None, 'atr_stop'))
                continue
            # SMA exit
            if px < snap['ss']:
                self.pending.append(('SELL', sym, None, 'sma_exit'))
                continue
            # ROC<=0
            if snap['roc252'] <= 0:
                self.pending.append(('SELL', sym, None, 'roc_neg'))

    def _do_rebalance(self, dt, snapshots):
        # фильтры
        cands = []
        for sym in self.universe:
            if sym == HEDGE_INDEX or sym == BENCHMARK: continue
            s = snapshots.get(sym)
            if s is None:
                self.reject_stats['no_data'] += 1; continue
            if s['roc252'] <= 0: self.reject_stats['roc'] += 1; continue
            if s['sf'] <= s['ss']: self.reject_stats['trend'] += 1; continue
            if s['price'] <= s['se']: self.reject_stats['entry'] += 1; continue
            cands.append(s)
        cands.sort(key=lambda x: x['roc252'], reverse=True)
        top = cands[:self.params['top_n']]
        top_syms = {s['sym'] for s in top}
        # pending sell для тех, кто вылетел
        for sym in list(self.pf.positions.keys()):
            if sym not in top_syms:
                self.pending.append(('SELL', sym, None, 'rotation'))
        # pending buy для новых
        for s in top:
            if s['sym'] not in self.pf.positions:
                self.pending.append(('BUY', s['sym'], 1.0/self.params['top_n'], 'rebalance'))
        self.last_rebalance = date.fromisoformat(dt) if isinstance(dt, str) else dt

    def run(self):
        cal = self.loader.calendars[self.mode]
        cal = [d for d in cal if START_DATE <= date.fromisoformat(d) <= END_DATE]
        log(f"[C1 mode={self.mode} N={len(self.universe)}] старт {cal[0]} … {cal[-1]} ({len(cal)} дней)")
        for i, dt_str in enumerate(cal):
            dt = date.fromisoformat(dt_str)
            # 1. Исполняем pending по open(dt)
            for act, sym, w, reason in self.pending:
                bar = self.loader.bar_on(sym, dt_str)
                if bar is None: continue
                if act == 'BUY':
                    eq = self.pf.equity()
                    # пересчёт для нового equity: используем цены на close предыдущего дня
                    # для простоты — equity на текущий момент
                    self.pf.buy(dt, sym, bar[0], w, eq, reason)
                elif act == 'SELL':
                    self.pf.sell(dt, sym, bar[0], reason)
                elif act == 'HEDGE_OPEN':
                    eq = self.pf.equity()
                    self.pf.open_hedge(dt, bar[0], eq)
                elif act == 'HEDGE_CLOSE':
                    self.pf.close_hedge(dt, bar[0])
            self.pending = []
            # 2. Считаем снапшоты на close(dt)
            snapshots = {}
            for sym in self.universe:
                if sym == HEDGE_INDEX or sym == BENCHMARK: continue
                s = self._calc_snapshot(sym, dt_str)
                if s: snapshots[sym] = s
            # 3. Хедж и выходы
            self._check_hedge(dt_str)
            self._check_exits(dt_str, snapshots)
            # 4. Ребаланс
            need_reb = (self.last_rebalance is None or
                        (dt - self.last_rebalance).days >= self.params['rebalance_days'])
            if need_reb and self.pf.hedge is None:
                self._do_rebalance(dt_str, snapshots)
            # 5. mark-to-market
            prices = {sym: s['price'] for sym, s in snapshots.items()}
            hb = self.loader.bar_on(HEDGE_INDEX, dt_str)
            if hb: prices[HEDGE_INDEX] = hb[3]
            self.pf.mark(dt_str, prices)
        log(f"[C1 mode={self.mode}] завершено. equity={self.pf.equity():,.0f}")
        return self.pf, dict(self.reject_stats)


# ---------- Strategy Sectors ----------
class BacktestSectors:
    params = dict(sma_fast=10, sma_slow=30, atr_mult=2.0, atr_period=14,
                  min_12m_momentum=0.0, max_active=30,
                  weights=dict(m12=0.40, m6=0.35, m1=0.25),
                  min_stop_loss_percent=5.0, max_stop_loss_percent=20.0)

    def __init__(self, loader, mode, universe, sectors_map):
        self.loader = loader; self.mode = mode
        self.universe = universe; self.sectors_map = sectors_map
        self.pf = Portfolio(INITIAL_CAPITAL)
        self.pending = []
        self.reject_stats = defaultdict(int)
        self.top_n_by_sector = self._top_n_by_sector()

    def _top_n_by_sector(self):
        d = {}
        for sector, data in self.sectors_map.get('sectors', {}).items():
            d[sector] = data.get('top_n', 3)
        return d

    def _mom_by_calendar(self, sym, upto_date):
        """Моментум по календарным датам (как в moexmomentumbot_sectors)."""
        h = self.loader.history(sym, mode=self.mode)
        if h is None: return None
        dates, o, hi, lo, c = h
        idx = None
        for i, d in enumerate(dates):
            if d > upto_date: break
            idx = i
        if idx is None or idx < 252: return None
        # найти цену на date - X дней
        from datetime import timedelta as _td
        def price_back(days):
            # [FIX v2] Убрана заглушка np.timedelta64(0). Ищем цену на дату upto - days
            target = (date.fromisoformat(upto_date) - _td(days=days)).isoformat()
            for j in range(idx, -1, -1):
                if dates[j] <= target:
                    return c[j]
            return None
        p_now = c[idx]
        p1m = price_back(30); p6m = price_back(180); p12m = price_back(365)
        if None in (p_now, p1m, p6m, p12m): return None
        m1 = (p_now/p1m - 1)*100 if p1m>0 else 0
        m6 = (p_now/p6m - 1)*100 if p6m>0 else 0
        m12 = (p_now/p12m - 1)*100 if p12m>0 else 0
        w = self.params['weights']
        comb = m12*w['m12'] + m6*w['m6'] + m1*w['m1']
        sf = sma(c[:idx+1], self.params['sma_fast'])
        ss = sma(c[:idx+1], self.params['sma_slow'])
        at = atr(hi[:idx+1], lo[:idx+1], c[:idx+1], self.params['atr_period'])
        if None in (sf, ss, at): return None
        return dict(sym=sym, price=p_now, m12=m12, m6=m6, m1=m1, comb=comb,
                    sf=sf, ss=ss, atr=at, sector=self.sectors_map_symbol(sym))

    def sectors_map_symbol(self, sym):
        # уже передали: нужно из sector_map
        for sector, data in self.sectors_map.get('sectors', {}).items():
            for s in data.get('stocks', []):
                if (s.get('Ticker') or '').upper() == sym:
                    return sector
        return 'Other'

    def _check_bench(self, upto_date=None):
        h = self.loader.history(BENCHMARK, mode=self.mode)
        if h is None: return None
        dates, o, hi, lo, c = h
        # [FIX v4] Бенчмарк считается НА ДАТУ СИГНАЛА, а не на конец ряда.
        # Устранён look-ahead: раньше фильтр видел итог всего окна вперёд.
        # upto_date=None -> прежнее поведение (обратная совместимость).
        if upto_date is None:
            idx = len(c) - 1
        else:
            idx = None
            for i, d in enumerate(dates):
                if d > upto_date: break
                idx = i
            if idx is None: return None
        # смещение 179 сохранено точно как в исходном c[-1]/c[-180]
        if idx < 179: return None
        return (c[idx]/c[idx-179] - 1)*100

    def _check_exits(self, dt, snaps):
        for sym in list(self.pf.positions.keys()):
            p = self.pf.positions[sym]; s = snaps.get(sym)
            if not s: continue
            px = s['price']
            if px > p['high']: p['high'] = px
            # ATR стоп с ограничениями 5-20%
            new_stop = p['high'] - self.params['atr_mult'] * s['atr']
            pct = (px - new_stop) / px * 100 if px > 0 else 0
            if pct < self.params['min_stop_loss_percent']:
                new_stop = px * (1 - self.params['min_stop_loss_percent']/100)
            elif pct > self.params['max_stop_loss_percent']:
                new_stop = px * (1 - self.params['max_stop_loss_percent']/100)
            p['stop'] = max(new_stop, 0.01)
            if px <= p['stop']:
                self.pending.append(('SELL', sym, None, 'atr_stop')); continue
            if s['m12'] < 0:
                self.pending.append(('SELL', sym, None, 'mom12_neg')); continue
            if s['sf'] <= s['ss']:
                self.pending.append(('SELL', sym, None, 'sma_signal'))

    def _do_rebalance(self, dt, snaps, bench6):
        # [FIX v3 2026-11-05] Мягкая ротация (как в оригинальном moexmomentumbot_sectors):
        #  - если активных < max_active: купить нового кандидата
        #  - иначе: найти ХУДШЕГО в портфеле; если новый СИЛЬНЕЕ — заменить только его
        #  - иначе: ничего не делать
        # Отличие от прежнего: не закрываем всех "вылетевших" — только слабейшего по замене.
        by_sector = defaultdict(list)
        for sym, s in snaps.items():
            if s['m12'] < self.params['min_12m_momentum']:
                self.reject_stats['mom12'] += 1; continue
            if s['sf'] <= s['ss']:
                self.reject_stats['trend'] += 1; continue
            if bench6 is not None and s['m6'] <= bench6:
                self.reject_stats['bench'] += 1; continue
            by_sector[s['sector']].append(s)

        candidates = []
        for sector, items in by_sector.items():
            items.sort(key=lambda x: x['comb'], reverse=True)
            top_n = self.top_n_by_sector.get(sector, 3)
            candidates.extend(items[:top_n])
        candidates.sort(key=lambda x: x['comb'], reverse=True)
        candidates = candidates[:self.params['max_active']]

        w = 1.0 / self.params['max_active']  # фиксированный вес 1/30
        n_buy = sum(1 for p in self.pending if p[0] == 'BUY')
        n_sell = sum(1 for p in self.pending if p[0] == 'SELL')
        held = set(self.pf.positions.keys())
        sell_set = {p[1] for p in self.pending if p[0] == 'SELL'}

        for s in candidates:
            sym = s['sym']
            if sym in held or sym in {p[1] for p in self.pending if p[0] == 'BUY'}:
                continue
            n_active_after = len(self.pf.positions) + n_buy - n_sell
            if n_active_after < self.params['max_active']:
                self.pending.append(('BUY', sym, w, 'rebalance_new'))
                n_buy += 1
            else:
                # ищем худшего среди тех, кого ещё не продаём
                worst_sym, worst_score = None, None
                for h in held:
                    if h in sell_set: continue
                    hs = snaps.get(h)
                    sc = hs['comb'] if hs else -1e9
                    if worst_score is None or sc < worst_score:
                        worst_score, worst_sym = sc, h
                if worst_sym and worst_score is not None and s['comb'] > worst_score:
                    self.pending.append(('SELL', worst_sym, None, 'rotation_replace'))
                    self.pending.append(('BUY', sym, w, 'rebalance_replace'))
                    n_sell += 1; n_buy += 1
                    sell_set.add(worst_sym)
                # иначе: ничего не делаем (все в портфеле сильнее нового)

    def run(self):
        cal = self.loader.calendars[self.mode]
        cal = [d for d in cal if START_DATE <= date.fromisoformat(d) <= END_DATE]
        log(f"[Sectors mode={self.mode} N={len(self.universe)}] старт {cal[0]} … {cal[-1]} ({len(cal)} дней)")
        last_reb = None
        for dt_str in cal:
            dt = date.fromisoformat(dt_str)
            for act, sym, w, reason in self.pending:
                bar = self.loader.bar_on(sym, dt_str)
                if bar is None: continue
                if act == 'BUY':
                    eq = self.pf.equity()
                    self.pf.buy(dt, sym, bar[0], w, eq, reason)
                elif act == 'SELL':
                    self.pf.sell(dt, sym, bar[0], reason)
            self.pending = []
            snaps = {}
            for sym in self.universe:
                if sym == HEDGE_INDEX or sym == BENCHMARK: continue
                s = self._mom_by_calendar(sym, dt_str)
                if s: snaps[sym] = s
            self._check_exits(dt_str, snaps)
            bench6 = self._check_bench(dt_str)  # [FIX v4] без заглядывания вперёд
            need_reb = (last_reb is None or (dt - last_reb).days >= 1)  # в боте ребаланс при каждом check
            if need_reb:
                self._do_rebalance(dt_str, snaps, bench6)
                last_reb = dt
            prices = {sym: s['price'] for sym, s in snaps.items()}
            hb = self.loader.bar_on(HEDGE_INDEX, dt_str)
            if hb: prices[HEDGE_INDEX] = hb[3]
            self.pf.mark(dt_str, prices)
        log(f"[Sectors mode={self.mode}] завершено. equity={self.pf.equity():,.0f}")
        return self.pf, dict(self.reject_stats)


# ---------- Report ----------
def monthly_report(equity_curve, benchmark_curve=None):
    """equity_curve: [(date_str, equity)]; benchmark: [(date_str, price)]"""
    by_month = defaultdict(list)
    for d, eq in equity_curve:
        by_month[d[:7]].append((d, eq))
    bench_by_month = defaultdict(list)
    if benchmark_curve:
        for d, px in benchmark_curve:
            bench_by_month[d[:7]].append((d, px))
    rows = []
    prev_eq = None; prev_bench = None
    for ym in sorted(by_month.keys()):
        vals = by_month[ym]
        eq_first = vals[0][1]; eq_last = vals[-1][1]
        ret = (eq_last/eq_first - 1)*100 if eq_first > 0 else 0
        mdd = 0.0; peak = eq_first
        for _, eq in vals:
            peak = max(peak, eq)
            dd = (peak - eq)/peak*100 if peak > 0 else 0
            mdd = max(mdd, dd)
        bench_ret = None
        if bench_by_month.get(ym):
            bvals = bench_by_month[ym]
            if bvals[0][1] > 0:
                bench_ret = (bvals[-1][1]/bvals[0][1] - 1)*100
        rows.append(dict(month=ym, equity_first=eq_first, equity_last=eq_last,
                          ret_pct=ret, max_dd_pct=mdd, bench_ret_pct=bench_ret,
                          alpha_pct=(ret - bench_ret) if bench_ret is not None else None))
    return rows

def summary_stats(equity_curve, trades, capital):
    if not equity_curve: return {}
    eq = [e for _, e in equity_curve]
    dates = [d for d, _ in equity_curve]
    total_ret = (eq[-1]/capital - 1)*100
    peak = capital; mdd = 0.0
    for e in eq:
        peak = max(peak, e)
        mdd = max(mdd, (peak - e)/peak*100)
    # daily returns
    daily = []
    for i in range(1, len(eq)):
        if eq[i-1] > 0:
            daily.append(eq[i]/eq[i-1] - 1)
    daily = np.array(daily) if daily else np.array([0])
    mean_d = daily.mean(); std_d = daily.std()
    neg = daily[daily < 0]
    std_neg = neg.std() if len(neg) > 0 else 1e-9
    sharpe = mean_d/std_d*np.sqrt(252) if std_d > 0 else 0
    sortino = mean_d/std_neg*np.sqrt(252) if std_neg > 0 else 0
    closed = [t for t in trades if t['action'] == 'SELL']
    wins = [t for t in closed if t['profit_pct'] > 0]
    losses = [t for t in closed if t['profit_pct'] <= 0]
    win_rate = len(wins)/len(closed)*100 if closed else 0
    gross_win = sum(t['profit_pct'] for t in wins)
    gross_loss = abs(sum(t['profit_pct'] for t in losses))
    profit_factor = (gross_win/gross_loss) if gross_loss > 0 else 0
    def _to_date(x):
        if isinstance(x, str):
            return date.fromisoformat(x)
        return x  # уже date
    weekend_trades = sum(1 for t in trades
                         if _to_date(t['date']).weekday() >= 5)
    return dict(total_ret_pct=total_ret, mdd_pct=mdd,
                 sharpe=sharpe, sortino=sortino,
                 n_trades=len(trades), n_closed=len(closed),
                 win_rate_pct=win_rate, profit_factor=profit_factor,
                 n_weekend_trades=weekend_trades,
                 weekend_pct=(weekend_trades/len(trades)*100 if trades else 0),
                 final_equity=eq[-1])


# ---------- Main ----------
def load_sectors_map():
    with open(SECTORS_FILE, 'r', encoding='utf-8') as f:
        return json.load(f)

def main():
    t0 = time.time()
    log("=== backtest_engine.py старт ===")
    loader = DataLoader(DB_FILE)
    sectors_map = load_sectors_map()

    # Наборы
    all_syms = [s for s in loader.data.keys()
                if s not in (HEDGE_INDEX, BENCHMARK, 'IMOEX')]  # IMOEX — индекс, не акция
    level12 = set()
    cur = loader.conn.execute("SELECT symbol FROM ticker_meta WHERE listlevel IN (1,2)")
    for (s,) in cur.fetchall():
        if s in all_syms: level12.add(s)
    level12 = sorted(level12)
    all_syms = sorted(all_syms)
    log(f"Набор level12: {len(level12)} тикеров")
    log(f"Набор all:     {len(all_syms)} тикеров")

    # benchmark curve для режима
    bench_curve_A = loader.history(BENCHMARK, mode='A')
    bench_curve_B = loader.history(BENCHMARK, mode='B')

    results = []
    for strategy_cls, sname in [(BacktestC1, 'C1'), (BacktestSectors, 'Sectors')]:
        for mode in ['A', 'B']:
            for uname, uni in [('level12', level12), ('all', all_syms)]:
                tag = f"{sname}_{mode}_{uname}"
                log(f"\n--- {tag} ---")
                if strategy_cls is BacktestC1:
                    bt = strategy_cls(loader, mode, uni)
                else:
                    bt = strategy_cls(loader, mode, uni, sectors_map)
                pf, rejects = bt.run()

                # benchmark
                bench = bench_curve_A if mode == 'A' else bench_curve_B
                bench_curve = []
                if bench:
                    bdates = bench[0]; bclose = bench[4]
                    for i, d in enumerate(bdates):
                        if START_DATE <= date.fromisoformat(d) <= END_DATE:
                            bench_curve.append((d, bclose[i]))

                stats = summary_stats(pf.equity_curve, pf.trades, INITIAL_CAPITAL)
                stats['tag'] = tag
                stats['strategy'] = sname
                stats['mode'] = mode
                stats['universe'] = uname
                stats['n_universe'] = len(uni)
                stats['rejects'] = rejects
                results.append(stats)

                # CSV: trades, monthly, equity
                import csv
                # trades
                with open(OUT_DIR / f"{tag}_trades.csv", 'w', newline='', encoding='utf-8') as f:
                    w = csv.DictWriter(f, fieldnames=['date','symbol','action','price','qty','reason','profit_pct'])
                    w.writeheader(); w.writerows(pf.trades)
                # monthly
                mrows = monthly_report(pf.equity_curve, bench_curve)
                with open(OUT_DIR / f"{tag}_monthly.csv", 'w', newline='', encoding='utf-8') as f:
                    w = csv.DictWriter(f, fieldnames=['month','equity_first','equity_last','ret_pct',
                                                       'max_dd_pct','bench_ret_pct','alpha_pct'])
                    w.writeheader(); w.writerows(mrows)
                # equity
                with open(OUT_DIR / f"{tag}_equity.csv", 'w', newline='', encoding='utf-8') as f:
                    w = csv.writer(f); w.writerow(['date','equity']); w.writerows(pf.equity_curve)
                log(f"    stats: ret={stats['total_ret_pct']:+.2f}%  mdd={stats['mdd_pct']:.2f}%  "
                    f"sharpe={stats['sharpe']:.2f}  trades={stats['n_trades']}  weekend={stats['n_weekend_trades']}")

    # summary_all.csv
    import csv
    with open(OUT_DIR / 'summary_all.csv', 'w', newline='', encoding='utf-8') as f:
        cols = ['tag','strategy','mode','universe','n_universe','total_ret_pct','mdd_pct',
                'sharpe','sortino','n_trades','n_closed','win_rate_pct','profit_factor',
                'n_weekend_trades','weekend_pct','final_equity']
        w = csv.DictWriter(f, fieldnames=cols, extrasaction='ignore')
        w.writeheader(); w.writerows(results)

    log(f"\n=== Готово за {time.time()-t0:.1f} с ===")
    log(f"Файлы: {OUT_DIR}/")
    # Краткая сводка в консоль
    print("\n=== ИТОГОВАЯ ТАБЛИЦА ===")
    print(f"{'tag':<28} {'ret%':>8} {'mdd%':>7} {'sharpe':>7} {'trades':>7} {'weekend':>8}")
    for r in results:
        print(f"{r['tag']:<28} {r['total_ret_pct']:>+7.2f} {r['mdd_pct']:>7.2f} "
              f"{r['sharpe']:>7.2f} {r['n_trades']:>7} {r['n_weekend_trades']:>8}")

if __name__ == '__main__':
    main()
