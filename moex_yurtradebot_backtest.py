#!/usr/bin/env python3
"""
moex_yurtradebot_backtest.py
[PHASE 1, mode A] Backtest триггера yur_limit_absorption.

Читает ТОЛЬКО из futoi.db (read-only):
  - yur_limit_absorption (сигналы)
  - candles_cache (5min OHLCV)

Зеркалирует логику moex_gridbot_squeeze.py:
  - Entry: open бара B, где сигнал был на баре B-5min (bar_ts = begin сигнального бара)
  - Direction: YUR_LIMIT_BUY_ABSORPTION -> LONG, YUR_SHORT_BUILD -> SHORT
  - Conflict: (symbol, bar_ts) с ОБОИМИ сигналами -> skip обоих
  - Max concurrent positions: 1
  - Max entries per 60 min: 2
  - Hour window: 10 <= hour < 19 (по begin entry бара)
  - Initial SL: 100 пунктов
  - Trailing: 150 пунктов от экстремума, активируется только при new_sl > entry_price (LONG) / new_sl < entry_price (SHORT)
  - SL интрабар по high/low, с gap-protection (fill по open, если гэп пробил SL)
  - EOD: bar.hour >= 18 AND bar.minute >= 55 -> close по close +/- slippage
  - Commission: 15 руб/круг, Slippage: 2 пункта на сторону
  - Daily kill-switch: 4 убытка ИЛИ -2000 руб
  - daily_losses инкрементится только при pnl < 0

НЕ пишет в futoi.db. Пишет только в moex_yurtradebot_backtest_results/.
"""

import sqlite3
import pandas as pd
import numpy as np
import json
import logging
import argparse
from pathlib import Path

BASE_DIR = Path('/home/kalian/moexbot')
DB_PATH = BASE_DIR / 'futoi.db'
RESULTS_DIR = BASE_DIR / 'moex_yurtradebot_backtest_results'

# [NEW] CONFIG зеркалирует moex_gridbot_squeeze.py CONFIG (параметры по умолчанию)
CONFIG = {
    "start_hour": 10,
    "end_hour": 19,
    "point_cost": 1,
    "commission": 15.0,
    "slippage_points": 2,
    "initial_sl_points": 100,
    "trailing_distance_points": 150,
    "max_concurrent_positions": 2,  # [MOD 2026-11-11] was 1, now 2 per user request
    "max_entries_per_60_min": 2,
    "max_daily_loss_rub": 2000.0,
    "max_daily_losses": 4,
    "safe_mode": True,  # backtest always simulated, поле для совместимости
}

# [NEW] Маппинг signal_type -> direction
SIGNAL_DIRECTION = {
    "YUR_LIMIT_BUY_ABSORPTION": "LONG",
    "YUR_SHORT_BUILD": "SHORT",
}

# [FIX 2026-11-11] Slippage per symbol.
# Причина: API BCS возвращает minimumStep/stepPrice:
#   SiZ6: minStep=1,  stepPrice=1   -> slippage 2 pt реалистично
#   MXZ6: minStep=25, stepPrice=25  -> slippage 2 pt физически невозможен
#                                       (цена котируется шагом 25)
# Использование cfg['slippage_points'] (=2) для MXZ6 завышает PnL
# на ~23 pt/сторону * 2 стороны * N сделок.
# Глобальный cfg['slippage_points'] остаётся fallback для backwards compat.
SLIPPAGE_BY_SYMBOL = {
    'SiZ6': 2,
    'SiU6': 2,
    'MXZ6': 25,
}
DEFAULT_SLIPPAGE = 2


def load_signals_A(conn, symbol):
    """[NEW, mode A] Чтение сигналов из yur_limit_absorption (read-only)."""
    df = pd.read_sql_query(
        "SELECT symbol, bar_ts, signal_type, status, "
        "       delta_share_pct, short_share_pct "
        "FROM yur_limit_absorption "
        "WHERE symbol = ? AND status = 'production' "
        "ORDER BY bar_ts",
        conn, params=(symbol,), parse_dates=["bar_ts"],
    )
    return df


def load_candles(conn, symbol):
    """[NEW] Чтение OHLCV свечей из candles_cache (read-only, 5min)."""
    df = pd.read_sql_query(
        "SELECT begin, open, high, low, close "
        "FROM candles_cache "
        "WHERE symbol = ? AND period = '5min' "
        "ORDER BY begin",
        conn, params=(symbol,), parse_dates=["begin"],
    )
    return df


def mark_conflicts(signals):
    """[NEW] Возвращает set bar_ts, где на одном (symbol, bar_ts) есть ОБА типа сигнала.
    Такие бары в бэктесте пропускаются ПОЛНОСТЬЮ (оба сигнала игнорируются)."""
    if signals.empty:
        return set()
    by_bar = signals.groupby("bar_ts")["signal_type"].nunique()
    return set(by_bar[by_bar > 1].index.tolist())


class BacktestResult:
    """[NEW] Контейнер результатов прогона."""
    def __init__(self):
        self.trades = []
        self.events = []  # ENTRY/SKIP лог для диагностики


def simulate(symbol, signals, candles, conflict_bars, cfg, direction_map=None,
             trend_map=None):
    """
    [MOD 2026-11-10] exit_mode from cfg:
      - 'trail' (default): initial SL + trailing, as before
      - 'time': no SL/trailing; close after cfg['time_exit_min'] minutes
                at bar close. EOD and daily kill-switch still apply.
    trend_map (if provided): skip entries not aligned with daily trend.
    """
    """
    [NEW] Основной цикл бэктеста. Зеркалирует структуру moex_gridbot_squeeze.run:
      for each bar B:
        - process_exits_and_trailing(B)
        - process_entries(B)

    Сигнал на yur_limit_absorption.bar_ts = begin сигнального бара T.
    Entry bar B = T + 5min, вход по B.open.
    Поиск сигнала: signals[bar_ts == B.begin - 5min].
    """
    if direction_map is None:
        direction_map = SIGNAL_DIRECTION
    # [FIX 2026-11-11] Per-symbol slippage overrides cfg['slippage_points']
    # if symbol is known. See SLIPPAGE_BY_SYMBOL comment.
    slip = SLIPPAGE_BY_SYMBOL.get(symbol, cfg.get("slippage_points", DEFAULT_SLIPPAGE))
    result = BacktestResult()
    if candles.empty or signals.empty:
        return result

    # Индекс сигналов: bar_ts -> список записей
    sig_by_ts = {}
    for _, row in signals.iterrows():
        sig_by_ts.setdefault(row["bar_ts"], []).append(row)

    open_positions = []
    daily_losses = 0
    daily_loss_rub = 0.0
    entry_history_ts = []
    stop_trading_today = False
    current_date = None

    for _, bar in candles.iterrows():
        bar_begin = pd.to_datetime(bar["begin"])
        row_date = str(bar_begin.date())

        # Reset daily state on new date
        if current_date != row_date:
            current_date = row_date
            daily_losses = 0
            daily_loss_rub = 0.0
            entry_history_ts = []
            stop_trading_today = False

        # ================= EXITS / TRAILING =================
        still_open = []
        is_eod = (bar_begin.hour >= (cfg["end_hour"] - 1)) and (bar_begin.minute >= 55)
        exit_mode = cfg.get("exit_mode", "trail")
        time_exit_bars = int(cfg.get("time_exit_min", 0) // 5) if exit_mode == "time" else 0

        for pos in open_positions:
            exited = False
            pnl = 0.0
            reason = ""
            exit_price = 0.0

            if stop_trading_today or is_eod:
                sl = slip  # [FIX 2026-11-11] per-symbol slippage
                exit_price = bar["close"] - sl if pos["type"] == "LONG" else bar["close"] + sl
                pnl = (exit_price - pos["entry_price"]) * cfg["point_cost"] - cfg["commission"] \
                    if pos["type"] == "LONG" else \
                    (pos["entry_price"] - exit_price) * cfg["point_cost"] - cfg["commission"]
                reason = "DAILY_STOP" if stop_trading_today else "EOD"
                exited = True
            elif exit_mode == "time":
                # [NEW 2026-11-10] Time-based exit: close after N bars from entry
                bars_since = int((bar_begin - pos["entry_time"]).total_seconds() // 300)
                if bars_since >= time_exit_bars:
                    sl = slip  # [FIX 2026-11-11] per-symbol slippage
                    exit_price = bar["close"] - sl if pos["type"] == "LONG" else bar["close"] + sl
                    pnl = (exit_price - pos["entry_price"]) * cfg["point_cost"] - cfg["commission"] \
                        if pos["type"] == "LONG" else \
                        (pos["entry_price"] - exit_price) * cfg["point_cost"] - cfg["commission"]
                    reason = "TIMEOUT"
                    exited = True
            else:
                # SL check с gap-protection: fill = min(SL, open) для LONG, max(SL, open) для SHORT
                if pos["type"] == "LONG" and bar["low"] <= pos["current_sl"]:
                    fill = min(pos["current_sl"], bar["open"])
                    exit_price = fill - slip  # [FIX 2026-11-11] per-symbol slippage
                    pnl = (exit_price - pos["entry_price"]) * cfg["point_cost"] - cfg["commission"]
                    reason = "SL"
                    exited = True
                elif pos["type"] == "SHORT" and bar["high"] >= pos["current_sl"]:
                    fill = max(pos["current_sl"], bar["open"])
                    exit_price = fill + slip  # [FIX 2026-11-11] per-symbol slippage
                    pnl = (pos["entry_price"] - exit_price) * cfg["point_cost"] - cfg["commission"]
                    reason = "SL"
                    exited = True

            if exited:
                result.trades.append({
                    "entry_time": pos["entry_time"],
                    "exit_time": bar_begin,
                    "type": pos["type"],
                    "entry_price": float(pos["entry_price"]),
                    "exit_price": float(exit_price),
                    "pnl": float(pnl),
                    "reason": reason,
                })
                if pnl < 0:
                    daily_losses += 1
                    daily_loss_rub += pnl
                    if daily_loss_rub <= -cfg["max_daily_loss_rub"]:
                        stop_trading_today = True
                if daily_losses >= cfg["max_daily_losses"]:
                    stop_trading_today = True
            else:
                # Trailing update: только если новая SL лучше entry_price
                if pos["type"] == "LONG":
                    pos["max_high"] = max(pos["max_high"], bar["high"])
                    new_sl = pos["max_high"] - cfg["trailing_distance_points"]
                    if new_sl > pos["entry_price"]:
                        pos["current_sl"] = max(pos["current_sl"], new_sl)
                else:
                    pos["min_low"] = min(pos["min_low"], bar["low"])
                    new_sl = pos["min_low"] + cfg["trailing_distance_points"]
                    if new_sl < pos["entry_price"]:
                        pos["current_sl"] = min(pos["current_sl"], new_sl)
                still_open.append(pos)

        open_positions = still_open

        # ================= ENTRIES =================
        # [MOD 2026-11-10] Signal-first check + full observability.
        # Filter order preserved. Every skip is now logged with reason.
        # [FIX 2026-11-11] EOD guard: no new entries at 18:55+.
        # Причина: is_eod = hour>=18 AND minute>=55 закрывает открытые
        # позиции на этом баре, но 10<=hour<19 разрешало вход. Результат:
        # вход на 18:55, next bar 19:00, позиция висит вне EOD-окна.
        # Подтверждено: trades_SiU6_B.csv, entry 2026-08-20 18:55:00,
        # exit 19:55:00 (60 мин вне торгового окна).
        minutes_of_day = bar_begin.hour * 60 + bar_begin.minute
        eod_no_entry_minutes = (cfg["end_hour"] - 1) * 60 + 55  # 18*60+55=1135
        if minutes_of_day >= eod_no_entry_minutes:
            # Silent skip -- entry is blocked by EOD cutoff
            continue
        previous_bar_time = bar_begin - pd.Timedelta(minutes=5)
        sigs = sig_by_ts.get(previous_bar_time, [])
        if not sigs:
            continue

        now_ts = int(bar_begin.timestamp())
        entry_history_ts = [t for t in entry_history_ts if (now_ts - t) <= 3600]

        skip_reason = None
        if stop_trading_today:
            skip_reason = "stop_trading_today"
        elif len(open_positions) >= cfg["max_concurrent_positions"]:
            skip_reason = "position_open"
        # [MOD 2026-11-11] Trading window check removed per user request:
        #   any hour allowed for entries. EOD guard above still blocks >= 18:55.
        #   Positions opened early may be held up to EOD (~12 hours) if SL not hit.
        elif len(entry_history_ts) >= cfg["max_entries_per_60_min"]:
            skip_reason = "60min_limit"
        elif previous_bar_time in conflict_bars:
            skip_reason = "conflict_both_signals"

        if skip_reason:
            result.events.append({
                "bar_begin": str(bar_begin),
                "signal_bar_ts": str(previous_bar_time),
                "action": "SKIP",
                "reason": skip_reason,
            })
            continue

        sig = sigs[0]
        direction = direction_map.get(sig["signal_type"])

        # [NEW 2026-11-10] Daily trend filter: only enter if aligned
        if direction is not None and trend_map is not None:
            day_key = bar_begin.normalize()
            day_trend = trend_map.get(day_key)
            if day_trend is None:
                result.events.append({
                    "bar_begin": str(bar_begin),
                    "signal_bar_ts": str(previous_bar_time),
                    "action": "SKIP",
                    "reason": "trend_na",
                })
                continue
            if (day_trend == "up" and direction == "SHORT") or \
               (day_trend == "down" and direction == "LONG"):
                result.events.append({
                    "bar_begin": str(bar_begin),
                    "signal_bar_ts": str(previous_bar_time),
                    "action": "SKIP",
                    "reason": f"trend_against ({day_trend} vs {direction})",
                })
                continue

        if direction is None:
            result.events.append({
                "bar_begin": str(bar_begin),
                "signal_bar_ts": str(previous_bar_time),
                "action": "SKIP",
                "reason": f"unknown_signal_type={sig['signal_type']}",
            })
            continue

        entry_price = (bar["open"] + slip if direction == "LONG"
                       else bar["open"] - slip)  # [FIX 2026-11-11] per-symbol slippage
        pos = {
            "type": direction,
            "entry_price": float(entry_price),
            "entry_time": bar_begin,
            "current_sl": (entry_price - cfg["initial_sl_points"] if direction == "LONG"
                           else entry_price + cfg["initial_sl_points"]),
            "max_high": float(entry_price),
            "min_low": float(entry_price),
        }
        open_positions.append(pos)
        entry_history_ts.append(now_ts)
        result.events.append({
            "bar_begin": str(bar_begin),
            "signal_bar_ts": str(previous_bar_time),
            "action": "ENTRY",
            "direction": direction,
            "entry_price": float(entry_price),
            "signal_type": sig["signal_type"],
        })

    # Force-close any open positions at end of data (END_OF_DATA)
    if open_positions:
        last_bar = candles.iloc[-1]
        last_begin = pd.to_datetime(last_bar["begin"])
        for pos in open_positions:
            sl = slip  # [FIX 2026-11-11] per-symbol slippage
            exit_price = last_bar["close"] - sl if pos["type"] == "LONG" else last_bar["close"] + sl
            pnl = (exit_price - pos["entry_price"]) * cfg["point_cost"] - cfg["commission"] \
                if pos["type"] == "LONG" else \
                (pos["entry_price"] - exit_price) * cfg["point_cost"] - cfg["commission"]
            result.trades.append({
                "entry_time": pos["entry_time"],
                "exit_time": last_begin,
                "type": pos["type"],
                "entry_price": float(pos["entry_price"]),
                "exit_price": float(exit_price),
                "pnl": float(pnl),
                "reason": "END_OF_DATA",
            })

    return result


def compute_metrics(trades, cfg):
    """[NEW] Базовые метрики Phase 1."""
    if not trades:
        return {"trades": 0}
    pnls = np.array([t["pnl"] for t in trades], dtype=float)
    wins = pnls[pnls > 0]
    losses = pnls[pnls < 0]
    gross_profit = float(wins.sum()) if len(wins) else 0.0
    gross_loss = float(-losses.sum()) if len(losses) else 0.0
    equity = np.cumsum(pnls)
    running_max = np.maximum.accumulate(equity)
    drawdown = equity - running_max
    max_dd = float(drawdown.min()) if len(drawdown) else 0.0
    return {
        "trades": int(len(trades)),
        "wins": int(len(wins)),
        "losses": int(len(losses)),
        "winrate_pct": round(100.0 * len(wins) / len(trades), 2) if len(trades) else 0.0,
        "pnl_rub": round(float(pnls.sum()), 2),
        "gross_profit_rub": round(gross_profit, 2),
        "gross_loss_rub": round(gross_loss, 2),
        "profit_factor": round(gross_profit / gross_loss, 3) if gross_loss > 0 else None,
        "max_drawdown_rub": round(max_dd, 2),
        "avg_pnl_rub": round(float(pnls.mean()), 2),
        "avg_win_rub": round(float(wins.mean()), 2) if len(wins) else 0.0,
        "avg_loss_rub": round(float(losses.mean()), 2) if len(losses) else 0.0,
    }


def compute_daily_trend(candles, ma_days=5):
    """
    [NEW 2026-11-10] Daily trend by MA5 WITHOUT lookahead.
    For date D: trend_up = close(D-1) > mean(close(D-5..D-1)).
    At any intraday bar on day D, we only know closes up to D-1.
    Returns dict {date: 'up'|'down'|None}.
    """
    if candles.empty:
        return {}
    df = candles.copy()
    df['date'] = pd.to_datetime(df['begin']).dt.normalize()
    daily_close = df.groupby('date')['close'].last().sort_index()
    ma = daily_close.rolling(ma_days, min_periods=ma_days).mean().shift(1)
    prev_close = daily_close.shift(1)
    trend_map = {}
    for date, is_up in (prev_close > ma).items():
        if pd.isna(is_up):
            trend_map[date] = None
        else:
            trend_map[date] = 'up' if bool(is_up) else 'down'
    return trend_map


def reconstruct_signals_B(conn, symbol, mirror_buy_abs=False, absorption_short=False):
    """
    [MOD 2026-11-11] Added absorption_short parameter.
    When True, YUR_SHORT_BUILD is reconstructed using SYMMETRIC ABSORPTION logic
    to YUR_LIMIT_BUY_ABSORPTION (not momentum logic):
      delta > 0 + delta_pos_short_raw < 0 + price_change < 0 +
      vol >= 8000 + short_share_pct >= 20
    Old SHORT logic (pos growth + share% + vol vs median) is skipped.
    LONG (BUY_ABSORPTION) is unchanged unless mirror_buy_abs is also set.
    """
    """
    [MOD 2026-11-11] Added mirror_buy_abs parameter.
    When True, YUR_LIMIT_BUY_ABSORPTION is reconstructed SYMMETRICALLY to
    YUR_SHORT_BUILD (pos growth + share% + volume vs median). Old absorption
    logic (delta<0 + price_change>0 + vol>=8000 + delta_share>=20) is skipped.
    SHORT_BUILD logic is unchanged.
    """
    """
    [NEW 2026-11-10] Mode B: reconstruct signals from raw data in-memory.
    Mirrors compute_yur_limit.py logic exactly.
    - load futoi_data(YUR), tradestats_data, candles_cache
    - within-day diffs for pos_long / pos_short
    - price_change = close - prev_close (prev bar of same day)
    - delta_share_pct / short_share_pct as in production
    - median_vol: rolling 14-day BACKWARD window per bar's own date.
      (matches production no-lookahead: on bar close day D, daemon
      computes median over [D-14, D], that's the version bot sees
      at bar_ts + 5min entry moment)
    - filters identical to compute_yur_limit.py
    DOES NOT write to DB. Returns [symbol, bar_ts, signal_type, status].
    """
    empty_cols = ['symbol', 'bar_ts', 'signal_type', 'status',
                  'delta_share_pct', 'short_share_pct']
    futoi = pd.read_sql_query("""
        SELECT tradedate, tradetime, pos_long, pos_short
        FROM futoi_data WHERE symbol=? AND clgroup='YUR'
        ORDER BY tradedate, tradetime
    """, conn, params=[symbol])
    ts = pd.read_sql_query("""
        SELECT tradedate, tradetime, vol, vol_b, vol_s, (vol_b - vol_s) as delta
        FROM tradestats_data WHERE symbol=?
        ORDER BY tradedate, tradetime
    """, conn, params=[symbol])
    candles = pd.read_sql_query("""
        SELECT begin, close FROM candles_cache
        WHERE symbol=? AND period='5min'
        ORDER BY begin
    """, conn, params=[symbol])

    if futoi.empty or ts.empty or candles.empty:
        return pd.DataFrame(columns=empty_cols)

    futoi['delta_pos_long'] = futoi.groupby('tradedate')['pos_long'].diff()
    futoi['delta_pos_short_raw'] = futoi.groupby('tradedate')['pos_short'].diff()
    futoi['delta_total_oi'] = futoi['delta_pos_long'] + futoi['delta_pos_short_raw']

    # [FIX 2026-11-10] Some symbols carry microseconds in tradetime
    # (SiU6: '10:30:00.000000'), others don't (SiZ6: '10:30:00').
    # Old code raised ValueError and aborted reconstruction. format='mixed'
    # infers per-element. Applied to futoi, ts AND candles for consistency.
    futoi['dt'] = pd.to_datetime(
        futoi['tradedate'].astype(str) + ' ' + futoi['tradetime'].astype(str),
        format='mixed')
    ts['dt'] = pd.to_datetime(
        ts['tradedate'].astype(str) + ' ' + ts['tradetime'].astype(str),
        format='mixed')
    candles['dt'] = pd.to_datetime(candles['begin'], format='mixed')

    merged = futoi.merge(ts[['dt', 'vol', 'delta']], on='dt', how='inner')
    merged = merged.merge(candles[['dt', 'close']], on='dt', how='left')
    merged['prev_close'] = merged.groupby(merged['dt'].dt.date)['close'].shift(1)
    merged['price_change'] = merged['close'] - merged['prev_close']
    merged['delta_share_pct'] = (merged['delta'].abs() / merged['vol'].replace(0, pd.NA)) * 100
    merged['short_share_pct'] = (merged['delta_pos_short_raw'].abs() / merged['vol'].replace(0, pd.NA)) * 100
    # [MOD 2026-11-11] long_share_pct — symmetric to short_share_pct,
    # used for mirrored BUY_ABSORPTION reconstruction
    merged['long_share_pct'] = (merged['delta_pos_long'].abs() / merged['vol'].replace(0, pd.NA)) * 100

    merged = merged.sort_values('dt').reset_index(drop=True)
    merged['date_only'] = merged['dt'].dt.normalize()

    median_map = {}
    for D in sorted(merged['date_only'].unique()):
        lower = D - pd.Timedelta(days=14)
        mask = (merged['date_only'] >= lower) & (merged['date_only'] <= D)
        median_map[D] = merged.loc[mask, 'vol'].median()
    merged['median_vol'] = merged['date_only'].map(median_map)

    # [MOD 2026-11-11] BUY_ABSORPTION has two modes:
    #   OLD (mirror_buy_abs=False): absorption — sell delta + growing longs + bull bar
    #   NEW (mirror_buy_abs=True):  symmetric to SHORT_BUILD — just pos growth,
    #                               share%, volume vs median (no delta/price conditions)
    if mirror_buy_abs:
        buy_mask = (
            (merged['delta_pos_long'] > 0) &
            (merged['long_share_pct'] >= 30.0) &
            (merged['vol'] >= merged['median_vol'])
        )
    else:
        buy_mask = (
            (merged['delta'] < 0) &
            (merged['delta_pos_long'] > 0) &
            (merged['price_change'] > 0) &
            (merged['vol'] >= 8000) &
            (merged['delta_share_pct'] >= 20.0)
        )
    # [MOD 2026-11-11] SHORT_BUILD has two modes:
    #   OLD (absorption_short=False): momentum — pos growth + share% + vol vs median
    #   NEW (absorption_short=True):  symmetric to absorption LONG — requires
    #                                 sell delta, growing shorts, bearish bar, big vol
    if absorption_short:
        short_mask = (
            (merged['delta'] > 0) &
            (merged['delta_pos_short_raw'] < 0) &
            (merged['price_change'] < 0) &
            (merged['vol'] >= 8000) &
            (merged['short_share_pct'] >= 20.0)
        )
    else:
        short_mask = (
            (merged['delta_pos_short_raw'] < 0) &
            (merged['short_share_pct'] >= 30.0) &
            (merged['vol'] >= merged['median_vol'])
        )

    out = []
    for mask, sig_type in [(buy_mask, 'YUR_LIMIT_BUY_ABSORPTION'),
                            (short_mask, 'YUR_SHORT_BUILD')]:
        sub = merged[mask].copy()
        if sub.empty:
            continue
        sub['signal_type'] = sig_type
        sub['symbol'] = symbol
        sub['bar_ts'] = sub['dt']
        sub['status'] = 'production'
        # [NEW 2026-11-10] Keep strength columns for event study by bucket
        out.append(sub[['symbol', 'bar_ts', 'signal_type', 'status',
                        'delta_share_pct', 'short_share_pct']])

    if not out:
        return pd.DataFrame(columns=empty_cols)
    result = pd.concat(out, ignore_index=True)
    result = result.sort_values('bar_ts').reset_index(drop=True)
    # [FIX 2026-11-10] Defensive dedupe to match DB unique constraint
    # (symbol, bar_ts, signal_type). If futoi/ts had duplicated rows, the
    # merge could inflate trade count vs production.
    result = result.drop_duplicates(subset=['symbol', 'bar_ts', 'signal_type'])
    result = result.reset_index(drop=True)
    return result


def apply_clustering(signals, cluster_min):
    """
    [NEW 2026-11-10] If two signals in the SAME direction appear within
    cluster_min minutes of each other, keep only the first. Rationale:
    correlated signals in a burst shouldn't count as independent trades.
    Applied to signals list BEFORE simulation.
    cluster_min=0 -> disabled.
    """
    if cluster_min <= 0 or signals.empty:
        return signals
    sig = signals.sort_values('bar_ts').reset_index(drop=True)
    keep = pd.Series(True, index=sig.index)
    last_time_by_dir = {}
    for idx, row in sig.iterrows():
        direction = SIGNAL_DIRECTION.get(row['signal_type'])
        if direction is None:
            continue
        prev = last_time_by_dir.get(direction)
        if prev is not None:
            delta_min = (row['bar_ts'] - prev).total_seconds() / 60.0
            if delta_min < cluster_min:
                keep[idx] = False
                continue
        last_time_by_dir[direction] = row['bar_ts']
    return sig[keep].reset_index(drop=True)


def _run_once(symbol, signals, candles, conflict_bars, direction_map, cfg,
              trend_map=None):
    """[NEW 2026-11-10] Helper for reuse in single-run and sweep modes.
    [MOD 2026-11-10] trend_map optional; passed to simulate()."""
    result = simulate(symbol, signals, candles, conflict_bars, cfg,
                      direction_map=direction_map, trend_map=trend_map)
    metrics = compute_metrics(result.trades, cfg)
    return result, metrics


def run_event_study(symbol, signals, candles, cfg, direction_map=None,
                     max_bars=24,
                     horizons_min=(15, 30, 60, 90, 120),
                     tp_sl_levels=(50, 75, 100, 125, 150, 200)):
    """
    [NEW 2026-11-10] Event study: price evolution in signal direction over next 2h.
    Decouples signal quality from SL/trailing exit logic.
    For every signal: entry at open(bar_ts + 5min); walk 24 bars forward.
    NOTE: no costs applied here -- this is a pure signal study.
    """
    if direction_map is None:
        direction_map = SIGNAL_DIRECTION
    candles_by_ts = {row['begin']: row for _, row in candles.iterrows()}
    ts_list = sorted(candles_by_ts.keys())
    ts_to_idx = {ts: i for i, ts in enumerate(ts_list)}

    records = []
    for _, sig in signals.iterrows():
        sig_ts = pd.to_datetime(sig['bar_ts'])
        direction = direction_map.get(sig['signal_type'])
        if direction is None:
            continue
        entry_ts = sig_ts + pd.Timedelta(minutes=5)
        if entry_ts not in candles_by_ts:
            continue
        if entry_ts not in ts_to_idx:
            continue
        entry_idx = ts_to_idx[entry_ts]
        entry_bar = candles_by_ts[entry_ts]
        entry_price = float(entry_bar['open'])
        sig_bar = candles_by_ts.get(sig_ts)
        sig_close = float(sig_bar['close']) if sig_bar is not None else None

        max_k = min(max_bars, len(ts_list) - 1 - entry_idx)
        if max_k < 1:
            continue

        side = 1 if direction == 'LONG' else -1
        closes = np.empty(max_k)
        highs = np.empty(max_k)
        lows = np.empty(max_k)
        for k in range(1, max_k + 1):
            bar = candles_by_ts[ts_list[entry_idx + k]]
            closes[k - 1] = float(bar['close'])
            highs[k - 1] = float(bar['high'])
            lows[k - 1] = float(bar['low'])

        # [NEW 2026-11-10] Strength per signal type (for bucketing)
        try:
            if sig['signal_type'] == 'YUR_LIMIT_BUY_ABSORPTION':
                strength = float(sig.get('delta_share_pct', np.nan))
            elif sig['signal_type'] == 'YUR_SHORT_BUILD':
                strength = float(sig.get('short_share_pct', np.nan))
            else:
                strength = float('nan')
        except (TypeError, ValueError):
            strength = float('nan')

        rec = {
            'signal_bar_ts': str(sig_ts),
            'signal_type': sig['signal_type'],
            'direction': direction,
            'strength': strength,
            'entry_ts': str(entry_ts),
            'entry_price': entry_price,
            'sig_close': sig_close,
            'gap_open_minus_sigclose': (entry_price - sig_close) if sig_close is not None else None,
            'bars_available': int(max_k),
            # direction-adjusted path, close-based: + = favorable, - = adverse
            'path_close': (side * (closes - entry_price)).tolist(),
        }
        for h_min in horizons_min:
            h_bars = h_min // 5
            if h_bars <= max_k:
                rec[f'ret_{h_min}m'] = float(side * (closes[h_bars - 1] - entry_price))
            else:
                rec[f'ret_{h_min}m'] = None

        if direction == 'LONG':
            rec['mfe_close'] = float(closes.max() - entry_price)
            rec['mae_close'] = float(entry_price - closes.min())
            rec['mfe_hl'] = float(highs.max() - entry_price)
            rec['mae_hl'] = float(entry_price - lows.min())
        else:
            rec['mfe_close'] = float(entry_price - closes.min())
            rec['mae_close'] = float(closes.max() - entry_price)
            rec['mfe_hl'] = float(entry_price - lows.min())
            rec['mae_hl'] = float(highs.max() - entry_price)

        # First-hit TP=SL grid; SL checked first in same bar (consistent with backtest)
        for lvl in tp_sl_levels:
            sl_hit = tp_hit = None
            for k in range(max_k):
                if direction == 'LONG':
                    if sl_hit is None and entry_price - lows[k] >= lvl:
                        sl_hit = k + 1
                    if tp_hit is None and highs[k] - entry_price >= lvl:
                        tp_hit = k + 1
                else:
                    if sl_hit is None and highs[k] - entry_price >= lvl:
                        sl_hit = k + 1
                    if tp_hit is None and entry_price - lows[k] >= lvl:
                        tp_hit = k + 1
            if sl_hit is not None and (tp_hit is None or sl_hit <= tp_hit):
                outcome = 'SL_first'
            elif tp_hit is not None and (sl_hit is None or tp_hit < sl_hit):
                outcome = 'TP_first'
            else:
                outcome = 'neither'
            rec[f'outcome_{lvl}'] = outcome

        records.append(rec)

    return pd.DataFrame(records)


def print_event_study(df, symbol, direction_label):
    """[NEW 2026-11-10] Aggregate + print event study tables."""
    print("=" * 100)
    print(f"EVENT STUDY | {symbol} | direction={direction_label} | window=24 bars (2h) | n={len(df)}")
    print("=" * 100)
    print("Signal counts:")
    for st, n in df['signal_type'].value_counts().items():
        print(f"  {st:30s}: {n}")
    print(f"  LONG: {(df['direction']=='LONG').sum():3d} | SHORT: {(df['direction']=='SHORT').sum():3d}")

    # --- Per-bar path (as user sees on chart) ---
    print("\n--- AVERAGE PATH (points from entry, direction-adjusted; + = signal was right) ---")
    print("Note: bar k = close of (entry_ts + k*5min).")
    print(f"{'bar':>4} {'offset':>7} {'n':>5} {'mean':>9} {'median':>9} {'%pos':>7} {'%>=20':>7} {'%>=50':>7} {'%>=-50':>8}")
    for k in range(24):
        vals = [p[k] for p in df['path_close'] if p is not None and k < len(p)]
        if not vals:
            continue
        arr = np.array(vals)
        print(f"{k+1:>4} {(k+1)*5:>5}m {len(arr):>5} {arr.mean():>9.2f} {np.median(arr):>9.2f} "
              f"{100*(arr>0).mean():>6.1f}% {100*(arr>=20).mean():>6.1f}% "
              f"{100*(arr>=50).mean():>6.1f}% {100*(arr<=-50).mean():>7.1f}%")

    # --- Fixed horizons ---
    print("\n--- RETURNS AT SELECTED HORIZONS ---")
    print(f"{'horizon':>8} {'n':>5} {'mean':>9} {'median':>9} {'%positive':>10} {'std':>9}")
    for h in [15, 30, 60, 90, 120]:
        col = f'ret_{h}m'
        if col not in df.columns:
            continue
        vals = df[col].dropna().values
        if not len(vals):
            continue
        print(f"{h:>6}m {len(vals):>5} {vals.mean():>9.2f} {np.median(vals):>9.2f} "
              f"{100*(vals>0).mean():>9.1f}% {vals.std():>9.2f}")

    print("\n--- SAME, SPLIT BY DIRECTION ---")
    print(f"{'direction':>9} {'horizon':>8} {'n':>5} {'mean':>9} {'median':>9} {'%positive':>10}")
    for d in ['LONG', 'SHORT']:
        sub = df[df['direction'] == d]
        for h in [30, 60, 120]:
            col = f'ret_{h}m'
            vals = sub[col].dropna().values
            if not len(vals):
                continue
            print(f"{d:>9} {h:>6}m {len(vals):>5} {vals.mean():>9.2f} {np.median(vals):>9.2f} {100*(vals>0).mean():>9.1f}%")

    # --- MFE/MAE ---
    print("\n--- MFE / MAE (points, + = signal was right) ---")
    print(f"{'dir':>5} {'method':>7} {'metric':>6} {'n':>5} {'mean':>9} {'median':>9} {'p25':>8} {'p75':>8} {'p90':>8}")
    for d in ['LONG', 'SHORT']:
        for method in ['close', 'hl']:
            for metric in ['mfe', 'mae']:
                col = f'{metric}_{method}'
                if col not in df.columns:
                    continue
                vals = df[df['direction'] == d][col].dropna().values
                if not len(vals):
                    continue
                print(f"{d:>5} {method:>7} {metric.upper():>6} {len(vals):>5} {vals.mean():>9.2f} "
                      f"{np.median(vals):>9.2f} {np.percentile(vals,25):>8.2f} "
                      f"{np.percentile(vals,75):>8.2f} {np.percentile(vals,90):>8.2f}")

    # --- TP vs SL first-hit ---
    print("\n--- WHO HITS FIRST: TP=X vs SL=X (within 2h; SL wins ties in same bar) ---")
    print(f"{'SL=TP':>6} {'dir':>6} {'n':>5} {'%TP_first':>10} {'%SL_first':>10} {'%neither':>10} {'net_edge':>10}")
    for lvl in [50, 75, 100, 125, 150, 200]:
        col = f'outcome_{lvl}'
        if col not in df.columns:
            continue
        for d in ['LONG', 'SHORT', 'ALL']:
            sub = df if d == 'ALL' else df[df['direction'] == d]
            v = sub[col].dropna().values
            if not len(v):
                continue
            tp_pct = 100 * (v == 'TP_first').mean()
            sl_pct = 100 * (v == 'SL_first').mean()
            nn_pct = 100 * (v == 'neither').mean()
            print(f"{lvl:>6} {d:>6} {len(v):>5} {tp_pct:>9.1f}% {sl_pct:>9.1f}% "
                  f"{nn_pct:>9.1f}% {tp_pct - sl_pct:>+9.1f}%")

    # --- [NEW 2026-11-10] STRENGTH BUCKETS ---
    if 'strength' in df.columns:
        df_b = df.copy()
        def _bucket(row):
            s = row['strength']
            if pd.isna(s):
                return 'na'
            if row['signal_type'] == 'YUR_LIMIT_BUY_ABSORPTION':
                if s < 30: return 'BUY_20-30'
                if s < 40: return 'BUY_30-40'
                return 'BUY_40+'
            else:
                if s < 40: return 'SHORT_30-40'
                if s < 50: return 'SHORT_40-50'
                return 'SHORT_50+'
        df_b['bucket'] = df_b.apply(_bucket, axis=1)
        print("\n--- STRENGTH BUCKETS: is edge concentrated in strong signals? ---")
        print("    peak_pt = max of mean-direction-adjusted path (points from entry)")
        print("    peak@   = minute at which peak occurs")
        print("    MFE_hl  = median MFE by high/low; MAE_hl same")
        print("    edge75/edge100 = %TP_first - %SL_first at SL=TP=75 / 100")
        print(f"{'bucket':>12} {'n':>4} {'peak_pt':>9} {'peak@':>7} {'MFE_hl':>8} {'MAE_hl':>8} {'edge75':>8} {'edge100':>8}")
        for b in sorted(df_b['bucket'].unique()):
            sub_b = df_b[df_b['bucket'] == b]
            n_b = len(sub_b)
            if n_b < 3:
                print(f"{b:>12} {n_b:>4} {'(skip: n<3)':>40}")
                continue
            path_means = []
            for k in range(24):
                vals = [p[k] for p in sub_b['path_close'] if p is not None and k < len(p)]
                if not vals:
                    break
                path_means.append(float(np.mean(vals)))
            if path_means:
                peak_val = max(path_means)
                peak_bar = path_means.index(peak_val) + 1
                peak_str = f"{peak_val:>+9.2f}"
                peak_at = f"{(peak_bar)*5:>4}m"
            else:
                peak_str = f"{'na':>9}"
                peak_at = f"{'na':>5}"
            mfe_med = sub_b['mfe_hl'].median() if 'mfe_hl' in sub_b.columns else float('nan')
            mae_med = sub_b['mae_hl'].median() if 'mae_hl' in sub_b.columns else float('nan')
            def _edge(lvl):
                col = f'outcome_{lvl}'
                if col not in sub_b.columns: return float('nan')
                v = sub_b[col].dropna()
                if not len(v): return float('nan')
                return 100.0*(v=='TP_first').mean() - 100.0*(v=='SL_first').mean()
            e75 = _edge(75)
            e100 = _edge(100)
            def _fmt(x, w):
                if pd.isna(x):
                    return f"{'na':>{w}}"
                return f"{x:>+{w}.1f}%"
            print(f"{b:>12} {n_b:>4} {peak_str} {peak_at:>7} {mfe_med:>8.1f} {mae_med:>8.1f} "
                  f"{_fmt(e75, 7)} {_fmt(e100, 7)}")

    # --- Gap at entry ---
    print("\n--- GAP AT ENTRY: open(entry_ts) - close(signal_bar) ---")
    print(f"{'dir':>6} {'n':>5} {'mean':>9} {'median':>9} {'%negative':>10}")
    for d in ['LONG', 'SHORT']:
        vals = df[df['direction'] == d]['gap_open_minus_sigclose'].dropna().values
        if not len(vals):
            continue
        print(f"{d:>6} {len(vals):>5} {vals.mean():>+9.2f} {np.median(vals):>+9.2f} {100*(vals<0).mean():>9.1f}%")

    print("=" * 100)


def main():
    parser = argparse.ArgumentParser(description="Phase 1 backtest: yur_limit_absorption (mode A)")
    parser.add_argument("--symbol", default="SiZ6")
    parser.add_argument("--symbols", nargs='+', default=None,
                        help="[NEW 2026-11-10] Multiple symbols (mode B); overrides --symbol")
    parser.add_argument("--mode", default="A", choices=["A", "B"])
    # [NEW 2026-11-10] Additive CLI params for grid scan (no effect on defaults)
    parser.add_argument("--reverse", action="store_true",
                        help="Invert signal direction mapping (LONG<->SHORT)")
    parser.add_argument("--sl", type=int, default=CONFIG["initial_sl_points"],
                        help="Initial SL in points")
    parser.add_argument("--trailing", type=int, default=CONFIG["trailing_distance_points"],
                        help="Trailing distance in points")
    parser.add_argument("--sweep", action="store_true",
                        help="Run SL grid x {normal,reverse} and print table")
    # [NEW 2026-11-10] Fair-comparison and clustering knobs
    parser.add_argument("--from-date", type=str, default=None,
                        help="YYYY-MM-DD: keep signals with bar_ts >= this date "
                             "(use 2026-10-15 to match daemon start)")
    parser.add_argument("--cluster-min", type=int, default=0,
                        help="If >0, drop same-direction signals within N minutes of previous")
    # [NEW 2026-11-10] Experiment C: time-exit + daily trend filter
    parser.add_argument("--time-exit", type=int, default=0,
                        help="If >0: replace SL/trailing with fixed time-exit after N minutes")
    parser.add_argument("--trend-filter", action="store_true",
                        help="Require signal direction to align with daily MA5 trend")
    # [FIX 2026-11-11] Exclude END_OF_DATA trades from headline metrics
    parser.add_argument("--exclude-end-of-data", action="store_true",
                        help="Exclude END_OF_DATA trades (forced close at data end) from metrics")
    # [MOD 2026-11-11] Mirror BUY_ABSORPTION to be symmetric to SHORT_BUILD
    parser.add_argument("--mirror-buy-abs", action="store_true",
                        help="Reconstruct YUR_LIMIT_BUY_ABSORPTION symmetrically to "
                             "YUR_SHORT_BUILD (pos growth + share>=30%% + vol>=median) "
                             "instead of absorption logic. Only affects mode B.")
    # [MOD 2026-11-11] Make SHORT_BUILD use symmetric absorption logic
    parser.add_argument("--absorption-short", action="store_true",
                        help="Reconstruct YUR_SHORT_BUILD with ABSORPTION logic "
                             "symmetric to YUR_LIMIT_BUY_ABSORPTION: "
                             "delta>0 + growing shorts + bearish bar + big vol. "
                             "Only affects mode B.")
    # [NEW 2026-11-10] Event study: price path after signal, decoupled from exit logic
    parser.add_argument("--event-study", action="store_true",
                        help="Analyze price evolution 2h after each signal (normal AND reverse)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    log = logging.getLogger("yur_backtest")

    RESULTS_DIR.mkdir(exist_ok=True)
    log.info("DB: %s", DB_PATH)
    log.info("Symbol: %s | Mode: %s", args.symbol, args.mode)

    # [NEW 2026-11-10] Event study on mode B reconstructed signals
    # (full history, with strength buckets). Runs BEFORE mode B backtest
    # branch so that --event-study --mode B does only event study.
    if args.event_study and args.mode == "B":
        symbols_es = args.symbols if args.symbols else [args.symbol]
        for sym in symbols_es:
            log.info("=== EVENT STUDY (mode B) | symbol=%s ===", sym)
            conn_es = sqlite3.connect(DB_PATH)
            try:
                # [MOD 2026-11-11] Pass mirror/absorption flags
                signals_es = reconstruct_signals_B(
                    conn_es, sym,
                    mirror_buy_abs=args.mirror_buy_abs,
                    absorption_short=args.absorption_short)
                candles_es = load_candles(conn_es, sym)
            finally:
                conn_es.close()
            if signals_es.empty:
                log.warning("[%s] no signals, skip", sym)
                continue
            if candles_es.empty:
                log.warning("[%s] no candles, skip", sym)
                continue
            if args.from_date:
                cutoff = pd.to_datetime(args.from_date)
                before = len(signals_es)
                signals_es = signals_es[signals_es['bar_ts'] >= cutoff].reset_index(drop=True)
                log.info("[%s] from_date=%s: %d -> %d",
                         sym, args.from_date, before, len(signals_es))
            if args.cluster_min > 0:
                before = len(signals_es)
                signals_es = apply_clustering(signals_es, args.cluster_min)
                log.info("[%s] cluster_min=%d: %d -> %d",
                         sym, args.cluster_min, before, len(signals_es))
            log.info("[%s] signals=%d, candles=%d", sym, len(signals_es), len(candles_es))
            df_es = run_event_study(sym, signals_es, candles_es, CONFIG,
                                    direction_map=dict(SIGNAL_DIRECTION))
            if df_es.empty:
                log.warning("[%s] empty event study", sym)
                continue
            print_event_study(df_es, sym, "modeB")
            out_es = df_es.drop(columns=['path_close'], errors='ignore')
            p = RESULTS_DIR / f"event_study_{sym}_B.csv"
            out_es.to_csv(p, index=False)
            print(f"[SAVED] {p}")
        return

    # [NEW 2026-11-10] Mode B: reconstruct signals from raw data per symbol,
    # backtest each, print aggregated summary. DB writes: NONE (read-only).
    if args.mode == "B":
        symbols_to_run = args.symbols if args.symbols else [args.symbol]
        summary_rows = []
        for sym in symbols_to_run:
            log.info("=== MODE B | symbol=%s ===", sym)
            conn_b = sqlite3.connect(DB_PATH)
            try:
                # [MOD 2026-11-11] Pass mirror/absorption flags
                signals_b = reconstruct_signals_B(
                    conn_b, sym,
                    mirror_buy_abs=args.mirror_buy_abs,
                    absorption_short=args.absorption_short)
                candles_b = load_candles(conn_b, sym)
            finally:
                conn_b.close()

            if signals_b.empty:
                log.warning("[%s] Reconstructed signals: 0 -- skipping", sym)
                summary_rows.append({'symbol': sym, 'trades': 0, 'note': 'no_signals'})
                continue
            if candles_b.empty:
                log.warning("[%s] No candles -- skipping", sym)
                summary_rows.append({'symbol': sym, 'trades': 0, 'note': 'no_candles'})
                continue

            # [NEW 2026-11-10] Filters: from-date + cluster (same as mode A)
            if args.from_date:
                cutoff = pd.to_datetime(args.from_date)
                before = len(signals_b)
                signals_b = signals_b[signals_b['bar_ts'] >= cutoff].reset_index(drop=True)
                log.info("[%s] from_date=%s: %d -> %d signals",
                         sym, args.from_date, before, len(signals_b))
            if args.cluster_min > 0:
                before = len(signals_b)
                signals_b = apply_clustering(signals_b, args.cluster_min)
                log.info("[%s] cluster_min=%d: %d -> %d signals",
                         sym, args.cluster_min, before, len(signals_b))

            # [MOD 2026-11-11] Split signal counts by type — for verifying mirror effect
            n_buy = int((signals_b['signal_type'] == 'YUR_LIMIT_BUY_ABSORPTION').sum())
            n_short = int((signals_b['signal_type'] == 'YUR_SHORT_BUILD').sum())
            log.info("[%s] Signals: %d (BUY_ABS=%d, SHORT_BUILD=%d) | Candles: %d | slip=%d",
                     sym, len(signals_b), n_buy, n_short, len(candles_b),
                     SLIPPAGE_BY_SYMBOL.get(sym, DEFAULT_SLIPPAGE))
            conflict_bars_b = mark_conflicts(signals_b)
            log.info("[%s] Conflict bars: %d", sym, len(conflict_bars_b))

            # [NEW 2026-11-10] Build cfg for experiment C
            cfg_b = dict(CONFIG)
            if args.time_exit > 0:
                cfg_b['exit_mode'] = 'time'
                cfg_b['time_exit_min'] = args.time_exit
            else:
                cfg_b['exit_mode'] = 'trail'
                cfg_b['time_exit_min'] = 0
            trend_map_b = compute_daily_trend(candles_b) if args.trend_filter else None
            if args.trend_filter:
                n_up = sum(1 for v in trend_map_b.values() if v == 'up')
                n_dn = sum(1 for v in trend_map_b.values() if v == 'down')
                n_na = sum(1 for v in trend_map_b.values() if v is None)
                log.info("[%s] Trend days: up=%d, down=%d, na=%d",
                         sym, n_up, n_dn, n_na)

            result_b, metrics_b = _run_once(
                sym, signals_b, candles_b, conflict_bars_b,
                dict(SIGNAL_DIRECTION), cfg_b, trend_map=trend_map_b)
            log.info("[%s] Simulation done: trades=%d, events=%d",
                     sym, len(result_b.trades), len(result_b.events))
            if result_b.trades:
                tr_df = pd.DataFrame(result_b.trades)
                if 'reason' in tr_df.columns:
                    log.info("[%s] Exit reasons: %s", sym,
                             tr_df['reason'].value_counts().to_dict())
                # [FIX 2026-11-11] Exclude END_OF_DATA from headline
                if args.exclude_end_of_data:
                    n_before = len(tr_df)
                    n_eod = int((tr_df['reason'] == 'END_OF_DATA').sum())
                    if n_eod > 0:
                        tr_df = tr_df[tr_df['reason'] != 'END_OF_DATA']
                        log.info("[%s] Excluded %d END_OF_DATA trades (of %d). "
                                 "Recalculating metrics...", sym, n_eod, n_before)
                        result_b.trades = tr_df.to_dict('records')
                        metrics_b = compute_metrics(result_b.trades, cfg_b)
            log.info("[%s] METRICS:\n%s", sym,
                     json.dumps(metrics_b, ensure_ascii=False, indent=2))

            row = {'symbol': sym, 'n_signals': len(signals_b),
                   'n_conflicts': len(conflict_bars_b)}
            row.update(metrics_b)
            summary_rows.append(row)

            # [NEW 2026-11-10] Suffix includes experiment C params
            suffix = "_B"
            if args.time_exit > 0:
                suffix += f"_tx{args.time_exit}"
            if args.trend_filter:
                suffix += "_tf"
            trades_path = RESULTS_DIR / f"trades_{sym}{suffix}.csv"
            events_path = RESULTS_DIR / f"events_{sym}{suffix}.csv"
            if result_b.trades:
                pd.DataFrame(result_b.trades).to_csv(trades_path, index=False)
                log.info("[%s] Trades saved: %s", sym, trades_path)
            if result_b.events:
                pd.DataFrame(result_b.events).to_csv(events_path, index=False)
                log.info("[%s] Events saved: %s", sym, events_path)

        print()
        print("=" * 100)
        print("MODE B SUMMARY")
        print("=" * 100)
        print(pd.DataFrame(summary_rows).to_string(index=False))
        sp = RESULTS_DIR / "summary_B.json"
        with open(sp, "w", encoding="utf-8") as f:
            json.dump(summary_rows, f, ensure_ascii=False, indent=2, default=str)
        print()
        print(f"Summary saved: {sp}")
        return

    conn = sqlite3.connect(DB_PATH)
    try:
        signals = load_signals_A(conn, args.symbol)
        candles = load_candles(conn, args.symbol)
    finally:
        conn.close()

    log.info("Loaded: signals=%d, candles=%d", len(signals), len(candles))
    if signals.empty:
        log.warning("No signals for %s -- aborting.", args.symbol)
        return
    if candles.empty:
        log.warning("No candles for %s -- aborting.", args.symbol)
        return

    # [NEW 2026-11-10] Filters: from-date + cluster (same as mode B)
    if args.from_date:
        cutoff = pd.to_datetime(args.from_date)
        before = len(signals)
        signals = signals[signals['bar_ts'] >= cutoff].reset_index(drop=True)
        log.info("from_date=%s: %d -> %d signals", args.from_date, before, len(signals))
    if args.cluster_min > 0:
        before = len(signals)
        signals = apply_clustering(signals, args.cluster_min)
        log.info("cluster_min=%d: %d -> %d signals", args.cluster_min, before, len(signals))

    conflict_bars = mark_conflicts(signals)
    log.info("Conflict bars (both signals on same bar_ts): %d", len(conflict_bars))

    # [NEW 2026-11-10] Event study branch: runs both normal and reverse, saves 2 CSVs
    if args.event_study:
        for label, dmap in [
            ("normal", dict(SIGNAL_DIRECTION)),
            ("reverse", {k: ("SHORT" if v == "LONG" else "LONG")
                         for k, v in SIGNAL_DIRECTION.items()}),
        ]:
            df_es = run_event_study(args.symbol, signals, candles, CONFIG, direction_map=dmap)
            if df_es.empty:
                log.warning("Event study [%s]: no records", label)
                continue
            print_event_study(df_es, args.symbol, label)
            # save per-signal records without the list column
            out = df_es.drop(columns=['path_close'], errors='ignore')
            p = RESULTS_DIR / f"event_study_{args.symbol}_{label}.csv"
            out.to_csv(p, index=False)
            print(f"[SAVED] {p}")
        return

    # [NEW 2026-11-10] Sweep mode: SL grid x {normal, reverse}
    if args.sweep:
        sl_grid = [50, 75, 100, 125, 150, 200]
        rows = []
        for reverse in [False, True]:
            dmap = {
                "YUR_LIMIT_BUY_ABSORPTION": "SHORT" if reverse else "LONG",
                "YUR_SHORT_BUILD": "LONG" if reverse else "SHORT",
            }
            for sl in sl_grid:
                cfg = dict(CONFIG)
                cfg["initial_sl_points"] = sl
                cfg["trailing_distance_points"] = args.trailing
                r, m = _run_once(args.symbol, signals, candles, conflict_bars, dmap, cfg)
                rows.append({
                    "reverse": reverse,
                    "sl": sl,
                    "trailing": args.trailing,
                    "n": m.get("trades", 0),
                    "wr_pct": m.get("winrate_pct", 0),
                    "pnl": m.get("pnl_rub", 0),
                    "pf": m.get("profit_factor"),
                    "maxdd": m.get("max_drawdown_rub", 0),
                    "avg_win": m.get("avg_win_rub", 0),
                    "avg_loss": m.get("avg_loss_rub", 0),
                })
        sweep_df = pd.DataFrame(rows)
        print("\n" + "=" * 110)
        print(f"SWEEP | symbol={args.symbol} | mode={args.mode} | trailing={args.trailing}")
        print("=" * 110)
        print(sweep_df.to_string(index=False))
        sweep_path = RESULTS_DIR / f"sweep_{args.symbol}_{args.mode}_tr{args.trailing}.csv"
        sweep_df.to_csv(sweep_path, index=False)
        print(f"\nSweep saved: {sweep_path}")
        return

    # [MOD 2026-11-10] Parametrized single-run
    dmap = dict(SIGNAL_DIRECTION)
    if args.reverse:
        dmap = {k: ("SHORT" if v == "LONG" else "LONG")
                for k, v in SIGNAL_DIRECTION.items()}
    cfg = dict(CONFIG)
    cfg["initial_sl_points"] = args.sl
    cfg["trailing_distance_points"] = args.trailing

    result, metrics = _run_once(args.symbol, signals, candles, conflict_bars, dmap, cfg)
    log.info("Simulation done: trades=%d, events=%d", len(result.trades), len(result.events))
    log.info("METRICS:\n%s", json.dumps(metrics, ensure_ascii=False, indent=2))

    suffix = ""
    if (args.sl != CONFIG["initial_sl_points"]
            or args.trailing != CONFIG["trailing_distance_points"]
            or args.reverse):
        suffix = f"_sl{args.sl}_tr{args.trailing}" + ("_rev" if args.reverse else "")

    trades_path = RESULTS_DIR / f"trades_{args.symbol}_{args.mode}{suffix}.csv"
    if result.trades:
        pd.DataFrame(result.trades).to_csv(trades_path, index=False)
        log.info("Trades saved: %s", trades_path)

    events_path = RESULTS_DIR / f"events_{args.symbol}_{args.mode}{suffix}.csv"
    if result.events:
        ev_df = pd.DataFrame(result.events)
        ev_df.to_csv(events_path, index=False)
        log.info("Events saved: %s", events_path)
        if "action" in ev_df.columns:
            log.info("EVENTS action counts:\n%s", ev_df["action"].value_counts().to_string())
            sk = ev_df[ev_df["action"] == "SKIP"]
            if not sk.empty:
                log.info("SKIP reasons:\n%s", sk["reason"].value_counts().to_string())

    summary = {
        "symbol": args.symbol,
        "mode": args.mode,
        "params": cfg,
        "signal_direction_map": dmap,
        "reverse": args.reverse,
        "n_signals_loaded": int(len(signals)),
        "n_candles_loaded": int(len(candles)),
        "n_conflict_bars": len(conflict_bars),
        "conflict_bars": [str(x) for x in sorted(conflict_bars)],
        "metrics": metrics,
    }
    summary_path = RESULTS_DIR / f"summary_{args.symbol}_{args.mode}{suffix}.json"
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2, default=str)
    log.info("Summary saved: %s", summary_path)


if __name__ == "__main__":
    main()
