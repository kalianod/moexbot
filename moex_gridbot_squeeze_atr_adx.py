#!/usr/bin/env python3
"""
moex_gridbot_squeeze.py
Paper-Trading бот стратегии Squeeze.
Читает данные из futoi.db, симулирует исполнение, управляет рисками и логирует сделки.
НЕ отправляет реальные заявки брокеру.

Утвержденные параметры (после валидации на SiU6):
  - Вход: open бара T+1 по сигналу бара T
  - SL: 100 пунктов (начальный)
  - Trailing: 150 пунктов от экстремума, активен со следующего бара
  - EOD: закрытие в 18:55
  - Макс. 2 входа за 60 минут
  - Макс. 2 одновременные позиции
  - Жесткий стоп дня: 4 убытка + закрытие всех позиций
  - Комиссия: 15 руб/круг, Slippage: 2 пункта на сторону
"""

import sqlite3
import pandas as pd
import numpy as np
import time
import logging
import json
import uuid
import os
from datetime import datetime
from moex_gridbot_execution import BCSClient

# 🔒 Автоматическая загрузка переменных окружения из .env
try:
    from dotenv import load_dotenv
    load_dotenv('/home/kalian/moexbot/.env', override=False)
except ImportError:
    pass  # Если python-dotenv не установлен — полагаемся на системные переменные

# ==============================================================================
# 1. ЗАМОРОЖЕННЫЕ ПАРАМЕТРЫ СТРАТЕГИИ
# ==============================================================================
CONFIG = {
    "symbol": "SiZ6",
    "db_path": "/home/kalian/moexbot/futoi.db",
    "state_file": "/home/kalian/moexbot/moex_gridbot_state_atr_adx.json",
    "trades_log": "/home/kalian/moexbot/moex_gridbot_paper_trades_atr_adx.csv",

    "start_hour": 10,
    "end_hour": 19,

    "point_cost": 1,
    "commission": 15.0,
    "slippage_points": 2,

    "initial_sl_points": 100,
    "trailing_distance_points": 150,

    "max_concurrent_positions": 1,  # LIVE: Консервативно, 1 позиция
    "max_entries_per_60_min": 2,
    "max_daily_loss_rub": 1000.0,  # LIVE: Сниженный дневной лимит
    "max_daily_losses": 2,  # LIVE: Жесткий стоп после 2 убытков
    "atr_mult": 5.0,
    "adx_threshold": 20.0,
    
    # 🔒 РЕЖИМ БЕЗОПАСНОСТИ: 
    # True = только логировать заявку (БЕЗ реальной отправки на биржу)
    # False = реально отправлять заявку на биржу (Использовать ТОЛЬКО после тщательной проверки!)
    "safe_mode": True,
}

# ==============================================================================
# 2. ЛОГИРОВАНИЕ
# ==============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    handlers=[
        logging.FileHandler("/home/kalian/moexbot/moex_gridbot_paper_atr_adx.log"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger("squeeze_bot")

# ==============================================================================
# 3. КЛАСС БОТА
# ==============================================================================
class SqueezeBot:
    def __init__(self):
        self.cfg = CONFIG
        self.open_positions = []
        self.pending_orders = {}  # ИЗМЕНЕНИЕ P0: Ожидающие исполнения заявки
        self.daily_losses = 0
        self.daily_loss_rub = 0.0  # Суммарный убыток за день в рублях
        self.entry_history_ts = []  # unix-секунды входов
        self.stop_trading_today = False
        self.current_date = None
        self.processed_bars = set()  # чтобы не обрабатывать один бар дважды
        self.entry_bars = set()  # P0-FIX: бары, на которых вход уже был
        
        # Инициализация клиента БКС
        try:
            self.bcs_client = BCSClient()
            log.info("✅ Клиент БКС инициализирован успешно")
        except Exception as e:
            log.error("❌ Ошибка инициализации клиента БКС: %s", e)
            raise
            
        self.load_state()

    # ---------- состояние ----------
    def load_state(self):
        if os.path.exists(self.cfg["state_file"]):
            try:
                with open(self.cfg["state_file"], "r") as f:
                    s = json.load(f)
                self.daily_losses = s.get("daily_losses", 0)
                self.daily_loss_rub = s.get("daily_loss_rub", 0.0)
                self.entry_history_ts = s.get("entry_history_ts", [])
                self.stop_trading_today = s.get("stop_trading_today", False)
                self.current_date = s.get("current_date", None)
                self.processed_bars = set(s.get("processed_bars", []))
                self.entry_bars = set(s.get("entry_bars", []))
                self.open_positions = s.get("open_positions", [])
                self.pending_orders = s.get("pending_orders", {})
                # P0-FIX: помечаем бары уже открытых позиций, чтобы не войти повторно после рестарта
                for _p in self.open_positions:
                    if _p.get("entry_time"):
                        self.entry_bars.add(str(_p["entry_time"]))
                log.info("Состояние загружено: losses=%s, stop=%s", self.daily_losses, self.stop_trading_today)
            except Exception as e:
                log.warning("Не удалось загрузить состояние: %s", e)

    def save_state(self):
        s = {
            "daily_losses": self.daily_losses,
            "daily_loss_rub": self.daily_loss_rub,
            "entry_history_ts": self.entry_history_ts,
            "stop_trading_today": self.stop_trading_today,
            "current_date": self.current_date,
            "processed_bars": list(self.processed_bars),
            "entry_bars": list(self.entry_bars),
            "open_positions": self.open_positions,
            "pending_orders": self.pending_orders,
        }
        with open(self.cfg["state_file"], "w") as f:
            # default=str предотвращает TypeError при сохранении pd.Timestamp
            json.dump(s, f, default=str)

    def reset_daily_state(self, new_date):
        self.current_date = new_date
        self.daily_losses = 0
        self.daily_loss_rub = 0.0  # Суммарный убыток за день в рублях
        self.entry_history_ts = []
        self.stop_trading_today = False
        self.processed_bars = set()
        self.entry_bars = set()
        log.info("--- Новый день: %s. Лимиты сброшены. ---", new_date)

    # ---------- данные ----------
    def get_latest_data(self):
        conn = sqlite3.connect(self.cfg["db_path"])
        candles = pd.read_sql_query(
            "SELECT begin, open, high, low, close FROM candles_cache "
            "WHERE symbol = ? AND period = '5min' ORDER BY begin DESC LIMIT 30",
            conn, params=(self.cfg["symbol"],), parse_dates=["begin"],
        )
        squeeze = pd.read_sql_query(
            "SELECT bar_ts, direction FROM squeeze_events "
            "WHERE symbol = ? ORDER BY bar_ts DESC LIMIT 30",
            conn, params=(self.cfg["symbol"],), parse_dates=["bar_ts"],
        )
        conn.close()
        if candles.empty:
            return None, None
        candles = candles.iloc[::-1].reset_index(drop=True)
        
        # === LIVE: РАСЧЕТ ATR(14) и ADX(14) ===
        prev_close = candles['close'].shift(1)
        tr1 = candles['high'] - candles['low']
        tr2 = (candles['high'] - prev_close).abs()
        tr3 = (candles['low'] - prev_close).abs()
        candles['tr'] = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
        candles['atr'] = candles['tr'].rolling(window=14).mean().fillna(100.0)
        
        plus_dm = np.where((candles['high'] - candles['high'].shift(1)) > (candles['low'].shift(1) - candles['low']), np.maximum(candles['high'] - candles['high'].shift(1), 0), 0)
        minus_dm = np.where((candles['low'].shift(1) - candles['low']) > (candles['high'] - candles['high'].shift(1)), np.maximum(candles['low'].shift(1) - candles['low'], 0), 0)
        tr_smooth = candles['tr'].rolling(window=14).sum()
        plus_dm_smooth = pd.Series(plus_dm).rolling(window=14).sum()
        minus_dm_smooth = pd.Series(minus_dm).rolling(window=14).sum()
        plus_di = 100 * (plus_dm_smooth / tr_smooth)
        minus_di = 100 * (minus_dm_smooth / tr_smooth)
        dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di)
        candles['adx'] = dx.rolling(window=14).mean().fillna(0.0)
        # =========================================
        
        squeeze["begin"] = squeeze["bar_ts"] - pd.Timedelta(minutes=5)
        return candles, squeeze

    # ---------- выходы + трейлинг ----------
    def execute_exit(self, pos, reason, exit_price, pnl):
        """Выполняет реальную или тестовую заявку на закрытие позиции. Возвращает True при успехе, False при сбое."""
        side = "SELL" if pos["type"] == "LONG" else "BUY"
        quantity = 1
        
        if self.cfg.get("safe_mode", True):
            log.info("🛡️ SAFE_MODE: Заявка на закрытие симулирована (Dry Run).")
            self.bcs_client.place_order_dry_run(
                ticker=self.cfg["symbol"],
                class_code="SPBFUT",
                side=side,
                quantity=quantity
            )
            return True # В safe_mode считаем успехом для продолжения цикла
        else:
            log.info("🚀 ОТПРАВКА РЕАЛЬНОЙ ЗАЯВКИ НА ЗАКРЫТИЕ: %s", side)
            try:
                self.bcs_client.place_real_order(
                    ticker=self.cfg["symbol"],
                    class_code="SPBFUT",
                    side=side,
                    quantity=quantity
                )
                return True
            except Exception as e:
                log.critical("🚨 КРИТИЧЕСКИЙ СБОЙ ЗАКРЫТИЯ: %s. Позиция НЕ удалена из open_positions.", e)
                return False

    def check_pending_orders(self):
        """ИЗМЕНЕНИЕ P0: Проверяет статус ожидающих заявок и переносит их в open_positions при исполнении."""
        if not self.pending_orders:
            return
            
        orders_to_remove = []
        for client_order_id, pos_data in list(self.pending_orders.items()):
            try:
                status_data = self.bcs_client.get_order_status(client_order_id)
                if not status_data:
                    continue
                
                data = status_data.get("data", {})
                order_status = data.get("orderStatus")
                
                # orderStatus: 0=новая, 1=частично, 2=исполнена, 4=отменена, 8=rejected
                if order_status == 2:  # Полностью исполнена
                    # ИЗМЕНЕНИЕ P0: Используем фактическую среднюю цену исполнения
                    actual_price = float(data.get("averagePrice", pos_data["entry_price"]))
                    pos_data["entry_price"] = actual_price
                    pos_data["client_order_id"] = client_order_id
                    
                    self.open_positions.append(pos_data)
                    orders_to_remove.append(client_order_id)
                    log.info("✅ Заявка исполнена: %s, цена=%.1f, перенесена в open_positions", client_order_id, actual_price)
                    
                elif order_status in [4, 8]:  # Отменена или отклонена
                    orders_to_remove.append(client_order_id)
                    log.warning("⚠️ Заявка %s отменена или отклонена (status=%s)", client_order_id, order_status)
                
                # ИЗМЕНЕНИЕ P1: Таймаут 60 секунд для зависших заявок
                elif time.time() - pos_data.get("submission_time", 0) > 60:
                    log.warning("⏱️ ТАЙМАУТ: Заявка %s висит более 60 сек. Отменяем...", client_order_id)
                    try:
                        self.bcs_client.cancel_order(client_order_id)
                    except Exception as e:
                        log.error("❌ Ошибка отмены по таймауту: %s", e)
                    orders_to_remove.append(client_order_id)
                    
            except Exception as e:
                log.error("❌ Ошибка проверки статуса заявки %s: %s", client_order_id, e)
                
        for oid in orders_to_remove:
            del self.pending_orders[oid]

    def process_exits_and_trailing(self, bar):
        still_open = []
        is_eod = (bar["begin"].hour >= (self.cfg["end_hour"] - 1)) and (bar["begin"].minute >= 55)

        for pos in self.open_positions:
            # P0-FIX: предотвращаем повторное логирование одной и той же позиции
            if pos.get("_logged"):
                still_open.append(pos)
                continue
                
            exited, pnl, reason, exit_price = False, 0.0, "", 0.0

            if self.stop_trading_today or is_eod:
                sl = self.cfg["slippage_points"]
                exit_price = bar["close"] - sl if pos["type"] == "LONG" else bar["close"] + sl
                pnl = (exit_price - pos["entry_price"]) * self.cfg["point_cost"] - self.cfg["commission"] \
                      if pos["type"] == "LONG" else (pos["entry_price"] - exit_price) * self.cfg["point_cost"] - self.cfg["commission"]
                reason = "DAILY_STOP" if self.stop_trading_today else "EOD"
                exited = True
            else:
                if pos["type"] == "LONG" and bar["low"] <= pos["current_sl"]:
                    exit_price = pos["current_sl"] - self.cfg["slippage_points"]
                    pnl = (exit_price - pos["entry_price"]) * self.cfg["point_cost"] - self.cfg["commission"]
                    reason, exited = "SL", True
                elif pos["type"] == "SHORT" and bar["high"] >= pos["current_sl"]:
                    exit_price = pos["current_sl"] + self.cfg["slippage_points"]
                    pnl = (pos["entry_price"] - exit_price) * self.cfg["point_cost"] - self.cfg["commission"]
                    reason, exited = "SL", True

            if exited:
                # Сначала пытаемся выполнить закрытие
                exit_success = self.execute_exit(pos, reason, exit_price, pnl)
                
                if not exit_success:
                    # P0-2: При сбое закрытия позиция остается в open_positions, торговля стоп
                    self.stop_trading_today = True
                    log.critical("🛑 ТОРГОВЛЯ ОСТАНОВЛЕНА из-за сбоя закрытия позиции.")
                    still_open.append(pos) # Не удаляем из списка открытых!
                    continue # Переходим к следующей позиции
                
                # P0-FIX: помечаем позицию как залогированную ДО записи в CSV
                pos["_logged"] = True
                
                # P0-FIX: помечаем позицию как обработанную ДО логирования, чтобы избежать дублей при повторной обработке бара
                pos["_logged"] = True
                
                # Затем логируем и считаем убытки ТОЛЬКО если pnl < 0
                log.warning("CLOSE | %s | in=%.1f out=%.1f | PnL=%+.0f | %s",
                            pos["type"], pos["entry_price"], exit_price, pnl, reason)
                self.log_trade(pos, exit_price, pnl, reason, bar["begin"])
                
                if pnl < 0:
                    self.daily_losses += 1
                    self.daily_loss_rub += pnl  # pnl отрицательный, поэтому прибавляем
                    
                    max_loss = self.cfg.get("max_daily_loss_rub", 2000.0)
                    if self.daily_loss_rub <= -max_loss:
                        log.critical("�� ДНЕВНОЙ KILL-SWITCH: Убыток %.2f RUB достиг лимита %.2f RUB. Торговля остановлена.", 
                                     self.daily_loss_rub, max_loss)
                        self.stop_trading_today = True
                if self.daily_losses >= self.cfg["max_daily_losses"] and not self.stop_trading_today:
                    log.error("DAILY STOP ACTIVATED (losses=%d). Closing all.", self.daily_losses)
                    self.stop_trading_today = True
            else:
                if pos["type"] == "LONG":
                    pos["max_high"] = max(pos["max_high"], bar["high"])
                    new_sl = pos["max_high"] - pos["trail_distance"]
                    if new_sl > pos["entry_price"]:
                        pos["current_sl"] = max(pos["current_sl"], new_sl)
                else:
                    pos["min_low"] = min(pos["min_low"], bar["low"])
                    new_sl = pos["min_low"] + pos["trail_distance"]
                    if new_sl < pos["entry_price"]:
                        pos["current_sl"] = min(pos["current_sl"], new_sl)
                still_open.append(pos)

        self.open_positions = still_open

    # ---------- входы ----------
    def process_entries(self, bar, prev_bar, squeeze_df):
        if self.stop_trading_today:
            log.info("⏳ Пропуск входа: Активирован дневной стоп торговли.")
            return
            
        if len(self.open_positions) >= self.cfg["max_concurrent_positions"]:
            log.debug("⏳ Пропуск входа: Достигнут лимит одновременных позиций (%s/%s).", 
                     len(self.open_positions), self.cfg["max_concurrent_positions"])
            return
            
        # Проверка временного окна (P0.5)
        # P0-FIX: один вход на бар (бар может обрабатываться повторно в grace-периоде)
        _entry_bar_key = str(bar["begin"])
        if _entry_bar_key in self.entry_bars:
            log.debug("⏳ Пропуск входа: бар %s уже использован для входа.", _entry_bar_key)
            return

        # P0-FIX: запрет входа в зоне EOD-закрытия
        _bar_min = bar["begin"].hour * 60 + bar["begin"].minute
        _eod_min = (self.cfg["end_hour"] - 1) * 60 + 55
        if _bar_min >= _eod_min:
            log.debug("⏳ Пропуск входа: бар %s в зоне EOD-закрытия.", _entry_bar_key)
            return

        current_hour = bar["begin"].hour
        if not (self.cfg["start_hour"] <= current_hour < self.cfg["end_hour"]):
            log.info("⏳ Пропуск входа: Сигнал вне торгового окна (%s:00 - %s:00). Текущий час: %s", 
                     self.cfg["start_hour"], self.cfg["end_hour"], current_hour)
            return

        now_ts = int(bar["begin"].timestamp())
        self.entry_history_ts = [t for t in self.entry_history_ts if (now_ts - t) <= 3600]
        if len(self.entry_history_ts) >= self.cfg["max_entries_per_60_min"]:
            log.info("⏳ Пропуск входа: Достигнут лимит входов за последние 60 минут (%s/%s).", 
                     len(self.entry_history_ts), self.cfg["max_entries_per_60_min"])
            return

        # ИЗМЕНЕНИЕ P1: Ищем сигнал для ПРЕДЫДУЩЕГО бара (bar["begin"] - 5 минут)
        # Сигнал формируется по закрытию бара T, вход по open бара T+1
        previous_bar_time = bar["begin"] - pd.Timedelta(minutes=5)
        sig = squeeze_df[squeeze_df["begin"] == previous_bar_time]
        if sig.empty or pd.isna(sig.iloc[0]["direction"]):
            log.debug("⏳ Пропуск: Нет сигнала squeeze для бара %s", previous_bar_time)
            return
        direction = sig.iloc[0]["direction"]

        entry_price = bar["open"] + self.cfg["slippage_points"] if direction == "LONG" else bar["open"] - self.cfg["slippage_points"]
        
        # === LIVE: Фильтр ADX ===
        adx_val = float(prev_bar.get("adx", 0.0))
        adx_threshold = self.cfg.get("adx_threshold", 20.0)
        if adx_val < adx_threshold:
            log.debug("⏳ Пропуск входа: ADX (%.1f) ниже порога (%.1f). Рынок во флэте.", adx_val, adx_threshold)
            return
            
        # === LIVE: Динамический расчет SL и Trailing на основе ATR ===
        atr_val = float(bar.get("atr", 100.0))
        sl_dist = atr_val * self.cfg.get("atr_mult", 5.0)
        trail_dist = sl_dist * 1.0
        
        pos = {
            "type": direction,
            "entry_price": entry_price,
            "entry_time": bar["begin"],
            "current_sl": entry_price - sl_dist if direction == "LONG" else entry_price + sl_dist,
            "trail_distance": trail_dist,
            "max_high": entry_price,
            "min_low": entry_price,
        }
        # ИЗМЕНЕНИЕ P0-1: В safe_mode симулируем мгновенное исполнение, чтобы не зависать в pending
        if self.cfg.get("safe_mode", True):
            pos["is_dry_run"] = True
            pos["client_order_id"] = "DRY_RUN_" + str(uuid.uuid4())
            self.open_positions.append(pos)
            log.info("🛡️ SAFE_MODE: Позиция симулирована как исполненная (Dry Run), добавлена в open_positions.")
        else:
            import time
            client_order_id = str(uuid.uuid4())
            pos["client_order_id"] = client_order_id
            pos["submission_time"] = time.time()
            self.pending_orders[client_order_id] = pos
        
        self.entry_history_ts.append(now_ts)
        self.entry_bars.add(str(bar["begin"]))  # P0-FIX: бар использован
        
        # 🔒 ЛОГИКА ОТПРАВКИ ЗАЯВКИ ЧЕРЕЗ API
        if self.cfg.get("safe_mode", True):
            log.warning("🛡️ SAFE_MODE ВКЛЮЧЕН: Заявка НЕ отправлена на биржу!")
            self.bcs_client.place_order_dry_run(
                ticker=self.cfg["symbol"], 
                class_code="SPBFUT", 
                side="BUY" if direction == "LONG" else "SELL", 
                quantity=1
            )
        else:
            log.info("🚀 ОТПРАВКА РЕАЛЬНОЙ ЗАЯВКИ НА БИРЖУ!")
            self.bcs_client.place_real_order(
                ticker=self.cfg["symbol"], 
                class_code="SPBFUT", 
                side="BUY" if direction == "LONG" else "SELL", 
                quantity=1
            )
            
        log.info("ENTRY | %s | price=%.1f | SL=%.1f | open_pos=%d",
                 direction, entry_price, pos["current_sl"], len(self.open_positions))

    # ---------- лог сделок ----------
    def log_trade(self, pos, exit_price, pnl, reason, exit_bar_time):
        row = {
            "entry_time": pos["entry_time"],
            "exit_time": exit_bar_time,  # P0-FIX: время бара выхода для согласованности часовых поясов
            "type": pos["type"],
            "entry_price": pos["entry_price"],
            "exit_price": exit_price,
            "pnl": pnl,
            "reason": reason,
        }
        file_exists = os.path.exists(self.cfg["trades_log"])
        df = pd.DataFrame([row])
        df.to_csv(self.cfg["trades_log"], mode="a", header=not file_exists, index=False)

    # ---------- обновление информации о счете ----------
    def update_account_info(self):
        """Периодическое обновление информации о счете (раз в 5 минут)"""
        try:
            account_info = self.bcs_client.get_account_info()
            with open(self.cfg.get("account_info_file", "/home/kalian/moexbot/moex_gridbot_account.json"), 'w', encoding='utf-8') as f:
                json.dump(account_info, f, ensure_ascii=False, indent=2)
            log.info("✅ Информация о счете обновлена")
        except Exception as e:
            log.error("❌ Ошибка обновления информации о счете: %s", e)

    # ---------- главный цикл ----------
    def check_contract_expiration(self):
        """Проверяет, не истекает ли срок действия контракта (менее 3 дней)."""
        try:
            inst = self.bcs_client.find_instrument(self.cfg["symbol"])
            if not inst:
                log.critical("❌ КРИТИЧЕСКАЯ ОШИБКА: Инструмент %s не найден.", self.cfg["symbol"])
                raise RuntimeError("Instrument not found")
            
            maturity_date_str = inst.get("maturityDate") # формат "YYYYMMDD"
            if maturity_date_str:
                from datetime import datetime
                maturity_date = datetime.strptime(maturity_date_str, "%Y%m%d")
                days_to_expiry = (maturity_date - datetime.now()).days
                
                if days_to_expiry < 3:
                    log.critical("🛑 КРИТИЧЕСКАЯ ОШИБКА: До экспирации контракта %s осталось %d дней (< 3). Запуск запрещен.", self.cfg["symbol"], days_to_expiry)
                    raise RuntimeError("Contract expiring soon")
                else:
                    log.info("✅ Контракт %s действителен. До экспирации: %d дней.", self.cfg["symbol"], days_to_expiry)
        except Exception as e:
            log.critical("❌ Ошибка проверки экспирации: %s", e)
            raise

    def reconcile_portfolio(self):
        """Сверка локальных позиций с реальным портфелем брокера при старте."""
        # P0-B: В safe_mode реальных позиций нет, а виртуальные есть. Пропускаем сверку, чтобы избежать ложной блокировки.
        if self.cfg.get("safe_mode", True):
            return
            
        try:
            portfolio_data = self.bcs_client.get_portfolio()
            if not portfolio_data:
                log.warning("⚠️ Не удалось получить портфель для сверки.")
                return
            
            positions = portfolio_data.get("positions", [])
            # Ищем открытые позиции по нашему символу
            actual_positions = [p for p in positions if p.get("ticker") == self.cfg["symbol"] and p.get("quantity", 0) != 0]
            
            if len(actual_positions) != len(self.open_positions):
                log.critical("🚨 КРИТИЧЕСКОЕ РАСХОЖДЕНИЕ: В портфеле брокера найдено %d позиций по %s, а локально %d. Торговля заблокирована до ручной проверки.",
                             len(actual_positions), self.cfg["symbol"], len(self.open_positions))
                self.stop_trading_today = True
            else:
                log.info("✅ Сверка портфеля пройдена: локальные позиции совпадают с брокером (или портфель пуст).")
        except Exception as e:
            log.error("❌ Ошибка сверки портфеля: %s", e)

    def run(self):
        log.info("START | Paper-trading Squeeze bot | symbol=%s", self.cfg["symbol"])
        
        # Проверка экспирации контракта при запуске
        self.check_contract_expiration()
        
        # Сверка с реальным портфелем брокера
        self.reconcile_portfolio()
        
        # Первое обновление информации о счете при запуске
        self.update_account_info()
        
        last_account_update = time.time()
        ACCOUNT_UPDATE_INTERVAL = 300  # 5 минут
        
        while True:
            try:
                candles, squeeze = self.get_latest_data()
                if candles is None:
                    time.sleep(5)
                    continue

                # ИЗМЕНЕНИЕ: Обрабатываем ВСЕ новые бары, а не только последний
                now_utc = pd.Timestamp.now(tz='UTC')
                
                # Pending orders — раз на цикл, не на каждый бар
                self.check_pending_orders()
                
                processed_any = False
                candles_list = list(candles.iterrows())
                for i, (_, bar) in enumerate(candles_list):
                    bar_key = str(bar["begin"])
                    if bar_key in self.processed_bars:
                        continue
                    
                    bar_begin = pd.to_datetime(bar["begin"])
                    if bar_begin.tzinfo is None:
                        bar_begin = bar_begin.tz_localize('Europe/Moscow').tz_convert('UTC')
                    
                    bar_end_time = bar_begin + pd.Timedelta(minutes=5, seconds=20)
                    if now_utc < bar_end_time:
                        break
                    
                    data_lag_minutes = (now_utc - bar_begin).total_seconds() / 60
                    if data_lag_minutes > 15:
                        self.processed_bars.add(bar_key)
                        continue
                    
                    row_date = str(bar["begin"].date())
                    if self.current_date != row_date:
                        self.reset_daily_state(row_date)
                    
                    # Получаем предыдущий бар для проверки ADX
                    prev_bar = candles_list[i-1][1] if i > 0 else bar
                    
                    self.process_exits_and_trailing(bar)
                    self.process_entries(bar, prev_bar, squeeze)
                    processed_any = True
                    
                    if data_lag_minutes > 10.0:
                        self.processed_bars.add(bar_key)
                        log.debug("✅ Бар %s окончательно обработан (прошло %.1f мин).", bar_key, data_lag_minutes)
                    else:
                        log.debug("⏳ Бар %s предварительно обработан (прошло %.1f мин). Ждем сигнал.", bar_key, data_lag_minutes)
                
                if processed_any:
                    self.save_state()

                # Периодическое обновление информации о счете
                now = time.time()
                if now - last_account_update >= ACCOUNT_UPDATE_INTERVAL:
                    self.update_account_info()
                    last_account_update = now

                time.sleep(5)
            except Exception as e:
                log.exception("Loop error: %s", e)
                time.sleep(10)


if __name__ == "__main__":
    bot = SqueezeBot()
    bot.run()
