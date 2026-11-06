import os
import requests
import json
import logging
import uuid
from datetime import datetime, timedelta

log = logging.getLogger("bcs_execution")

class BCSClient:
    def __init__(self):
        # Строго используем имена переменных из вашего окружения
        self.refresh_token = os.getenv("BCS_REFRESH_TOKEN")
        self.agreement_id = os.getenv("BCS_AGREEMENT_ID")
        self.client_id = os.getenv("BCS_CLIENT_ID", "trade-api-write")
        
        if not self.refresh_token or not self.agreement_id:
            raise ValueError("Критическая ошибка: не найдены переменные окружения BCS_REFRESH_TOKEN или BCS_AGREEMENT_ID")
            
        self.access_token = None
        self.token_expires_at = None
        
        self.auth_url = "https://be.broker.ru/trade-api-keycloak/realms/tradeapi/protocol/openid-connect/token"
        self.limits_url = "https://be.broker.ru/trade-api-bff-limit/api/v1/limits"
        self.orders_url = "https://be.broker.ru/trade-api-bff-operations/api/v1/orders"

    def _get_access_token(self):
        """Получает или обновляет access_token"""
        if self.access_token and datetime.now() < self.token_expires_at:
            return self.access_token

        payload = {
            "client_id": self.client_id,
            "refresh_token": self.refresh_token,
            "grant_type": "refresh_token"
        }
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        
        try:
            response = requests.post(self.auth_url, data=payload, headers=headers, timeout=10)
            response.raise_for_status()
            data = response.json()
            
            self.access_token = data["access_token"]
            expires_in = data.get("expires_in", 86400)
            self.token_expires_at = datetime.now() + timedelta(seconds=expires_in - 3600)
            log.info("✅ Access token успешно получен/обновлен")
            return self.access_token
        except requests.exceptions.RequestException as e:
            log.error(f"❌ Ошибка получения токена: {e}")
            if hasattr(e, 'response') and e.response is not None:
                log.error(f"Ответ сервера: {e.response.text}")
            raise

    def get_headers(self):
        """Возвращает заголовки для запросов к API"""
        return {
            "Authorization": f"Bearer {self._get_access_token()}",
            "Content-Type": "application/json"
        }

    def check_limits(self):
        """Проверяет лимиты и портфель (Тестовый запрос)"""
        try:
            response = requests.get(self.limits_url, headers=self.get_headers(), timeout=10)
            response.raise_for_status()
            data = response.json()
            
            # ИСПРАВЛЕНИЕ: API возвращает "futuresLimits" (во множественном числе)
            futures_limits = data.get("futuresLimits", [])
            if futures_limits:
                # Ищем лимит с положительным cbpLimit (обычно это T0 или T1)
                active_limit = next((fl for fl in futures_limits if fl.get("cbpLimit", 0) > 0), futures_limits[0])
                
                free_cash = active_limit.get("cbpLimit", 0)
                var_margin = active_limit.get("varMargin", 0)
                go_positions = active_limit.get("cbplUsedForPositions", 0)
                go_orders = active_limit.get("cbplUsedForOrders", 0)
                
                log.info("📊 Статус счета ФОРТС:")
                log.info(f"   Доступный лимит (cbpLimit): {free_cash:,.2f} RUB")
                log.info(f"   Вариационная маржа (varMargin): {var_margin:,.2f} RUB")
                log.info(f"   ГО под позиции: {go_positions:,.2f} RUB")
                log.info(f"   ГО под заявки: {go_orders:,.2f} RUB")
                
                # Предупреждение, если лимит ниже стандартного ГО на Si (~12700)
                if free_cash < 10000:
                    log.warning("⚠️ ВНИМАНИЕ: Доступный лимит (%.2f RUB) может быть недостаточен для ГО по 1 контракту Si (~12700 RUB). Проверьте баланс в приложении БКС.", free_cash)
            else:
                log.warning("⚠️ Данные по срочному рынку (futuresLimits) не найдены.")
                
            return data
        except requests.exceptions.RequestException as e:
            log.error(f"❌ Ошибка получения лимитов: {e}")
            if hasattr(e, 'response') and e.response is not None:
                log.error(f"Ответ сервера: {e.response.text}")
            raise

    def generate_order_payload(self, ticker, class_code, side, quantity, price=None):
        """Генерирует JSON для заявки"""
        client_order_id = str(uuid.uuid4())
        
        # ИЗМЕНЕНИЕ P0: Согласно trade-api-docs.pdf, side и orderType должны быть строками "1" или "2"
        # side: 1 – Покупка, 2 – Продажа
        # orderType: 1 – рыночная заявка, 2 – лимитная
        side_str = "1" if str(side).upper() in ["BUY", "1"] else "2"
        order_type_str = "2" if price is not None else "1"
        
        payload = {
            "clientOrderId": client_order_id,
            "side": side_str,
            "orderType": order_type_str,
            "orderQuantity": int(quantity),
            "ticker": ticker,
            "classCode": class_code
        }
        if price is not None:
            payload["price"] = price
            
        return payload

    def place_order_dry_run(self, ticker, class_code, side, quantity, price=None):
        """Dry Run: только логирует, какую заявку мы бы отправили"""
        payload = self.generate_order_payload(ticker, class_code, side, quantity, price)
        log.info("📝 DRY RUN: Заявка НЕ отправлена. Вот payload, который был бы отправлен:")
        log.info(json.dumps(payload, indent=2))
        return payload

    def place_real_order(self, ticker, class_code, side, quantity, price=None):
        """Реальная отправка заявки на биржу (ТОЛЬКО если SAFE_MODE выключен)"""
        payload = self.generate_order_payload(ticker, class_code, side, quantity, price)
        try:
            response = requests.post(self.orders_url, json=payload, headers=self.get_headers(), timeout=10)
            # ИЗМЕНЕНИЕ P2: Автоматический retry при истечении токена (401)
            if response.status_code == 401:
                log.warning("⚠️ Токен истек (401). Принудительное обновление и повтор запроса...")
                self.access_token = None  # Сброс кэша токена (исправлена опечатка)
                self.token_expires_at = None
                response = requests.post(self.orders_url, json=payload, headers=self.get_headers(), timeout=10)
            response.raise_for_status()
            data = response.json()
            log.info("✅ ЗАЯВКА УСПЕШНО ОТПРАВЛЕНА! clientOrderId: %s, status: %s", 
                     payload['clientOrderId'], data.get('status'))
            return data
        except requests.exceptions.RequestException as e:
            log.error("❌ ОШИБКА ОТПРАВКИ ЗАЯВКИ: %s", e)
            if hasattr(e, 'response') and e.response is not None:
                log.error("Ответ сервера: %s", e.response.text)
            raise

    # =========================================================================
    # НОВЫЕ МЕТОДЫ ДЛЯ ДИАГНОСТИКИ И УПРАВЛЕНИЯ
    # =========================================================================

    def find_instrument(self, ticker):
        """Поиск инструмента по тикеру (возвращает полную информацию: lotSize, stepPrice, etc.)"""
        url = "https://be.broker.ru/trade-api-information-service/api/v1/instruments/by-tickers"
        payload = {"tickers": [ticker]}
        try:
            response = requests.post(url, json=payload, headers=self.get_headers(), timeout=10)
            response.raise_for_status()
            data = response.json()
            
            # API БКС возвращает список напрямую, а не объект с ключом "instruments"
            if isinstance(data, list):
                instruments = data
            elif isinstance(data, dict):
                instruments = data.get("instruments", [])
            else:
                instruments = []
                
            if not instruments:
                log.warning("⚠️ Инструмент %s не найден", ticker)
                return None
            # Ищем инструмент на срочном рынке (SPBFUT)
            for inst in instruments:
                boards = inst.get("boards", [])
                for b in boards:
                    if b.get("classCode") == "SPBFUT":
                        log.info("✅ Найден фьючерс: %s (борд SPBFUT)", inst.get("ticker"))
                        return inst
            # Если SPBFUT не нашли, возвращаем первый
            log.info("ℹ️ Найден инструмент: %s", instruments[0].get("ticker"))
            return instruments[0]
        except requests.exceptions.RequestException as e:
            log.error("❌ Ошибка поиска инструмента: %s", e)
            if hasattr(e, 'response') and e.response is not None:
                log.error("Ответ сервера: %s", e.response.text)
            return None

    def get_trading_status(self, class_code="SPBFUT"):
        """Получение статуса торговой сессии (OPEN/CLOSE)"""
        url = f"https://be.broker.ru/trade-api-information-service/api/v1/trading-schedule/status"
        try:
            response = requests.get(url, headers=self.get_headers(), 
                                   params={"classCode": class_code}, timeout=10)
            response.raise_for_status()
            data = response.json()
            status = data.get("tradingSessionStatus", "UNKNOWN")
            session_type = data.get("tradingSessionType", "UNKNOWN")
            log.info("📊 Статус сессии %s: %s (%s)", class_code, status, session_type)
            return data
        except requests.exceptions.RequestException as e:
            log.error("❌ Ошибка получения статуса сессии: %s", e)
            if hasattr(e, 'response') and e.response is not None:
                log.error("Ответ сервера: %s", e.response.text)
            return None

    def get_portfolio(self):
        """Получение полного портфеля (позиции, PnL, стоимость)"""
        url = "https://be.broker.ru/trade-api-bff-portfolio/api/v1/portfolio"
        try:
            response = requests.get(url, headers=self.get_headers(), timeout=10)
            response.raise_for_status()
            data = response.json()
            
            # API БКС возвращает список позиций напрямую, а не объект с ключом "positions"
            if isinstance(data, list):
                positions = data
            elif isinstance(data, dict):
                positions = data.get("positions", [])
            else:
                positions = []
                
            log.info("📊 В портфеле %d позиций", len(positions))
            # Возвращаем в стандартизированном формате для совместимости
            return {"positions": positions}
        except requests.exceptions.RequestException as e:
            log.error("❌ Ошибка получения портфеля: %s", e)
            if hasattr(e, 'response') and e.response is not None:
                log.error("Ответ сервера: %s", e.response.text)
            return None

    def get_order_status(self, client_order_id):
        """Получение статуса ранее созданной заявки"""
        url = f"https://be.broker.ru/trade-api-bff-operations/api/v1/orders/{client_order_id}"
        try:
            response = requests.get(url, headers=self.get_headers(), timeout=10)
            # ИЗМЕНЕНИЕ P2: Автоматический retry при истечении токена (401)
            if response.status_code == 401:
                log.warning("⚠️ Токен истек (401) при проверке статуса. Обновляем и повторяем...")
                self.access_token = None
                self.token_expires_at = None
                response = requests.get(url, headers=self.get_headers(), timeout=10)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            log.error("❌ Ошибка получения статуса заявки: %s", e)
            if hasattr(e, 'response') and e.response is not None:
                log.error("Ответ сервера: %s", e.response.text)
            return None

    def cancel_order(self, original_client_order_id):
        """Отмена ранее созданной заявки"""
        import uuid
        url = f"https://be.broker.ru/trade-api-bff-operations/api/v1/orders/{original_client_order_id}/cancel"
        payload = {"clientOrderId": str(uuid.uuid4())}
        try:
            response = requests.post(url, json=payload, headers=self.get_headers(), timeout=10)
            response.raise_for_status()
            data = response.json()
            log.info("✅ Заявка %s отменена. Статус: %s", original_client_order_id, data.get('status'))
            return data
        except requests.exceptions.RequestException as e:
            log.error("❌ Ошибка отмены заявки: %s", e)
            if hasattr(e, 'response') and e.response is not None:
                log.error("Ответ сервера: %s", e.response.text)
            raise

    def get_account_info(self):
        """
        Получает полную информацию о счете:
        - Маржинальные показатели (forts_stability, portfolio_value)
        - Лимиты ФОРТС (futuresLimits)
        - Портфель (positions)
        Возвращает словарь со всеми данными для сохранения в JSON
        """
        from datetime import datetime, timezone
        
        result = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "agreement_id": self.agreement_id,
            "forts_stability": {},
            "portfolio_value": {},
            "futures_limits": [],
            "positions": [],
            "futures_parameters": {}
        }
        
        # 1. Получаем маржинальные показатели
        try:
            margin_url = "https://be.broker.ru/trade-api-bff-marginal-indicators/api/v1/marginal-indicators"
            response = requests.get(margin_url, headers=self.get_headers(), timeout=10)
            response.raise_for_status()
            margin_data = response.json()
            
            if margin_data.get("fortsStability"):
                fs = margin_data["fortsStability"]
                result["forts_stability"] = {
                    "ownFunds": fs.get("ownFunds", 0),
                    "freeCash": fs.get("freeCash", 0),
                    "stabilityStatusName": fs.get("stabilityStatusName", "Unknown"),
                    "stabilityStatusId": fs.get("stabilityStatusId", -1),
                    "riskLevel": fs.get("riskLevel", 0),
                    "refillSum": fs.get("refillSum", 0),
                    "fortsMarginCall": fs.get("fortsMarginCall", 0),
                    "fortsForcedClosure": fs.get("fortsForcedClosure", 0)
                }
                log.info("📊 FORTS Stability: ownFunds=%.2f, freeCash=%.2f, status=%s",
                         fs.get("ownFunds", 0), fs.get("freeCash", 0), fs.get("stabilityStatusName"))
            
            if margin_data.get("portfolioCurrentValue"):
                pcv = margin_data["portfolioCurrentValue"]
                result["portfolio_value"] = {
                    "currentValueRub": pcv.get("currentValueRub", 0),
                    "dailyPortfolioChangeRub": pcv.get("dailyPortfolioChangeRub", 0),
                    "dailyPortfolioChangePerc": pcv.get("dailyPortfolioChangePerc", 0),
                    "totalPortfolioChangeRub": pcv.get("totalPortfolioChangeRub", 0),
                    "collateralAvailable": pcv.get("collateralAvailable", 0),
                    "varMargin": pcv.get("varMargin", 0)
                }
            
            if margin_data.get("futuresParameters"):
                fp = margin_data["futuresParameters"]
                result["futures_parameters"] = {
                    "futuresValue": fp.get("futuresValue", 0),
                    "positions": fp.get("futuresPortfolio", [])
                }
        except Exception as e:
            log.error("❌ Ошибка получения маржинальных показателей: %s", e)
        
        # 2. Получаем лимиты ФОРТС
        try:
            limits_data = self.check_limits()
            if limits_data:
                futures_limits = limits_data.get("futuresLimits", [])
                if isinstance(futures_limits, dict):
                    futures_limits = [futures_limits]
                result["futures_limits"] = futures_limits
        except Exception as e:
            log.error("❌ Ошибка получения лимитов: %s", e)
        
        # 3. Получаем портфель
        try:
            portfolio_data = self.get_portfolio()
            if portfolio_data:
                positions = portfolio_data.get("positions", [])
                # Фильтруем только ненулевые позиции
                result["positions"] = [p for p in positions if p.get("quantity", 0) != 0]
        except Exception as e:
            log.error("❌ Ошибка получения портфеля: %s", e)
        
        return result
