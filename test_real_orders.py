#!/usr/bin/env python3
"""
test_real_orders.py
Тестовый скрипт для проверки отправки реальных заявок в БКС.
Выполняет 3 шага:
  1. Лимитный ордер на 500 пунктов ниже рынка + отмена
  2. Рыночный круг (BUY + SELL)
  3. Лимитный круг (BUY чуть выше рынка + SELL с прибылью)

ВАЖНО: Требует переменную окружения CONFIRM_REAL_MONEY=YES
"""

import os
import json
import time
import uuid
import sqlite3
import requests
import pandas as pd
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv

# Загружаем переменные окружения
load_dotenv('/home/kalian/moexbot/.env', override=False)

# === ЗАЩИТА ОТ СЛУЧАЙНОГО ЗАПУСКА ===
if os.getenv("CONFIRM_REAL_MONEY") != "YES":
    print("⚠️  ТЕСТ ОТМЕНЕН.")
    print("💡 Для запуска реальных заявок установите переменную окружения:")
    print("   export CONFIRM_REAL_MONEY=YES")
    exit(0)

TOKEN = os.getenv("BCS_REFRESH_TOKEN")
CLIENT_ID = "trade-api-write"
TICKER = "SiZ6"
CLASS_CODE = "SPBFUT"

AUTH_URL = "https://be.broker.ru/trade-api-keycloak/realms/tradeapi/protocol/openid-connect/token"
ORDERS_URL = "https://be.broker.ru/trade-api-bff-operations/api/v1/orders"
CANDLES_URL = "https://be.broker.ru/trade-api-market-data-connector/api/v1/candles-chart"

# Кэш access-токена
_access_token = None
_token_expires_at = None

def get_access_token():
    global _access_token, _token_expires_at
    if _access_token and datetime.now() < _token_expires_at:
        return _access_token
    
    r = requests.post(AUTH_URL, data={
        "client_id": CLIENT_ID,
        "refresh_token": TOKEN,
        "grant_type": "refresh_token"
    }, headers={"Content-Type": "application/x-www-form-urlencoded"}, timeout=10)
    r.raise_for_status()
    data = r.json()
    _access_token = data["access_token"]
    expires_in = data.get("expires_in", 86400)
    _token_expires_at = datetime.now() + timedelta(seconds=expires_in - 3600)
    print("✅ Access token получен/обновлен")
    return _access_token

def get_headers():
    return {
        "Authorization": f"Bearer {get_access_token()}",
        "Content-Type": "application/json"
    }

def get_current_price_via_api():
    """
    Получение актуальной цены.
    Приоритет: 1) Локальная БД (самая свежая, без задержек)
               2) API БКС (исторические свечи)
               3) Hardcoded fallback
    """
    # ПРИОРИТЕТ 1: Локальная БД (обновляется каждые 5 минут, без задержек API)
    try:
        conn = sqlite3.connect('/home/kalian/moexbot/futoi.db')
        df = pd.read_sql_query(
            "SELECT close, begin FROM candles_cache WHERE symbol = ? AND period = '5min' ORDER BY begin DESC LIMIT 1",
            conn, params=(TICKER,)
        )
        conn.close()
        if not df.empty:
            price = float(df.iloc[0]['close'])
            bar_time = df.iloc[0]['begin']
            print(f"📊 Цена из локальной БД: {price:.1f} (бар: {bar_time})")
            return price
    except Exception as e:
        print(f"⚠️ Не удалось получить цену из БД: {e}")
    
    # ПРИОРИТЕТ 2: API БКС (исторические свечи)
    try:
        now = datetime.now(timezone.utc)
        start = now - timedelta(minutes=30)
        
        params = {
            "classCode": CLASS_CODE,
            "ticker": TICKER,
            "startDate": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "endDate": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "timeFrame": "M5"
        }
        
        r = requests.get(CANDLES_URL, params=params, headers=get_headers(), timeout=10)
        r.raise_for_status()
        data = r.json()
        
        bars = data.get("bars", [])
        if bars:
            last_bar = bars[-1]
            price = float(last_bar["close"])
            print(f"📊 Цена из API БКС (последняя свеча): {price:.1f}")
            return price
    except Exception as e:
        print(f"⚠️ Не удалось получить цену через API БКС: {e}")
    
    print("⚠️ Используем fallback цену 85000.0")
    return 85000.0

def place_order(side, order_type, quantity, price=None):
    """
    Отправка заявки на биржу.
    
    side: "BUY" или "SELL" (будет конвертировано в "1" или "2")
    order_type: "MARKET" или "LIMIT" (будет конвертировано в "1" или "2")
    quantity: целое число > 0
    price: обязательна только для LIMIT
    """
    # API БКС требует строковые представления чисел для enum полей
    side_map = {"BUY": "1", "SELL": "2", "1": "1", "2": "2"}
    order_type_map = {"MARKET": "1", "LIMIT": "2", "1": "1", "2": "2"}
    
    payload = {
        "clientOrderId": str(uuid.uuid4()),
        "side": side_map.get(side, side),
        "orderType": order_type_map.get(order_type, order_type),
        "orderQuantity": int(quantity),
        "ticker": TICKER,
        "classCode": CLASS_CODE
    }
    if price is not None:
        payload["price"] = float(price)
    
    print(f"\n   📤 Отправка заявки:")
    print(f"      {json.dumps(payload, indent=6)}")
    
    try:
        r = requests.post(ORDERS_URL, json=payload, headers=get_headers(), timeout=10)
        if r.status_code == 200:
            data = r.json()
            print(f"   ✅ Успех! Статус: {data.get('status')}")
            print(f"      clientOrderId: {payload['clientOrderId']}")
            return payload['clientOrderId']
        else:
            print(f"   ❌ Ошибка HTTP {r.status_code}")
            try:
                err = r.json()
                print(f"      Детали: {json.dumps(err, indent=6, ensure_ascii=False)}")
            except Exception:
                print(f"      Ответ: {r.text[:300]}")
            return None
    except Exception as e:
        print(f"   ❌ Исключение при отправке: {e}")
        return None

def cancel_order(client_order_id):
    """Отмена заявки по clientOrderId"""
    payload = {"clientOrderId": str(uuid.uuid4())}
    url = f"{ORDERS_URL}/{client_order_id}/cancel"
    
    print(f"\n   🔄 Отмена заявки {client_order_id}...")
    try:
        r = requests.post(url, json=payload, headers=get_headers(), timeout=10)
        if r.status_code == 200:
            data = r.json()
            print(f"   ✅ Ордер отменен. Статус: {data.get('status')}")
        else:
            print(f"   ❌ Ошибка отмены HTTP {r.status_code}: {r.text[:300]}")
    except Exception as e:
        print(f"   ❌ Исключение при отмене: {e}")

def get_order_status(client_order_id):
    """Получение статуса заявки"""
    url = f"{ORDERS_URL}/{client_order_id}"
    try:
        r = requests.get(url, headers=get_headers(), timeout=10)
        if r.status_code == 200:
            return r.json()
        else:
            print(f"   ⚠️ Не удалось получить статус: HTTP {r.status_code}")
            return None
    except Exception as e:
        print(f"   ⚠️ Исключение при получении статуса: {e}")
        return None

# =========================================================================
# ГЛАВНАЯ ЛОГИКА
# =========================================================================
print("=" * 80)
print("⚠️  ВНИМАНИЕ: ЭТО ТЕСТ РЕАЛЬНЫХ ТОРГОВЫХ ЗАЯВОК (REAL MONEY) ⚠️")
print("=" * 80)
print(f"Инструмент: {TICKER} | Счет: {os.getenv('BCS_AGREEMENT_ID')}")
print("✅ Подтверждение получено через CONFIRM_REAL_MONEY=YES\n")

try:
    current_price = get_current_price_via_api()
    
    # -------------------------------------------------------------------------
    # ШАГ 1: Лимитный ордер далеко от рынка (и его отмена)
    # -------------------------------------------------------------------------
    print("\n" + "=" * 80)
    print("[ШАГ 1] Лимитный ордер на ПОКУПКУ на 500 пунктов НИЖЕ рынка + отмена")
    print("=" * 80)
    limit_price_far = current_price - 500.0
    order_id_1 = place_order(side="BUY", order_type="LIMIT", quantity=1, price=limit_price_far)
    
    if order_id_1:
        print("\n   ⏳ Ждем 4 секунды (проверьте приложение БКС)...")
        time.sleep(4)
        
        # Проверяем статус
        status = get_order_status(order_id_1)
        if status:
            data = status.get("data", {})
            print(f"   📋 Статус заявки: orderStatus={data.get('orderStatus')} (0=новая, 1=частично, 2=исполнена, 4=отменена)")
        
        cancel_order(order_id_1)

    # -------------------------------------------------------------------------
    # ШАГ 2: Рыночный круг (BUY + SELL)
    # -------------------------------------------------------------------------
    print("\n" + "=" * 80)
    print("[ШАГ 2] Рыночный круг: BUY по рынку → SELL по рынку")
    print("=" * 80)
    order_id_2_buy = place_order(side="BUY", order_type="MARKET", quantity=1)
    
    if order_id_2_buy:
        print("\n   ⏳ Ждем 3 секунды для исполнения...")
        time.sleep(3)
        
        status = get_order_status(order_id_2_buy)
        if status:
            data = status.get("data", {})
            print(f"   📋 Статус BUY: orderStatus={data.get('orderStatus')}, "
                  f"executedQty={data.get('executedQuantity')}, "
                  f"averagePrice={data.get('averagePrice')}")
        
        print("\n   🔄 Закрываем позицию рыночной продажей...")
        order_id_2_sell = place_order(side="SELL", order_type="MARKET", quantity=1)
        
        if order_id_2_sell:
            time.sleep(2)
            status = get_order_status(order_id_2_sell)
            if status:
                data = status.get("data", {})
                print(f"   📋 Статус SELL: orderStatus={data.get('orderStatus')}, "
                      f"executedQty={data.get('executedQuantity')}, "
                      f"averagePrice={data.get('averagePrice')}")

    # -------------------------------------------------------------------------
    # ШАГ 3: Лимитный круг (BUY чуть выше рынка + SELL с прибылью)
    # -------------------------------------------------------------------------
    print("\n" + "=" * 80)
    print("[ШАГ 3] Лимитный круг: BUY лимитный (чуть выше рынка) → SELL лимитный (+5 п.)")
    print("=" * 80)
    limit_price_close = current_price + 2.0
    order_id_3_buy = place_order(side="BUY", order_type="LIMIT", quantity=1, price=limit_price_close)
    
    if order_id_3_buy:
        print("\n   ⏳ Ждем 3 секунды для исполнения лимитной заявки на вход...")
        time.sleep(3)
        
        status = get_order_status(order_id_3_buy)
        if status:
            data = status.get("data", {})
            print(f"   📋 Статус BUY: orderStatus={data.get('orderStatus')}, "
                  f"executedQty={data.get('executedQuantity')}, "
                  f"averagePrice={data.get('averagePrice')}")
        
        limit_price_close_profit = limit_price_close + 5.0
        print(f"\n   🔄 Выставляем лимитную продажу на {limit_price_close_profit:.1f} (+5 пунктов)...")
        order_id_3_sell = place_order(side="SELL", order_type="LIMIT", quantity=1, price=limit_price_close_profit)
        
        if order_id_3_sell:
            time.sleep(2)
            status = get_order_status(order_id_3_sell)
            if status:
                data = status.get("data", {})
                print(f"   📋 Статус SELL: orderStatus={data.get('orderStatus')}")
                if data.get("orderStatus") in [0, 1]:
                    print(f"   💡 Ордер на продажу ещё висит. Вы можете отменить его вручную:")
                    print(f"      curl -X POST '{ORDERS_URL}/{order_id_3_sell}/cancel' \\")
                    print(f"           -H 'Authorization: Bearer <token>' \\")
                    print(f"           -H 'Content-Type: application/json' \\")
                    print(f"           -d '{{\"clientOrderId\": \"<new-uuid>\"}}'")

    print("\n" + "=" * 80)
    print("✅ ТЕСТОВЫЕ ЗАЯВКИ ОБРАБОТАНЫ.")
    print("📱 Проверьте историю сделок в приложении БКС Мир инвестиций!")
    print("=" * 80)

except Exception as e:
    print(f"\n❌ КРИТИЧЕСКАЯ ОШИБКА: {e}")
    import traceback
    traceback.print_exc()
