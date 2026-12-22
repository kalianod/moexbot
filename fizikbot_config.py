"""fizikbot_config.py — параметры бота CRH7 (БКС). Без логики."""
from pathlib import Path
from datetime import date

BASE = Path(__file__).resolve().parent
SYMBOL = "CRH7"
CLASS_CODE = "SPBFUT"
QUANTITY = 1
MAX_OPEN_POSITIONS = 1
SAFE_MODE = True
REAL_MONEY_ENV = "CONFIRM_REAL_MONEY"

# Спецификация (MOEX + API БКС, проверено 21.12.2026)
PRICE_STEP = 0.001
PRICE_SCALE = 3
TICK_VALUE_RUB = 1.0
LOT_SIZE = 1000
EXPIRY = date(2027, 3, 18)
EXPIRY_WARN_DAYS = 7
EXPIRY_BLOCK_DAYS = 2

# ГО категорийное (безопасный вариант), MOEX на 19.12.2026
GO_LONG_RUB = 2775.86
GO_SHORT_RUB = 2881.59
GO_AS_OF = "2026-12-19"
LIMIT_SAFETY_MULT = 1.5

# Издержки: тариф БКС "Трейдер" + сборы MOEX
BROKER_FEE_RUB = 1.2
EXCHANGE_FEE_RUB = 0.59
SPREAD_TICKS = 1
MONTHLY_FEE_RUB = 299.0
PLAN_ROUNDS_PER_MONTH = 200
PROFIT_SAFETY_FACTOR = 1.5

# Риск
DAILY_LOSS_LIMIT_RUB = 0.0
MAX_ENTRIES_PER_HOUR = 60

# Данные и цикл
BAR_PERIOD = "5min"
BAR_SECONDS = 300
MAX_BAR_AGE_SEC = 420
CYCLE_SLEEP_SEC = 20

# Пути
STATE_FILE = BASE / "fizikbot_state.json"
DB_FILE = BASE / "fizikbot.db"
KILL_FLAG = BASE / "fizikbot_kill.flag"
LOG_FILE = BASE / "logs" / "fizikbot_crh7.log"
TRADES_CSV = BASE / "logs" / "fizikbot_trades.csv"
CANDLES_DB = BASE / "futoi.db"

(BASE / "logs").mkdir(exist_ok=True)

# Стратегия событийного контрариана
TP_STEPS = 350
SL_STEPS = 425
HOLD_SESSIONS = 3
DRY_FREE_LIMIT_RUB = 4885.03

# Перекрытие позиций в DRY RUN
DRY_OVERLAP = True
MAX_OPEN_POSITIONS_OVERLAP = 60

# ДОПОЛНЕНО: URL свечей БКС — свежая цена момента решения
CANDLES_URL = "https://be.broker.ru/trade-api-market-data-connector/api/v1/candles-chart"
