"""fizikbot_costs.py — издержки и безубыточность."""
import math
import fizikbot_config as C

def trade_cost_rub(quantity=None, spread_ticks=None):
    q = C.QUANTITY if quantity is None else quantity
    sp = C.SPREAD_TICKS if spread_ticks is None else spread_ticks
    return (C.BROKER_FEE_RUB + C.EXCHANGE_FEE_RUB) * 2 * q + sp * C.TICK_VALUE_RUB * q

def overhead_per_round_rub(rounds_per_month=None):
    n = C.PLAN_ROUNDS_PER_MONTH if rounds_per_month is None else rounds_per_month
    return C.MONTHLY_FEE_RUB / max(int(n), 1)

def breakeven_ticks(quantity=None, rounds_per_month=None, spread_ticks=None):
    q = C.QUANTITY if quantity is None else quantity
    return (trade_cost_rub(q, spread_ticks) + overhead_per_round_rub(rounds_per_month)) / (C.TICK_VALUE_RUB * q)

def min_profit_ticks(safety=None, **kw):
    s = C.PROFIT_SAFETY_FACTOR if safety is None else safety
    return int(math.ceil(breakeven_ticks(**kw) * s))

def ticks_between(entry, exit_, side):
    d = (exit_ - entry) / C.PRICE_STEP
    return int(round(d if str(side).upper() == "LONG" else -d))

def net_pnl_rub(entry, exit_, side, quantity=None):
    q = C.QUANTITY if quantity is None else quantity
    return ticks_between(entry, exit_, side) * C.TICK_VALUE_RUB * q - trade_cost_rub(q)
