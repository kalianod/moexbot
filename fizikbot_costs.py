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


if __name__ == "__main__":
    # ДОПОЛНЕНО: самопроверка модуля. Выполняется ТОЛЬКО при прямом запуске файла
    # (python fizikbot_costs.py). При import ботом не выполняется — на торговлю не влияет.
    exp = ((C.BROKER_FEE_RUB + C.EXCHANGE_FEE_RUB) * 2 * C.QUANTITY
           + C.SPREAD_TICKS * C.TICK_VALUE_RUB * C.QUANTITY)
    be = (exp + C.MONTHLY_FEE_RUB / C.PLAN_ROUNDS_PER_MONTH) / (C.TICK_VALUE_RUB * C.QUANTITY)
    ok_cost = abs(trade_cost_rub() - exp) < 1e-9
    ok_tariff = abs(trade_cost_rub() - 4.58) < 1e-9          # текущий тариф БКС+MOEX+спред
    ok_q2 = abs(trade_cost_rub(quantity=2) - exp * 2) < 1e-9
    ok_sp2 = abs(trade_cost_rub(spread_ticks=2) - (exp + C.TICK_VALUE_RUB * C.QUANTITY)) < 1e-9
    ok_oh = abs(overhead_per_round_rub() - C.MONTHLY_FEE_RUB / C.PLAN_ROUNDS_PER_MONTH) < 1e-9
    ok_be = abs(breakeven_ticks() - be) < 1e-9
    ok_mp = min_profit_ticks() == math.ceil(be * C.PROFIT_SAFETY_FACTOR)
    ok_tl = ticks_between(12.500, 12.600, "long") == 100
    ok_ts = ticks_between(12.500, 12.600, "short") == -100
    ok_zero = ticks_between(12.500, 12.500, "long") == 0
    ok_net = abs(net_pnl_rub(12.500, 12.600, "long") - (100 * C.TICK_VALUE_RUB - exp)) < 1e-9
    print("cost", ok_cost, "| tariff4.58", ok_tariff, "| qty2", ok_q2, "| spread2", ok_sp2,
          "| overhead", ok_oh)
    print("breakeven", ok_be, "| min_profit", ok_mp, "| ticks L/S", ok_tl, ok_ts,
          "| zero", ok_zero, "| net", ok_net)
    print("SELFTEST_OK" if all([ok_cost, ok_tariff, ok_q2, ok_sp2, ok_oh, ok_be,
                                ok_mp, ok_tl, ok_ts, ok_zero, ok_net]) else "SELFTEST_FAIL")
