"""fizikbot_emergency.py — аварийная остановка и закрытие от РЕАЛЬНОГО портфеля."""
import os, sys, json
import fizikbot_config as C, fizikbot_state as S, fizikbot_engine as G

def arm(reason="operator"): S.set_kill(reason)
def disarm(): S.clear_kill()

def broker_positions(cli):
    pf = cli.get_portfolio() or {}
    return [p for p in pf.get("positions", [])
            if p.get("ticker") == C.SYMBOL and (p.get("quantity") or 0) != 0]

def close_all(reason="emergency"):
    G.setup_log(); arm(reason)
    e = G.Engine(); st = e.st
    res = {"kill": True, "virtual_closed": 0, "broker": "n/a", "orders": []}
    last = st.get("last_price"); lb = st.get("last_bar")
    for idx in range(len(st.get("positions", [])) - 1, -1, -1):
        if last:
            e.close_pos(idx, float(last), "emergency", lb); res["virtual_closed"] += 1
    S.save(st)
    live = (not C.SAFE_MODE) and os.getenv(C.REAL_MONEY_ENV) == "YES"
    if live:
        try:
            cli = e.client()
            for p in broker_positions(cli):
                q = int(abs(p.get("quantity") or 0))
                side = "SELL" if (p.get("quantity") or 0) > 0 else "BUY"
                r = cli.place_real_order(ticker=C.SYMBOL, class_code=C.CLASS_CODE, side=side, quantity=q)
                res["orders"].append({"side": side, "qty": q, "resp": str(r)[:120]})
            left = broker_positions(cli)
            res["broker"] = "FLAT" if not left else "ОСТАЛИСЬ: %d" % len(left)
        except Exception as ex:
            res["broker"] = "ОШИБКА: %s" % str(ex)[:160]
    else:
        res["broker"] = "DRY — реальные заявки не отправлялись"
    e.journal("emergency", "АВАРИЙНАЯ ОСТАНОВКА", **res)
    return res

if __name__ == "__main__":
    if "disarm" in sys.argv: disarm(); print("kill-флаг снят")
    else: print(json.dumps(close_all("cli"), ensure_ascii=False, indent=2))
