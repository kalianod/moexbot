"""fizikbot_crh7.py — супервизор: не падает, восстанавливает состояние, backoff."""
import sys, time, traceback
import fizikbot_config as C, fizikbot_engine as G, fizikbot_net as N

def main(once=False):
    G.setup_log(); log = G.log
    log.info("=== FizikBot CRH7 | режим %s | контракт %s ===", "DRY" if C.SAFE_MODE else "LIVE", C.SYMBOL)
    eng = None; fails = 0
    while True:
        try:
            if eng is None:
                eng = G.Engine()
                eng.journal("start", "Процесс запущен, состояние восстановлено",
                            position=bool(eng.st.get("position")), trades=eng.st.get("trades", 0))
            eng.step(); fails = 0
        except KeyboardInterrupt:
            log.info("Остановлено оператором"); break
        except Exception as ex:
            fails += 1
            N.note_fail("%s: %s" % (type(ex).__name__, ex))
            log.error("Сбой цикла #%d: %s", fails, ex)
            log.debug(traceback.format_exc())
            try:
                if eng: eng.journal("error", str(ex)[:200], fails=fails)
            except Exception: pass
            if once: raise
            time.sleep(min(300, 5 * fails)); eng = None; continue
        if once:
            print("STEP_OK | позиция:", bool(eng.st.get("position")),
                  "| бар:", eng.st.get("last_bar"), "| цена:", eng.st.get("last_price"))
            break
        time.sleep(C.CYCLE_SLEEP_SEC)

if __name__ == "__main__":
    main(once="--once" in sys.argv)
