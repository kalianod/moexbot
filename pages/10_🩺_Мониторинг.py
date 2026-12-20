"""
10_🩺_Мониторинг.py — «Мониторинг»: живость сервисов, cron, дашбордов, диска.
АДДИТИВНО: новый файл; читает ТОЛЬКО ~/server-audit/monitor.db в режиме read-only.
Боевые БД, боты и сервисы не изменяются.
"""
import os
import sqlite3
import time

import pandas as pd
import streamlit as st

MON_DB = os.path.expanduser("~/server-audit/monitor.db")
OKMAP = {1: "OK", 0: "BAD", -1: "?"}


def ro(db=MON_DB):
    """Read-only подключение: гарантированно не пишем в базу."""
    return sqlite3.connect("file:%s?mode=ro" % db, uri=True)


def agent_age(db=MON_DB):
    if not os.path.isfile(db):
        return None, None
    c = ro(db)
    m = dict(c.execute("SELECT key,value FROM meta"))
    c.close()
    ts = int(m.get("last_run_ts", "0") or 0)
    return (int(time.time()) - ts if ts else None), m.get("last_run_mode")


def latest(db=MON_DB):
    c = ro(db)
    q = ("SELECT s.check_id, k.kind, s.ok, s.value, s.detail, s.ts FROM samples s "
         "JOIN (SELECT check_id, MAX(ts) mt FROM samples GROUP BY check_id) x "
         "ON s.check_id=x.check_id AND s.ts=x.mt LEFT JOIN checks k ON k.id=s.check_id "
         "ORDER BY s.ok, s.check_id")
    rows = [{"проверка": r[0], "тип": r[1] or "", "статус": OKMAP.get(r[2], str(r[2])),
             "значение": r[3], "детали": r[4], "обновлено": time.strftime("%H:%M:%S", time.localtime(r[5]))}
            for r in c.execute(q)]
    c.close()
    return rows


def incidents(db=MON_DB, only_open=True):
    c = ro(db)
    q = "SELECT check_id, opened_ts, closed_ts, state, detail FROM incidents"
    if only_open:
        q += " WHERE state='open'"
    q += " ORDER BY opened_ts DESC LIMIT 100"
    rows = [{"проверка": r[0], "открыт": time.strftime("%m-%d %H:%M", time.localtime(r[1])),
             "закрыт": time.strftime("%m-%d %H:%M", time.localtime(r[2])) if r[2] else "—",
             "состояние": r[3], "детали": r[4]} for r in c.execute(q)]
    c.close()
    return rows


def alerts(db=MON_DB, limit=25):
    c = ro(db)
    rows = [{"время": time.strftime("%m-%d %H:%M", time.localtime(r[0])), "проверка": r[1],
             "тип": r[2], "отправлено": "да" if r[3] == 1 else "НЕТ", "ошибка": r[4] or ""}
            for r in c.execute("SELECT ts,check_id,kind,ok,error FROM alerts_sent ORDER BY ts DESC LIMIT ?", (limit,))]
    c.close()
    return rows


def series(db=MON_DB, check_id="disk:root", hours=24):
    c = ro(db)
    cut = int(time.time()) - hours * 3600
    rows = [(r[0], r[1]) for r in c.execute(
        "SELECT ts,value FROM samples WHERE check_id=? AND ts>=? ORDER BY ts", (check_id, cut))]
    c.close()
    if not rows:
        return None
    # [FIX] Altair трактует ':' в имени колонки как разделитель типа (field:type),
    # из-за чего "disk:root" ломал график. Убираем двоеточия из имени колонки.
    label = check_id.replace(":", "_")
    df = pd.DataFrame(rows, columns=["ts", label])
    df["ts"] = pd.to_datetime(df["ts"], unit="s")
    return df.set_index("ts")


def main():
    st.set_page_config(page_title="Мониторинг", page_icon="🩺", layout="wide")
    st.title("🩺 Мониторинг сервера")
    st.caption("Источник: monitor.db (read-only). Агент: monitor-agent.timer, проход раз в 60 с.")
    if not os.path.isfile(MON_DB):
        st.error("monitor.db не найдена. Запустите: ~/moexbot/venv/bin/python ~/server-audit/monitor.py --init --dry-run")
        return
    age, mode = agent_age()
    rows = latest()
    bad = sum(1 for r in rows if r["статус"] == "BAD")
    unk = sum(1 for r in rows if r["статус"] == "?")
    op = incidents()
    c = st.columns(5)
    c[0].metric("Проверок", len(rows))
    c[1].metric("Проблем", bad)
    c[2].metric("Неизвестно", unk)
    c[3].metric("Открытых инцидентов", len(op))
    c[4].metric("Агент, сек назад", age if age is not None else "—")
    if age is None or age > 180:
        st.warning("Агент давно не отчитывался (%s сек, режим %s) — проверьте monitor-agent.timer" % (age, mode))
    if bad:
        st.error("Есть проблемы: %s" % ", ".join(r["проверка"] for r in rows if r["статус"] == "BAD"))
    st.subheader("Текущее состояние")
    st.dataframe(pd.DataFrame(rows))
    st.subheader("Инциденты")
    st.dataframe(pd.DataFrame(op) if op else pd.DataFrame([{"info": "открытых инцидентов нет"}]))
    with st.expander("История инцидентов"):
        st.dataframe(pd.DataFrame(incidents(only_open=False)))
    with st.expander("Отправленные оповещения"):
        st.dataframe(pd.DataFrame(alerts()))
    st.subheader("Метрики за 24 часа")
    for cid, title in (("disk:root", "Диск, % занято"), ("metric:mem_used_pct", "RAM, %"), ("metric:load1", "load1")):
        df = series(check_id=cid)
        if df is not None:
            st.caption(title)
            st.line_chart(df)
    st.caption("Пороги: сервисы — сразу при падении; refresh_signals 15 мин; trubin 30 мин; "
               "crypto_alert 150 мин; плановые cron — grace 15 мин; диск 95%.")


try:
    main()
except Exception as exc:
    st.error("Ошибка страницы «Мониторинг»: %s" % exc)
    st.exception(exc)
