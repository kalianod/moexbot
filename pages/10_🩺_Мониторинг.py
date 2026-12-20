"""
10_🩺_Мониторинг.py — «Мониторинг»: состояние сервера с первого взгляда.
АДДИТИВНО: читает ТОЛЬКО ~/server-audit/monitor.db (mode=ro). Ничего не пишет и не запускает.
Подробности и пояснения — под спойлерами, чтобы не перегружать первый экран.
"""
import os
import sqlite3
import time

import pandas as pd
import streamlit as st

MON_DB = os.path.expanduser("~/server-audit/monitor.db")
OKMAP = {1: "OK", 0: "BAD", -1: "?"}

LABELS = {
    "svc:futoi-collector": "FUTOI: сборщик данных",
    "svc:futoi-yur-compute": "FUTOI: расчёт YUR",
    "svc:futoi-chase-alert": "FUTOI: набор счетов (письма)",
    "svc:futoi-telegram": "FUTOI: Telegram-бот",
    "svc:futoi-dashboard": "Дашборд FUTOI (:8502)",
    "svc:gridbot-dashboard": "Дашборд Gridbot (:8501)",
    "svc:gridbot": "Grid-бот Bybit (ETH)",
    "svc:hedgebot": "Хедж-бот MOEX",
    "svc:moexmomentumbot-sectors": "Momentum: секторы MOEX",
    "svc:momentumbot-crypto": "Momentum: крипта Bybit",
    "svc:volume-analyze": "VolumeAnalyze (TQBR)",
    "timer:gridbot-alerts": "Оповещения Gridbot (таймер, 5 мин)",
    "cron:refresh_signals": "Обновление сигналов (cron, 5 мин)",
    "cron:trubin_refresh": "Страница Trubin (cron, 10 мин)",
    "cron:trubin_refresh_h7": "Trubin SiH7/CRH7 (cron, 10 мин)",
    "cron:crypto_alert": "Крипто-алерты (cron, 2 ч)",
    "cron:sectors_notify": "Секторы: дайджест (Пн–Пт 6:50 и 15:45)",
    "cron:sectors_alert": "Секторы: алерты (Пн–Пт, 5 раз в день)",
    "cron:crypto_notify": "Крипто-дайджест (8:45 и 16:45)",
    "http:futoi-dashboard": "Дашборд FUTOI отвечает",
    "http:gridbot-dashboard": "Дашборд Gridbot отвечает",
    "disk:root": "Место на диске",
    "metric:mem_used_pct": "Память (RAM)",
    "metric:load1": "Нагрузка CPU (load1)",
}
GROUP_ORDER = ["Боты и сервисы", "Дашборды", "Расписание", "Диск", "Ресурсы"]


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
    # Altair трактует ':' в имени колонки как разделитель типа (field:type) — убираем.
    label = check_id.replace(":", "_")
    df = pd.DataFrame(rows, columns=["ts", label])
    df["ts"] = pd.to_datetime(df["ts"], unit="s")
    return df.set_index("ts")


def group_of(cid):
    if cid.startswith("svc:"):
        return "Боты и сервисы"
    if cid.startswith("http:"):
        return "Дашборды"
    if cid.startswith(("cron:", "timer:")):
        return "Расписание"
    if cid.startswith("disk:"):
        return "Диск"
    return "Ресурсы"


def group_summary(rows):
    g = {}
    for r in rows:
        d = g.setdefault(group_of(r["проверка"]), {"всего": 0, "ok": 0, "bad": 0, "unk": 0})
        d["всего"] += 1
        if r["статус"] == "OK":
            d["ok"] += 1
        elif r["статус"] == "BAD":
            d["bad"] += 1
        else:
            d["unk"] += 1
    out = []
    for k in GROUP_ORDER:
        if k in g:
            d = g[k]
            d["группа"] = k
            d["иконка"] = "🔴" if d["bad"] else ("🟡" if d["unk"] else "🟢")
            out.append(d)
    return out


def pretty(rows):
    return [{"что": LABELS.get(r["проверка"], r["проверка"]), "статус": r["статус"],
             "детали": r["детали"], "обновлено": r["обновлено"]} for r in rows]


HELP = """
### Что это за страница
Агент `monitor-agent` раз в **60 секунд** опрашивает сервер и пишет результат в `monitor.db`.
Страница только **читает** эту базу — она ничего не запускает и не меняет.

### Как читать светофор
- 🟢 — всё в порядке, делать ничего не нужно.
- 🟡 — **нет данных** для проверки (например, не найден лог задачи). Это не авария, но проверить стоит.
- 🔴 — **проблема**: сервис упал, задача давно не отработала, дашборд не отвечает или диск заполнен.

### Что означает каждая плитка
| Плитка | Что внутри |
|---|---|
| **Боты и сервисы** | 11 постоянных процессов systemd. Красное = процесс не в состоянии `active`. |
| **Дашборды** | Отвечают ли веб-дашборды на портах 8501 и 8502 (HTTP 200). |
| **Расписание** | 7 задач cron + 1 таймер. Проверяется, отработали ли они вовремя. |
| **Диск** | Заполненность раздела `/` в процентах, как в команде `df`. |
| **Ресурсы** | Память и нагрузка CPU. **Только наблюдение**, писем по ним не шлём. |

### Когда срабатывает тревога
| Проверка | Порог |
|---|---|
| Любой из 11 сервисов | сразу, как только перестал быть `active` |
| Дашборды (HTTP) | сразу, если ответ не 200 |
| Обновление сигналов (cron 5 мин) | молчит **15 минут** |
| Страницы Trubin (cron 10 мин) | молчит **30 минут** |
| Крипто-алерты (cron 2 ч) | молчит **150 минут** |
| Дайджесты по расписанию | не отработали в плановое время + **15 минут** запаса |
| Оповещения Gridbot (таймер 5 мин) | не срабатывал **15 минут** |
| Диск | занято **95% и больше** |

Выходные учтены: задачи «Пн–Пт» в субботу и воскресенье не считаются просроченными.

### Важное ограничение
Для задач cron живость определяется по **времени изменения их лог-файла**.
Если задача отработала, но ничего не напечатала, время не изменится — возможна ложная тревога.
Если увидите такое, скажите: добавим явный сигнал от самой задачи.

### Что делать, если загорелось красное
1. Раскройте **«Подробно: сервисы»** или **«Подробно: расписание»** — там видно, что именно и почему.
2. Посмотрите журнал сервиса: `journalctl -u имя_сервиса -n 50 --no-pager`
3. Для задач cron лог лежит в `~/moexbot/logs/` или `~/momentumbot/logs/`.
4. Перезапуск сервиса: `sudo systemctl restart имя_сервиса` (осторожно: это боевые боты).
5. Письмо о проблеме уходит на `EMAIL_TO` из `.env`. Повтор — не чаще раза в час.
   Когда всё восстановится, придёт письмо «восстановлено».

### Сколько хранятся данные
Замеры — **30 дней**, потом старые автоматически удаляются. Инциденты и журнал писем хранятся полностью.

### Где что лежит
- Агент: `~/server-audit/monitor.py`, база: `~/server-audit/monitor.db`
- Таймер: `monitor-agent.timer` (раз в 60 с), сервис: `monitor-agent.service`
- Отключить оповещения: `sudo systemctl disable --now monitor-agent.timer`
"""


def main():
    st.set_page_config(page_title="Мониторинг", page_icon="🩺", layout="wide")
    st.title("🩺 Мониторинг")
    if not os.path.isfile(MON_DB):
        st.error("База мониторинга не найдена. Запустите: "
                 "~/moexbot/venv/bin/python ~/server-audit/monitor.py --init --dry-run")
        return
    age, mode = agent_age()
    rows = latest()
    groups = group_summary(rows)
    bad = [r for r in rows if r["статус"] == "BAD"]
    unk = [r for r in rows if r["статус"] == "?"]
    stale = age is None or age > 180

    # --- Первый экран: одна понятная строка ---
    if stale:
        st.warning("⚠️ Агент давно не отчитывался (%s сек). Данные могут быть устаревшими — "
                   "проверьте `monitor-agent.timer`." % age)
    if bad:
        st.error("🔴 **Проблема (%d):** %s" % (len(bad), ", ".join(LABELS.get(r["проверка"], r["проверка"]) for r in bad)))
    elif unk:
        st.warning("🟡 Всё работает, но по %d проверкам нет данных — подробности ниже." % len(unk))
    elif not stale:
        st.success("🟢 **Всё работает.** Проверок: %d, проблем нет." % len(rows))

    # --- Пять плиток вместо 24 строк ---
    cols = st.columns(len(groups) or 1)
    for col, g in zip(cols, groups):
        if g["группа"] == "Диск":
            val = next((r["значение"] for r in rows if r["проверка"] == "disk:root"), None)
            col.metric("%s Диск" % g["иконка"], ("%.0f%%" % val) if val is not None else "—")
        elif g["группа"] == "Ресурсы":
            mem = next((r["значение"] for r in rows if r["проверка"] == "metric:mem_used_pct"), None)
            col.metric("📊 RAM", ("%.0f%%" % mem) if mem is not None else "—")
        else:
            col.metric("%s %s" % (g["иконка"], g["группа"]), "%d/%d" % (g["ok"], g["всего"]))
    st.caption("Обновлено агентом %s сек назад · режим %s · автообновление раз в 60 с"
               % (age if age is not None else "—", mode))
    st.button("🔄 Обновить сейчас")

    # --- Подробности под спойлерами ---
    with st.expander("🔧 Подробно: сервисы и дашборды"):
        st.dataframe(pd.DataFrame(pretty([r for r in rows if group_of(r["проверка"]) in ("Боты и сервисы", "Дашборды")])))
    with st.expander("⏱ Подробно: расписание (cron и таймер)"):
        st.dataframe(pd.DataFrame(pretty([r for r in rows if group_of(r["проверка"]) == "Расписание"])))
    with st.expander("📈 Ресурсы и графики за 24 часа"):
        st.dataframe(pd.DataFrame(pretty([r for r in rows if group_of(r["проверка"]) in ("Диск", "Ресурсы")])))
        for cid, title in (("disk:root", "Диск, % занято"), ("metric:mem_used_pct", "RAM, %"), ("metric:load1", "load1")):
            df = series(check_id=cid)
            if df is not None:
                st.caption(title)
                st.line_chart(df)
    op = incidents()
    with st.expander("🚨 Инциденты (%d открытых)" % len(op)):
        st.dataframe(pd.DataFrame(op) if op else pd.DataFrame([{"info": "открытых инцидентов нет"}]))
        st.caption("История")
        st.dataframe(pd.DataFrame(incidents(only_open=False)))
    with st.expander("✉️ Отправленные письма"):
        st.dataframe(pd.DataFrame(alerts()))

    # --- Пояснения внизу, под спойлером ---
    with st.expander("❓ Как понимать эти данные (прочитайте один раз)"):
        st.markdown(HELP)


try:
    main()
except Exception as exc:
    st.error("Ошибка страницы «Мониторинг»: %s" % exc)
    st.exception(exc)
