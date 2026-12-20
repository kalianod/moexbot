"""
9_🗺️_Карта_сервера.py — «Карта сервера»: инвентарь проектов, сервисы, cron, зависимости, гигиена.
АДДИТИВНО: новый файл; существующие страницы, боты и сервисы не изменяются.
ТОЛЬКО ЧТЕНИЕ: читает inventory.json из ~/server-audit, ничего не пишет и не запускает.
"""
import glob
import json
import os
import re
import time
from collections import Counter

import pandas as pd
import streamlit as st

SERVER_AUDIT = os.path.expanduser("~/server-audit")
OWN_ROOTS = ["/home/kalian/moexbot", "/home/kalian/momentumbot", "/home/kalian/gridbot"]
SECRET_RX = re.compile(r"(?i)(api[_-]?key|api[_-]?secret|secret|token|password|passwd|pwd)\s*[:=]\s*([^\s,;'\"]{6,})")
LONG_RX = re.compile(r"\b[0-9a-fA-F]{32,}\b")
TG_RX = re.compile(r"\b\d{8,10}:[A-Za-z0-9_-]{30,}\b")
_CACHE = {}
_DSIZE = {}


def redact(s):
    """Маскируем возможные секреты в командах/подписях перед показом."""
    s = str(s or "")
    s = SECRET_RX.sub(lambda m: m.group(1) + "=" + m.group(2)[:2] + "***" + m.group(2)[-2:], s)
    s = TG_RX.sub("***tg-token***", s)
    s = LONG_RX.sub(lambda m: m.group(0)[:4] + "***" + m.group(0)[-4:], s)
    return s


def pick_inventory(root=SERVER_AUDIT):
    """Новейший inventory.json по mtime -> (path, mtime) или (None, 0)."""
    cands = glob.glob(os.path.join(root, "*", "inventory.json"))
    if not cands:
        return None, 0
    p = max(cands, key=os.path.getmtime)
    return p, os.path.getmtime(p)


def load_inventory(path):
    """Кэш по (path, mtime): не парсим мегабайты на каждый rerun Streamlit."""
    if not path or not os.path.isfile(path):
        return None
    key = (path, os.path.getmtime(path))
    if key not in _CACHE:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        _CACHE.clear()
        _CACHE[key] = data
    return _CACHE[key]


def is_own(p, own=OWN_ROOTS):
    return any(p == o or p.startswith(o + os.sep) for o in own)


def service_rows(d, own=OWN_ROOTS):
    rows = []
    for u in d.get("systemd", {}).get("services", []):
        ex = u.get("exec", "") or ""
        cwd = u.get("cwd", "") or ""
        if not any(o in ex or o in cwd for o in own):
            continue
        rows.append({"unit": u["unit"],
                     "состояние": (u.get("active", "") + "/" + u.get("sub", "")),
                     "enabled": u.get("enabled", ""),
                     "cwd": cwd.replace("/home/kalian", "~"),
                     "exec": redact(ex).replace("/home/kalian", "~")})
    return sorted(rows, key=lambda r: r["unit"])


def cron_rows(d, own=OWN_ROOTS):
    return [{"источник": c["source"], "строка": redact(c["line"]).replace("/home/kalian", "~")}
            for c in d.get("cron", []) if any(o in c["line"] for o in own)]


def project_rows(d):
    rows = []
    for k, pr in sorted(d.get("projects", {}).items()):
        if not is_own(k):
            continue
        roles = Counter(pr.get("roles", {}))
        rows.append({"проект": k.replace("/home/kalian/", ""),
                     "файлов": len(pr.get("files", [])),
                     "MB": round(pr.get("total_bytes", 0) / 1048576.0, 1),
                     "точек входа": len(pr.get("entrypoints", [])),
                     "бэкапов": len(pr.get("backups", [])),
                     "сирот": len(pr.get("orphans", [])),
                     "секретных": pr.get("secrets_files", 0),
                     "топ роли": ", ".join("%s=%d" % kv for kv in roles.most_common(5))})
    return rows


def entrypoint_rows(d, project):
    pr = d.get("projects", {}).get(project, {})
    return [{"файл": f["rel"], "роль": f["role"],
             "кто запускает": redact("; ".join(f.get("refs", [])))[:120] or "—",
             "назначение": redact(f.get("doc", ""))[:120]}
            for f in sorted(pr.get("entrypoints", []), key=lambda x: x["rel"])]


def hygiene(d):
    files = [f for f in d.get("files", []) if is_own(f["path"])]
    bk = [f for f in files if f.get("role") == "backup"]
    return {"files": files,
            "backups": bk,
            "orphans": [f for f in files if "orphan_candidate" in f.get("flags", [])],
            "syntax": [f for f in files if "syntax_error" in f.get("flags", [])],
            "secrets": [f for f in files if "secrets" in f.get("flags", [])],
            "dups": [f for f in files if "duplicate" in f.get("flags", [])],
            "backup_mb": round(sum(f["size"] for f in bk) / 1048576.0, 2)}


def dir_size(path):
    """Размер каталога (для архива/карантина), с кэшем по mtime."""
    if not os.path.isdir(path):
        return 0, 0
    key = (path, os.path.getmtime(path))
    if key in _DSIZE:
        return _DSIZE[key]
    n = b = 0
    for dp, _dn, fn in os.walk(path):
        for f in fn:
            try:
                st_ = os.lstat(os.path.join(dp, f))
            except OSError:
                continue
            n += 1
            b += st_.st_size
    _DSIZE[key] = (n, b)
    return n, b


def main():
    st.set_page_config(page_title="Карта сервера", page_icon="🗺️", layout="wide")
    st.title("🗺️ Карта сервера")
    st.caption("Только чтение. Источник — инвентарь сканера; секреты маскируются.")
    path, mt = pick_inventory()
    if not path:
        st.error("Инвентарь не найден в ~/server-audit/*/inventory.json")
        st.code("python3 ~/server-audit/audit_inventory.py --roots ~/moexbot ~/momentumbot ~/gridbot "
                "--out ~/server-audit/own-$(date +%F) --stale-days 60", language="bash")
        return
    d = load_inventory(path)
    if not d:
        st.error("Не удалось прочитать инвентарь: %s" % path)
        return
    age_h = (time.time() - mt) / 3600.0
    gen = d.get("system", {}).get("generated_at", "?")
    st.caption("Инвентарь: `%s` · сгенерирован %s · возраст %.1f ч" % (path.replace("/home/kalian", "~"), gen, age_h))
    if age_h > 24:
        st.warning("Данные старше суток — обновите скан (команда внизу страницы).")

    hy = hygiene(d)
    svc = service_rows(d)
    act = sum(1 for r in svc if r["состояние"].startswith("active"))
    c = st.columns(6)
    c[0].metric("Файлов (свои)", len(hy["files"]))
    c[1].metric("Сервисы active", "%d/%d" % (act, len(svc)))
    c[2].metric("Cron-задач", len(cron_rows(d)))
    c[3].metric("Бэкапы", "%d (%.1f MB)" % (len(hy["backups"]), hy["backup_mb"]))
    c[4].metric("Сироты-кандидаты", len(hy["orphans"]))
    c[5].metric("Синтакс-ошибки", len(hy["syntax"]))

    st.subheader("Сервисы systemd")
    st.dataframe(pd.DataFrame(svc))
    timers = d.get("systemd", {}).get("timers", [])
    if timers:
        with st.expander("Таймеры systemd (%d)" % len(timers)):
            st.code("\n".join(redact(t) for t in timers))

    st.subheader("Cron")
    st.dataframe(pd.DataFrame(cron_rows(d)))

    st.subheader("Проекты")
    prs = project_rows(d)
    st.dataframe(pd.DataFrame(prs))
    keys = [k for k in sorted(d.get("projects", {})) if is_own(k)]
    if keys:
        sel = st.selectbox("Точки входа проекта", keys, format_func=lambda x: x.replace("/home/kalian/", ""))
        st.dataframe(pd.DataFrame(entrypoint_rows(d, sel)))
        pr = d["projects"][sel]
        with st.expander("Ключевые модули (по числу импортов)"):
            st.dataframe(pd.DataFrame([{"файл": f["rel"], "импортов": f["in_degree"],
                                        "назначение": redact(f.get("doc", ""))[:120]}
                                       for f in pr.get("top_modules", []) if f.get("in_degree", 0) > 0]))
        with st.expander("Интеграции: домены и библиотеки"):
            st.write("Домены:", ", ".join(list(Counter(pr.get("domains", {})).keys())[:20]) or "—")
            st.write("Библиотеки:", ", ".join(list(Counter(pr.get("libs", {})).keys())[:25]) or "—")

    with st.expander("Зависимости между своими файлами"):
        e = [(a, b) for a, b in d.get("edges", []) if is_own(a) and is_own(b)]
        st.caption("рёбер: %d" % len(e))
        st.dataframe(pd.DataFrame([{"из": a.replace("/home/kalian/", ""), "в": b.replace("/home/kalian/", "")}
                                   for a, b in e[:400]]))

    st.subheader("Гигиена")
    st.dataframe(pd.DataFrame([{"файл": f["path"].replace("/home/kalian/", ""),
                                "MB": round(f["size"] / 1048576.0, 3), "возраст, дн": f["age_days"]}
                               for f in sorted(hy["backups"], key=lambda x: -x["size"])[:15]]))
    with st.expander("Сироты-кандидаты (разбор, НЕ удаление)"):
        st.dataframe(pd.DataFrame([{"файл": f["path"].replace("/home/kalian/", ""),
                                    "возраст, дн": f["age_days"], "tracked": f["tracked"]}
                                   for f in sorted(hy["orphans"], key=lambda x: -x["age_days"])]))
    if hy["syntax"]:
        st.error("Файлы с синтаксическими ошибками: %s" % ", ".join(
            f["path"].replace("/home/kalian/", "") for f in hy["syntax"]))
    st.info("Файлов с признаками секретов: %d. Значения — только локально в SECRETS_LOCAL.md, "
            "в чаты ИИ не отправлять." % len(hy["secrets"]))

    st.subheader("Архив и карантин")
    rows = []
    for name in ("_backups_archive", "_quarantine"):
        p = os.path.join(SERVER_AUDIT, name)
        n, b = dir_size(p)
        rows.append({"каталог": name, "файлов": n, "MB": round(b / 1048576.0, 1)})
    st.dataframe(pd.DataFrame(rows))
    st.code("python3 ~/server-audit/_backups_archive/restore_code_backups.py   # откат переноса бэкапов",
            language="bash")

    st.subheader("Обновить данные")
    st.code("python3 ~/server-audit/audit_inventory.py --roots ~/moexbot ~/momentumbot ~/gridbot "
            "--out ~/server-audit/own-$(date +%F) --stale-days 60", language="bash")


try:
    main()
except Exception as exc:          # страница не должна ронять дашборд
    st.error("Ошибка страницы «Карта сервера»: %s" % exc)
    st.exception(exc)
