# -*- coding: utf-8 -*-
"""
streak_fetch_echelons_v1.py
Загружает LISTLEVEL бумаг TQBR из MOEX ISS и сверяет с ticker_meta.

Скрипт создаёт новые файлы с префиксом streak_.
Он не изменяет futoi.db и backtest_2026.db.
"""

import json
import sqlite3
import ssl
import sys
import urllib.request
from pathlib import Path

import pandas as pd

ISS_URL = (
    "https://iss.moex.com/iss/engines/stock/markets/shares/"
    "boards/TQBR/securities.json"
    "?iss.meta=off&iss.only=securities,securities.columns&start={start}"
)

ECHelons_CSV = Path("streak_moex_echelons_v1.csv")
AUDIT_TXT = Path("streak_echelon_audit_v1.txt")
META_DB = Path("backtest_2026.db")

# В вашем секторном боте использовались эшелоны 1-2.
# Для сверки выводим оба варианта, но не меняем настройки бота.
BOT_ALLOWED_LEVELS = {1, 2}


def log(message: str) -> None:
    print(message)
    with AUDIT_TXT.open("a", encoding="utf-8") as f:
        f.write(message + "\n")


def create_unverified_context():
    """
    Создаёт SSL-контекст без проверки сертификата.
    Используется только потому, что в вашей среде ISS недоступен
    из-за самоподписанного сертификата в цепочке.
    """
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context


def fetch_iss_securities_legacy() -> pd.DataFrame:
    """Загружает все страницы справочника бумаг TQBR."""
    context = create_unverified_context()
    all_rows = []
    start = 0
    page_size = 100

    while True:
        url = ISS_URL.format(start=start)
        log(f"Загружаю страницу ISS: start={start}")

        with urllib.request.urlopen(url, context=context, timeout=30) as response:
            payload = json.loads(response.read().decode("utf-8"))

        securities = payload.get("securities", {}).get("data", [])
        columns = payload.get("securities", {}).get("columns", [])

        if not securities:
            break

        if not columns:
            raise ValueError("ISS не вернул список колонок securities.columns")

        frame = pd.DataFrame(securities, columns=columns)

        # ИСПРАВЛЕНИЕ: ISS может возвращать инструменты разных торговых режимов.
        # Оставляем только бумаги доски TQBR — основного режима Т+ акций и ДР.
        if "BOARDID" not in frame.columns:
            raise ValueError(
                "В ответе ISS нет колонки BOARDID; невозможно отфильтровать TQBR."
            )

        tqbr_frame = frame[frame["BOARDID"] == "TQBR"].copy()
        all_rows.append(tqbr_frame)

        log(
            f"Страница start={start}: получено {len(frame)} строк, "
            f"после фильтра TQBR — {len(tqbr_frame)}"
        )

        if len(securities) < page_size:
            break

        start += page_size

    if not all_rows:
        raise ValueError("ISS не вернул ни одной строки")

    return pd.concat(all_rows, ignore_index=True)


def fetch_iss_securities() -> pd.DataFrame:
    """
    ИСПРАВЛЕНИЕ: один запрос вместо постраничного цикла.
    Проверено на живом ISS: блок securities доски TQBR отдаёт 512 строк
    и при start=0, и при start=17300 — наборы идентичны.
    Пагинации здесь нет, поэтому условие len < page_size не срабатывало никогда.
    """
    context = create_unverified_context()
    url = ISS_URL.format(start=0)
    log("Загружаю справочник TQBR одним запросом: ISS не пагинирует блок securities")

    with urllib.request.urlopen(url, context=context, timeout=60) as response:
        payload = json.loads(response.read().decode("utf-8"))

    securities = payload.get("securities", {}).get("data", [])
    columns = payload.get("securities", {}).get("columns", [])

    if not securities:
        raise ValueError("ISS не вернул ни одной строки")
    if not columns:
        raise ValueError("ISS не вернул список колонок securities.columns")

    frame = pd.DataFrame(securities, columns=columns)
    log(f"Получено строк одним запросом: {len(frame)}")
    return frame


def main() -> int:
    AUDIT_TXT.write_text("", encoding="utf-8")

    log("Загружаю справочник эшелонов MOEX ISS для доски TQBR")

    iss = fetch_iss_securities()
    log(f"Получено строк из ISS: {len(iss)}")

    required_columns = {"SECID", "LISTLEVEL"}
    if not required_columns.issubset(iss.columns):
        log(f"ОШИБКА: в ISS нет обязательных колонок: {required_columns}")
        log(f"Доступные колонки: {list(iss.columns)}")
        return 1

    # ИСПРАВЛЕНИЕ: на TQBR кроме акций торгуются БПИФ и облигации.
    # Сохраняем SECTYPE/INSTRID, чтобы отделить акции от фондов.
    keep = [c for c in ["SECID", "LISTLEVEL", "SECTYPE", "INSTRID",
                        "SHORTNAME", "STATUS", "PREVDATE"] if c in iss.columns]
    iss = iss[keep].copy()
    iss = iss.rename(columns={"SECID": "symbol", "LISTLEVEL": "iss_listlevel"})
    # Флаг акции: SECTYPE 1 — обыкновенная, 2 — привилегированная.
    iss["is_share"] = (
        iss["SECTYPE"].astype(str).isin(["1", "2"])
        if "SECTYPE" in iss.columns else False
    )
    iss["iss_listlevel"] = pd.to_numeric(iss["iss_listlevel"], errors="coerce")

    # Убираем возможные дубликаты: оставляем последнюю строку ISS.
    iss = iss.drop_duplicates(subset="symbol", keep="last")

    iss.to_csv(ECHelons_CSV, index=False, encoding="utf-8-sig")
    log(f"Сохранено: {ECHelons_CSV.resolve()}")

    if not META_DB.exists():
        log(f"ОШИБКА: база не найдена: {META_DB.resolve()}")
        return 1

    con = sqlite3.connect(META_DB)
    try:
        meta = pd.read_sql_query(
            "SELECT symbol, listlevel FROM ticker_meta",
            con,
        )
    finally:
        con.close()

    log(f"Строк в ticker_meta: {len(meta)}")

    merged = meta.merge(
        iss,
        on="symbol",
        how="outer",
        indicator=True,
    )

    merged["iss_listlevel"] = pd.to_numeric(
        merged["iss_listlevel"], errors="coerce"
    )
    merged["listlevel"] = pd.to_numeric(
        merged["listlevel"], errors="coerce"
    )

    merged["level_match"] = (
        merged["iss_listlevel"] == merged["listlevel"]
    )

    only_local = merged[merged["_merge"] == "left_only"]
    only_iss = merged[merged["_merge"] == "right_only"]
    mismatch = merged[
        (merged["_merge"] == "both")
        & ~merged["level_match"]
    ]

    log(f"Только в ticker_meta: {len(only_local)}")
    log(f"Только в ISS: {len(only_iss)}")
    log(f"Расхождений listlevel: {len(mismatch)}")

    log("\n=== Первый эшелон по ISS: LISTLEVEL = 1 ===")
    first_level = iss[iss["iss_listlevel"] == 1].sort_values("symbol")
    log(f"Инструментов с LISTLEVEL=1 (включая фонды и облигации): {len(first_level)}")
    log(", ".join(first_level["symbol"].tolist()))

    # ИСПРАВЛЕНИЕ: отдельно только акции — фонды денежного рынка
    # дают механические серии роста и загрязнили бы event study.
    if "is_share" in first_level.columns:
        shares_l1 = first_level[first_level["is_share"]]
        log(f"\n=== Только АКЦИИ 1-го эшелона (SECTYPE 1/2): {len(shares_l1)} ===")
        log(", ".join(shares_l1["symbol"].tolist()))

    log("\n=== Торговый фильтр бота: LISTLEVEL = 1 или 2 ===")
    bot_universe = iss[iss["iss_listlevel"].isin(BOT_ALLOWED_LEVELS)]
    log(f"Бумаг в фильтре 1-2 эшелона: {len(bot_universe)}")

    log("\n=== Расхождения ISS и ticker_meta ===")
    if mismatch.empty:
        log("Расхождений нет.")
    else:
        log(
            mismatch[
                ["symbol", "listlevel", "iss_listlevel", "level_match"]
            ]
            .to_string(index=False)
        )

    log("\n=== Тикеры только в ISS ===")
    if only_iss.empty:
        log("Таких тикеров нет.")
    else:
        log(", ".join(only_iss["symbol"].tolist()))

    log("\n=== Тикеры только в ticker_meta ===")
    if only_local.empty:
        log("Таких тикеров нет.")
    else:
        log(", ".join(only_local["symbol"].tolist()))

    log("Готово. Базы данных не изменялись.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
