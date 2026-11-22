#!/usr/bin/env python3
"""
VolumeAnalyzeNotifier.py - рассылка важных сигналов по почте.
Создан 2026-11-21. Существующие скрипты НЕ изменяет.
Запускается из VolumeAnalyzeDaemon.py после Compute/FutoiCompute/OtcPipeline.

Критерии отправки (согласовано с пользователем):
  A. Новые бумаги в сигналах (is_signal=1 на новой дате, не было на предыдущей)
  D. OTC-события по фьючерсам (otc_bars > 0 в volume_analyze_otc_signals)

Идемпотентно: state-таблица va_notify_state хранит последнюю отправленную дату.
При повторном прогоне демона (00:05 и 10:05) одно и то же письмо не шлётся дважды.
"""
import os, sqlite3, datetime as dt
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, 'futoi.db')
STATE = 'va_notify_state'


def init_schema(con):
    con.execute(f"""CREATE TABLE IF NOT EXISTS {STATE}(
        id INTEGER PRIMARY KEY CHECK (id = 1),
        last_sent_date TEXT,
        sent_at TEXT DEFAULT CURRENT_TIMESTAMP,
        signals_count INTEGER,
        otc_count INTEGER
    )""")
    con.commit()


def last_sent(con):
    r = con.execute(f"SELECT last_sent_date FROM {STATE} WHERE id=1").fetchone()
    return r[0] if r else None


def mark_sent(con, d, n_sig, n_otc):
    con.execute(f"""INSERT INTO {STATE}(id, last_sent_date, sent_at, signals_count, otc_count)
                    VALUES (1, ?, CURRENT_TIMESTAMP, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        last_sent_date=excluded.last_sent_date,
                        sent_at=CURRENT_TIMESTAMP,
                        signals_count=excluded.signals_count,
                        otc_count=excluded.otc_count""",
                (d, n_sig, n_otc))
    con.commit()


def gather(con):
    """Возвращает (last_date, prev_date, new_signals_df, otc_df)."""
    dates = [r[0] for r in con.execute(
        "SELECT DISTINCT tradedate FROM volume_analyze_signals "
        "ORDER BY tradedate DESC LIMIT 2").fetchall()]
    if len(dates) < 2:
        return None, None, pd.DataFrame(), pd.DataFrame()
    last_d, prev_d = dates[0], dates[1]

    # Новые сигналы: были is_signal=1 на last_d, но не были на prev_d
    new_sig = pd.read_sql_query(
        """SELECT a.secid, a.ratio, a.consecutive_high_volume_days AS streak,
                  a.avg_60d_abs_change_pct AS move_pct,
                  n.shortname
           FROM volume_analyze_signals a
           LEFT JOIN volume_analyze_names n ON n.secid = a.secid
           WHERE a.tradedate=? AND a.is_signal=1
             AND NOT EXISTS (
                 SELECT 1 FROM volume_analyze_signals b
                 WHERE b.secid=a.secid AND b.tradedate=? AND b.is_signal=1
             )
           ORDER BY a.ratio DESC""",
        con, params=(last_d, prev_d))

    # OTC-события: статус 'ok' и хотя бы один флаг
    otc = pd.read_sql_query(
        """SELECT secid, futures_ticker, otc_bars, otc_strict_bars,
                  CAST(otc_delta_oi AS INT) AS sum_doi,
                  otc_open_bars, otc_close_bars
           FROM volume_analyze_otc_signals
           WHERE tradedate=? AND status='ok' AND otc_bars > 0
           ORDER BY otc_bars DESC""",
        con, params=(last_d,))

    return last_d, prev_d, new_sig, otc


def build_email(last_d, prev_d, new_sig, otc):
    total = len(new_sig) + len(otc)
    subj = f"VolumeAnalyze {last_d}: маркеров объёма {len(new_sig)}, OTC {len(otc)}"
    lines = [
        f"Дата: {last_d} (сравнение с {prev_d})",
        f"Маркеров объёма: {len(new_sig)}, OTC-событий: {len(otc)}",
        "",
    ]
    if not new_sig.empty:
        lines.append("=== НОВЫЕ МАРКЕРЫ ОБЪЁМА ===")
        for _, r in new_sig.iterrows():
            nm = f" ({r['shortname']})" if r.get('shortname') else ""
            stype = f" ({r['signal_type']})" if r.get('signal_type') else ""
            lines.append(
                f"  {r['secid']}{nm}{stype}: ratio={r['ratio']:.2f} "
                f"streak={int(r['streak'])} move={r['move_pct']:.1f}%"
            )
        lines.append("")
    if not otc.empty:
        lines.append("=== OTC-СОБЫТИЯ ПО ФЬЮЧЕРСАМ (|dOI|>=50) ===")
        for _, r in otc.iterrows():
            op = int(r['otc_open_bars']); cl = int(r['otc_close_bars'])
            d = 'откр' if op > cl else ('закр' if cl > op else 'смеш')
            lines.append(
                f"  {r['secid']} / {r['futures_ticker']}: "
                f"{int(r['otc_bars'])} баров / {int(r['sum_doi'])} дой {d}"
                + (f" (strict {int(r['otc_strict_bars'])})"
                   if r['otc_strict_bars'] else ""))
        lines.append("")
    lines.append("")
    lines.append("⚠️ СТАТУС: МАРКЕР АНОМАЛИИ, НЕ СИГНАЛ НА ПОКУПКУ")
    lines.append("  • Бэктесты 2022-2026: преимущества для входа не найдено")
    lines.append("  • Ниже SMA50 аномалия предвещает слабость (значимо)")
    lines.append("  • Правила стоп/тейк/тайм-стоп не валидированы - сняты")
    lines.append("  • Решение о сделке - вручную: тренд, новости, контекст")
    lines.append("---")
    lines.append("Автоматическое сообщение MOEX Dashboard")
    return subj, "\n".join(lines)


def main():
    con = sqlite3.connect(DB)
    init_schema(con)

    last_sent_d = last_sent(con)
    last_d, prev_d, new_sig, otc = gather(con)

    if last_d is None:
        print("[SKIP] недостаточно дат в volume_analyze_signals")
        con.close()
        return

    if last_sent_d == last_d:
        print(f"[SKIP] уже отправляли за {last_d}")
        con.close()
        return

    total = len(new_sig) + len(otc)
    if total == 0:
        print(f"[SKIP] за {last_d} нет ни новых сигналов, ни OTC-событий")
        con.close()
        return

    subj, body = build_email(last_d, prev_d, new_sig, otc)
    print(f"[INFO] {last_d}: {len(new_sig)} сигналов, {len(otc)} OTC")
    print("---- тело письма ----")
    print(body)
    print("---- конец ----")

    from notify_otc_email import send_email
    ok = send_email(subj, body)
    if ok:
        mark_sent(con, last_d, len(new_sig), len(otc))
        print(f"[OK] письмо отправлено, state обновлён на {last_d}")
    else:
        print("[ERR] отправка не удалась, state НЕ обновлён — попробуем в следующий прогон")
    con.close()


if __name__ == '__main__':
    main()
