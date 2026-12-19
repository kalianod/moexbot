#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""[NEW] Периодическое обновление слоя Трубина и пересборка trubin_app_page.html.
Аддитивно: существующие скрипты не изменяются, только вызываются.
Идемпотентно: недостающие дни ДОсчитываются; уже посчитанные прошлые дни не трогаются
(в compute_* обычный INSERT — повтор создал бы дубли). Текущие сутки пересчитываются
точечно: строки ТОЛЬКО за сегодня удаляются и считаются заново, чтобы бары дня росли."""
import argparse
import datetime as dt
import json  # [ADD] состояние прошлого прогона
import sqlite3
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DB = ROOT / 'futoi.db'
HTML = ROOT / 'trubin_app_page.html'
PY = sys.executable
LOCK = ROOT / '.trubin_refresh.lock'
STATE = ROOT / '.trubin_refresh_state.json'  # [ADD] максимум свечей прошлого прогона
SYMBOLS = ('SiZ6', 'CRZ6')

ap = argparse.ArgumentParser()
ap.add_argument('--window', type=int, default=7, help='сколько последних дней проверять')
ap.add_argument('--symbols', nargs='+', default=None)
ap.add_argument('--dry-run', action='store_true')
ap.add_argument('--no-today', action='store_true', help='не пересчитывать текущие сутки')
ap.add_argument('--force-html', action='store_true', help='пересобрать HTML даже без новых данных')
ap.add_argument('--full-html', action='store_true', help='пересобрать полный trubin_app_page.html (запасной вариант)')
A = ap.parse_args()
if A.symbols:
    SYMBOLS = tuple(A.symbols)
PH = ','.join('?' * len(SYMBOLS))
_TAG = ('_' + '_'.join(SYMBOLS)) if A.symbols else ''
LOCK = ROOT / ('.trubin_refresh' + _TAG + '.lock')
STATE = ROOT / ('.trubin_refresh_state' + _TAG + '.json')


def log(m):
    print(f'[{dt.datetime.now():%Y-%m-%d %H:%M:%S}] {m}', flush=True)


def con_ro():
    return sqlite3.connect(f'file:{DB}?mode=ro', uri=True)


def candle_days(since):
    c = con_ro().cursor()
    q = ("SELECT DISTINCT substr(begin,1,10) d FROM candles_cache "
         f"WHERE period='5min' AND symbol IN ({PH}) AND substr(begin,1,10)>=? ORDER BY d")
    return [r[0] for r in c.execute(q, (*SYMBOLS, since))]


def have_days(table, col, since):
    c = con_ro().cursor()
    expr = f"substr({col},1,10)" if col != 'tradedate' else 'tradedate'
    q = f"SELECT DISTINCT {expr} d FROM {table} WHERE symbol IN ({PH}) AND {expr}>=?"
    return {r[0] for r in c.execute(q, (*SYMBOLS, since))}


def run(script, day):
    cmd = [PY, str(ROOT / script), '--from', day, '--to', day, '--symbols', *SYMBOLS]
    r = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True, timeout=900)
    tail = (r.stdout or '').strip().splitlines()
    log(f'  {script} {day}: rc={r.returncode} {tail[-1] if tail else ""}')
    if r.returncode != 0:
        log('  STDERR: ' + (r.stderr or '')[-500:])
    return r.returncode == 0


def purge_today(day):
    """Точечное удаление строк ТОЛЬКО за текущие сутки во всех trubin_* с датой."""
    con = sqlite3.connect(DB)
    cur = con.cursor()
    total = 0
    tables = [r[0] for r in cur.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'trubin_%'")]
    for t in tables:
        cols = [r[1] for r in cur.execute(f'PRAGMA table_info({t})')]
        if 'symbol' not in cols:
            continue
        if 'tradedate' in cols:
            n = cur.execute(f"DELETE FROM {t} WHERE symbol IN ({PH}) AND tradedate=?",
                            (*SYMBOLS, day)).rowcount
        elif 'bar_ts' in cols:
            n = cur.execute(f"DELETE FROM {t} WHERE symbol IN ({PH}) AND substr(bar_ts,1,10)=?",
                            (*SYMBOLS, day)).rowcount
        else:
            continue
        if n and n > 0:
            log(f'  purge {t}: удалено строк за {day}: {n}')
            total += n
    con.commit()
    con.close()
    return total


def rebuild_html():
    r = subprocess.run([PY, str(ROOT / 'plot_app_page.py')], cwd=str(ROOT),
                       capture_output=True, text=True, timeout=1800)
    log(f'  plot_app_page.py: rc={r.returncode} {(r.stdout or "").strip()[-200:]}')
    if r.returncode != 0:
        log('  STDERR: ' + (r.stderr or '')[-500:])
    return r.returncode == 0


def main():
    if LOCK.exists():
        log('другой прогон уже идёт (lock) — выход')
        return 0
    today = dt.date.today().isoformat()
    since = (dt.date.today() - dt.timedelta(days=A.window)).isoformat()
    days = candle_days(since)
    have_b = have_days('trubin_bars', 'bar_ts', since)
    have_d = have_days('trubin_daily', 'tradedate', since)
    miss_b = [d for d in days if d not in have_b]
    miss_d = [d for d in days if d not in have_d]
    # [FIX] текущие сутки пересчитываем ТОЛЬКО при появлении нового бара:
    # иначе каждые 10 минут удаляли/пересоздавали ~1400 строк и пересобирали HTML впустую
    redo_today = False
    cx_today = None
    if (not A.no_today) and (today in days):
        c = con_ro().cursor()
        cx = c.execute("SELECT MAX(begin) FROM candles_cache WHERE period='5min' "
                       f"AND symbol IN ({PH}) AND substr(begin,1,10)=?", (*SYMBOLS, today)).fetchone()[0]
        bx = c.execute(f"SELECT MAX(bar_ts) FROM trubin_bars WHERE symbol IN ({PH}) "
                       "AND substr(bar_ts,1,10)=?", (*SYMBOLS, today)).fetchone()[0]
        # [FIX] бары системно отстают от свечей, поэтому сравниваем не cx>bx,
        # а сдвиг входа с прошлого прогона (иначе пересчёт вечный)
        prev = {}
        if STATE.exists():
            try:
                prev = json.loads(STATE.read_text(encoding='utf-8'))
            except Exception:
                prev = {}
        cx_today = cx
        redo_today = (cx is not None) and (cx != prev.get('candles_max'))
        log(f'свечи до {cx} | bars до {bx} | прошлый прогон видел {prev.get("candles_max")}')
    log(f'окно {since}…{today} | дней со свечами: {len(days)}')
    log(f'не хватает trubin_bars: {miss_b}')
    log(f'не хватает trubin_daily: {miss_d}')
    log(f'пересчёт текущих суток {today}: {"да" if redo_today else "нет"}')
    if A.dry_run:
        log('DRY-RUN: запись и пересборка не выполнялись')
        return 0
    LOCK.write_text(str(dt.datetime.now()))
    changed = False
    try:
        if redo_today:
            purge_today(today)
            changed = True
        for d in sorted(set(miss_b) | ({today} if redo_today else set())):
            changed |= run('compute_trubin_signals.py', d)
        for d in sorted(set(miss_d) | ({today} if redo_today else set())):
            changed |= run('compute_trubin_daily.py', d)
        # [FIX] убрано сравнение серверного времени сборки с биржевым временем свечи
        # (разные шкалы → условие всегда истинно и форсировало холостую пересборку)
        # [FIX] полный HTML — запасной вариант: окна страница строит сама
        need_html = A.full_html or A.force_html or (not HTML.exists())
        if need_html:
            rebuild_html()
        else:
            log('HTML актуален — пересборка не нужна')
    finally:
        LOCK.unlink(missing_ok=True)
    c = con_ro().cursor()
    for s in SYMBOLS:
        log(f'ИТОГ {s}: bars=' + str(c.execute("SELECT MAX(bar_ts) FROM trubin_bars WHERE symbol=?", (s,)).fetchone()[0])
            + ' | daily=' + str(c.execute("SELECT MAX(tradedate) FROM trubin_daily WHERE symbol=?", (s,)).fetchone()[0]))
    if HTML.exists():
        log('HTML: ' + dt.datetime.fromtimestamp(HTML.stat().st_mtime).strftime('%Y-%m-%d %H:%M')
            + f' | {HTML.stat().st_size/1048576:.2f} МБ')
    # [ADD] запоминаем вход только после успешного пересчёта
    if redo_today and cx_today:
        STATE.write_text(json.dumps({'candles_max': cx_today}), encoding='utf-8')
    return 0


if __name__ == '__main__':
    sys.exit(main())
