#!/usr/bin/env python3
# VolumeAnalyzeDaemon.py - один демон, два прогона в сутки (MSK).
# Создан: 2026-11-21. Запускает Collector -> Compute.
# Расписание:
#   00:05 MSK - полный день (все бумаги, инкремент с MAX(tradedate))
#   10:05 MSK - контрольный пересчёт (то же самое; idempotent, страхует если 00:05 упал)
# Использует zoneinfo Europe/Moscow, поэтому работает независимо от TZ сервера.

import subprocess, sys, time, datetime as dt
from zoneinfo import ZoneInfo
from VolumeAnalyzeConfig import RUN_AT_FULL_DAY, RUN_AT_RECHECK, LOG_DIR
import os

MSK = ZoneInfo('Europe/Moscow')
PY = sys.executable
BASE = os.path.dirname(os.path.abspath(__file__))


def log(msg):
    ts = dt.datetime.now(MSK).strftime('%Y-%m-%d %H:%M:%S')
    print(f"[{ts} MSK] {msg}", flush=True)


def run_pipeline(tag):
    # [UPDATE 2026-11-21] Добавлен VolumeAnalyzeFutoiCompute.py в pipeline.
    # Порядок: Collector (свечи+FUTOI) -> Compute (объёмы) -> FutoiCompute (Net YUR).
    for script in ('VolumeAnalyzeCollector.py',
                   'VolumeAnalyzeCompute.py',
                   'VolumeAnalyzeFutoiCompute.py',
                   'VolumeAnalyzeOtcPipeline.py',
                   'VolumeAnalyzeNotifier.py'):  # [UPDATE v8] рассылка важных сигналов
        path = os.path.join(BASE, script)
        log(f"{tag} -> {script}")
        rc = subprocess.call([PY, path])
        log(f"{tag} <- {script} rc={rc}")
        if rc != 0:
            log(f"WARN: {script} exited with rc={rc} (продолжаю)")


def next_run(now, hhmm):
    h, m = map(int, hhmm.split(':'))
    t = now.replace(hour=h, minute=m, second=0, microsecond=0)
    if t <= now:
        t = t + dt.timedelta(days=1)
    return t


def main():
    log(f"daemon start. schedule MSK: full_day={RUN_AT_FULL_DAY}, recheck={RUN_AT_RECHECK}")
    while True:
        now = dt.datetime.now(MSK)
        jobs = sorted([
            (next_run(now, RUN_AT_FULL_DAY), 'full_day'),
            (next_run(now, RUN_AT_RECHECK),  'recheck'),
        ])
        target, tag = jobs[0]
        wait = (target - now).total_seconds()
        log(f"sleep {wait:.0f}s -> {tag} at {target:%Y-%m-%d %H:%M} MSK")
        time.sleep(wait)
        run_pipeline(tag)


if __name__ == '__main__':
    main()
