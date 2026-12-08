#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
fiz_chase_alert.py — почтовое оповещение о наборе счетов физлиц у края диапазона.

Основание (замерено на SiZ6 и CRZ6, 54 сессии каждый):
  лонги набираются выше середины дневного диапазона (0.574 / 0.625),
  шорты ниже (0.441 / 0.432), p=0.0002;
  перед набором цена шла в ту же сторону на 7-9 п.п. чаще обычного.
Предсказательной силы для цены не обнаружено — письмо описывает поведение,
а не рекомендует сделку.

SMTP берётся из существующего .env (SMTP_HOST/PORT/USER/PASSWORD, EMAIL_TO).
Порт 465 -> SMTP_SSL, иначе STARTTLS.
"""
from __future__ import annotations

import argparse
import json
import os
import smtplib
import ssl
import time
from datetime import datetime
from email.message import EmailMessage
from pathlib import Path

import numpy as np
import pandas as pd

from backtest_fiz_zone_breach import load, build_sessions
from backtest_fiz_chasing import per_bar, session_stats

BASE = Path(__file__).resolve().parent
STATE = BASE / 'fiz_chase_alert_state.json'


def load_env():
    p = BASE / '.env'
    if not p.exists():
        return
    for line in p.read_text(encoding='utf-8').splitlines():
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        k, v = line.split('=', 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def send_mail(subject, body, to=None):
    host = os.environ.get('SMTP_HOST')
    if not host:
        raise RuntimeError('SMTP_HOST не задан в .env')
    port = int(os.environ.get('SMTP_PORT', '465'))
    user = os.environ.get('SMTP_USER')
    pwd = os.environ.get('SMTP_PASSWORD')
    to = to or os.environ.get('EMAIL_TO') or os.environ.get('SMTP_USER')
    if not to:
        raise RuntimeError('EMAIL_TO не задан и --to не передан')

    msg = EmailMessage()
    msg['Subject'] = subject
    msg['From'] = user or 'bot@localhost'
    msg['To'] = to
    msg.set_content(body)
    ctx = ssl.create_default_context()
    if port == 465:
        with smtplib.SMTP_SSL(host, port, timeout=30, context=ctx) as s:
            if user:
                s.login(user, pwd)
            s.send_message(msg)
    else:
        with smtplib.SMTP(host, port, timeout=30) as s:
            s.ehlo()
            s.starttls(context=ctx)
            s.ehlo()
            if user:
                s.login(user, pwd)
            s.send_message(msg)


_THR_CACHE = {}


def resolve_min_acc(symbol, args):
    """[FIX 2026-12-09 key] Порог набора по процентилю истории инструмента:
    на SiZ6 медиана 1221 счёт, на CRZ6 — 2350, абсолютный порог не универсален."""
    if not args.min_acc_pct or args.min_acc_pct <= 0:
        return float(args.min_acc)
    key = (symbol, float(args.min_acc_pct))
    if key not in _THR_CACHE:
        val = float(args.min_acc)
        m, _ = load(symbol, verbose=False)
        if not m.empty:
            pb = per_bar(m)
            if not pb.empty:
                gl = pb.groupby('sess_id')['d_la'].apply(
                    lambda x: float(x.clip(lower=0).sum()))
                gs = pb.groupby('sess_id')['d_sa'].apply(
                    lambda x: float(x.clip(lower=0).sum()))
                pool = pd.concat([gl, gs]).dropna()
                if len(pool):
                    val = float(np.percentile(pool, args.min_acc_pct))
        _THR_CACHE[key] = val
    return _THR_CACHE[key]


def last_metrics(symbol):
    """[NEW 2026-12-09 explain] Фактические цифры последней сессии — чтобы
    было видно, какого условия не хватило, а не просто 'условий нет'."""
    m, _ = load(symbol, verbose=False)
    if m.empty:
        return None
    s, _ = build_sessions(m)
    pb = per_bar(m)
    if pb.empty:
        return None
    st = session_stats(pb, s)
    if st.empty:
        return None
    r = st.iloc[-1]
    g = pb[pb['sess_id'] == r['sess']]
    lc = pd.to_numeric(g['pos_long'], errors='coerce')
    sc = pd.to_numeric(g['pos_short'], errors='coerce').abs()
    # [FIX 2026-12-09 gross] валовый набор = сумма положительных приростов
    # счетов. Именно он соответствует измеренной позиции набора.
    return {'sess': r['sess'], 'bars': int(r['bars']),
            'last_dt': str(g['dt'].iloc[-1]),
            'gross_la': float(g['d_la'].clip(lower=0).sum()),
            'gross_sa': float(g['d_sa'].clip(lower=0).sum()),
            'net_la': float(r['net_la']), 'net_sa': float(r['net_sa']),
            'long_pos': float(r['long_acc_pos']),
            'short_pos': float(r['short_acc_pos']),
            'ctr_la': float(lc.iloc[-1] - lc.iloc[0]),
            'ctr_sa': float(sc.iloc[-1] - sc.iloc[0]),
            'close_pos': float(r['close_pos']), 'regime': r['regime']}


def calibrate(symbols):
    """[NEW 2026-12-09 explain] Распределения и сколько сессий сработает."""
    for sym in symbols:
        m, _ = load(sym, verbose=False)
        if m.empty:
            print(f'{sym}: нет данных')
            continue
        s, _ = build_sessions(m)
        pb = per_bar(m)
        st = session_stats(pb, s)
        if st.empty:
            continue
        # [FIX 2026-12-09 gross] калибровка по валовому набору
        gr = pb.groupby('sess_id').agg(
            gross_la=('d_la', lambda x: float(x.clip(lower=0).sum())),
            gross_sa=('d_sa', lambda x: float(x.clip(lower=0).sum())))
        st = st.join(gr, on='sess')
        print('\n' + '=' * 78)
        print(f'{sym} · сессий {len(st)}')
        print('=' * 78)
        rows = []
        for col, lab in (('gross_la', 'НАБОР лонг-счетов'),
                         ('gross_sa', 'НАБОР шорт-счетов'),
                         ('net_la', 'итог лонг-счетов'),
                         ('net_sa', 'итог шорт-счетов'),
                         ('long_acc_pos', 'позиция набора лонгов'),
                         ('short_acc_pos', 'позиция набора шортов')):
            v = st[col].dropna()
            if v.empty:
                continue
            rows.append({'метрика': lab,
                         'p50': round(float(np.percentile(v, 50)), 3),
                         'p75': round(float(np.percentile(v, 75)), 3),
                         'p90': round(float(np.percentile(v, 90)), 3),
                         'макс': round(float(v.max()), 3)})
        print(pd.DataFrame(rows).to_string(index=False))
        grid = []
        for ma in (100, 200, 400, 1000, 3000):
            for thr in (0.58, 0.62, 0.66):
                ml = (st['gross_la'] >= ma) & (st['long_acc_pos'] >= thr)
                ms = (st['gross_sa'] >= ma) & (st['short_acc_pos'] <= 1 - thr)
                # [FIX 2026-12-09 key] считаем сессии, а не срабатывания:
                # одна сессия может дать и лонг, и шорт — было 107%.
                grid.append({'счетов>=': ma, 'лонги>=': thr,
                             'шорты<=': round(1 - thr, 2),
                             'лонг_сессий': int(ml.sum()),
                             'шорт_сессий': int(ms.sum()),
                             'сессий_с_сигналом_%': round(
                                 100 * int((ml | ms).sum()) / len(st), 1)})
        print('\nсколько сессий сработало бы за историю:')
        print(pd.DataFrame(grid).to_string(index=False))


def snapshot(symbol, min_acc, long_thr, short_thr):
    m, _ = load(symbol, verbose=False)
    if m.empty:
        return None
    s, _ = build_sessions(m)
    pb = per_bar(m)
    if pb.empty:
        return None
    st = session_stats(pb, s)
    if st.empty:
        return None
    r = st.iloc[-1]
    g = pb[pb['sess_id'] == r['sess']]
    lc = pd.to_numeric(g['pos_long'], errors='coerce')
    sc = pd.to_numeric(g['pos_short'], errors='coerce').abs()

    # [FIX 2026-12-09 gross] порог по валовому набору, итог за сессию — контекст
    gross_la = float(g['d_la'].clip(lower=0).sum())
    gross_sa = float(g['d_sa'].clip(lower=0).sum())
    hits = []
    if gross_la >= min_acc and np.isfinite(r['long_acc_pos']) \
            and r['long_acc_pos'] >= long_thr:
        hits.append({'side': 'лонг', 'gross': gross_la,
                     'net': float(r['net_la']),
                     'ctr': float(lc.iloc[-1] - lc.iloc[0]),
                     'pos': float(r['long_acc_pos'])})
    if gross_sa >= min_acc and np.isfinite(r['short_acc_pos']) \
            and r['short_acc_pos'] <= short_thr:
        hits.append({'side': 'шорт', 'gross': gross_sa,
                     'net': float(r['net_sa']),
                     'ctr': float(sc.iloc[-1] - sc.iloc[0]),
                     'pos': float(r['short_acc_pos'])})
    if not hits:
        return None

    hi, lo = float(g['high'].max()), float(g['low'].min())
    lines = [f'Инструмент: {symbol}',
             f'Сессия: {r["sess"]}  (бары {r["bars"]})',
             f'Последний бар: {g["dt"].iloc[-1]:%d.%m.%Y %H:%M} (время биржи)',
             f'Диапазон дня: {lo:.0f} — {hi:.0f}',
             f'Цена закрытия: {float(g["close"].iloc[-1]):.0f}  '
             f'({100 * float(r["close_pos"]):.0f}% диапазона)',
             f'Ход за сессию: {float(r["day_move"]):+.0f} п.',
             f'Режим рынка: {r["regime"]}', '']
    for h in hits:
        # [FIX 2026-12-09 gross] явно разделяем набор и итог за сессию
        lines += [f'  {h["side"].upper()}: набор +{h["gross"]:.0f} счетов '
                  f'на {100 * h["pos"]:.0f}% дневного диапазона (середина = 50%)',
                  f'  итог за сессию: {h["net"]:+.0f} счетов, '
                  f'{h["ctr"]:+.0f} контрактов']
        if h['net'] < 0:
            lines += ['  ВНИМАНИЕ: набор был, но к концу сессии счета сократились —'
                      ' это перекладка, а не накопление']
        lines += ['']
    lines += ['Что это значит: физлица набрали позицию смещённо от середины',
              'диапаона — лонги выше, шорты ниже. Такая черта замерена на SiZ6',
              'и CRZ6 (54 сессии, p=0.0002) и сохраняется во всех месяцах.',
              '',
              'ВАЖНО: это описание поведения участников, а не прогноз цены.',
              'Тесты разворота после такого набора преимущества не показали.',
              f'Сформировано: {datetime.now():%d.%m.%Y %H:%M} '
              f'(локальное время сервера, {time.tzname[0]})']
    body = '\n'.join(x for x in lines if x is not None)
    tag = ', '.join(f'{h["side"]} набор {h["gross"]:.0f}' for h in hits)
    return {'symbol': symbol, 'sess': r['sess'],
            'sides': [h['side'] for h in hits],  # [FIX 2026-12-09 key]
            'subject': f'[FIZ] {symbol}: набор счетов у края диапазона — {tag}',
            'body': body}


def read_state():
    if STATE.exists():
        try:
            return json.loads(STATE.read_text(encoding='utf-8'))
        except Exception:
            return {}
    return {}


def write_state(d):
    STATE.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding='utf-8')


def session_age_min(mt, offset_hours):
    """[NEW 2026-12-09 closed] Возраст последнего бара в биржевом времени.
    Сервер в UTC, биржа MSK = UTC+3 (подтверждено: бар 21:55 при 19:03 UTC)."""
    last = pd.to_datetime(mt['last_dt'])
    now_ex = pd.Timestamp.utcnow().tz_localize(None) + pd.Timedelta(hours=offset_hours)
    return float((now_ex - last).total_seconds() / 60.0)


def cycle(symbols, args, state):
    sent = 0
    for sym in symbols:
        # [NEW 2026-12-09 explain] всегда показываем цифры и причину отказа
        try:
            mt = last_metrics(sym)
        except Exception as e:
            print(f'{sym}: ошибка расчёта — {type(e).__name__}: {e}')
            continue
        if mt is None:
            print(f'{sym}: нет данных FIZ + свечи')
            continue
        # [NEW 2026-12-09 closed] по незакрытой сессии сигнал не шлём:
        # позиция набора и счётчики ещё меняются.
        age = session_age_min(mt, args.exchange_offset_hours)
        if args.closed_only and age < args.max_age_min:
            print(f'{sym} {mt["sess"]}: сессия ещё жива '
                  f'(последний бар {age:.0f} мин назад < {args.max_age_min:g}) — пропуск')
            continue
        ma = resolve_min_acc(sym, args)
        print(f'{sym} {mt["sess"]} ({mt["bars"]} баров, до {mt["last_dt"]}), '
              f'порог набора {ma:.0f} счетов:')
        print(f'   лонги: набор {mt["gross_la"]:.0f} счетов @ {mt["long_pos"]:.3f}, '
              f'итог {mt["net_la"]:+.0f} счетов / {mt["ctr_la"]:+.0f} контр.')
        print(f'   шорты: набор {mt["gross_sa"]:.0f} счетов @ {mt["short_pos"]:.3f}, '
              f'итог {mt["net_sa"]:+.0f} счетов / {mt["ctr_sa"]:+.0f} контр.')
        why = []
        if mt['gross_la'] < ma:
            why.append(f'лонги: набор {mt["gross_la"]:.0f} < {ma:.0f}')
        elif not np.isfinite(mt['long_pos']) or mt['long_pos'] < args.long_thr:
            why.append(f'лонги: позиция {mt["long_pos"]:.3f} < {args.long_thr:.2f}')
        if mt['gross_sa'] < ma:
            why.append(f'шорты: набор {mt["gross_sa"]:.0f} < {ma:.0f}')
        elif not np.isfinite(mt['short_pos']) or mt['short_pos'] > args.short_thr:
            why.append(f'шорты: позиция {mt["short_pos"]:.3f} > {args.short_thr:.2f}')
        try:
            snap = snapshot(sym, ma, args.long_thr, args.short_thr)
        except Exception as e:
            print(f'{sym}: ошибка расчёта — {type(e).__name__}: {e}')
            continue
        if not snap:
            print(f'{sym}: условий нет — ' + '; '.join(why))
            continue
        key = f'{sym}|{snap["sess"]}|{",".join(snap["sides"])}'
        if state.get(key) and not args.force:
            print(f'{sym}: уже отправлено ({key})')
            continue
        print('-' * 70)
        print(snap['subject'])
        print(snap['body'])
        if args.dry_run:
            print('[dry-run] письмо не отправлено')
            continue
        try:
            send_mail(snap['subject'], snap['body'], args.to)
            state[key] = datetime.now().isoformat(timespec='seconds')
            write_state(state)
            sent += 1
            print(f'письмо отправлено -> {args.to or os.environ.get("EMAIL_TO")}')
        except Exception as e:
            print(f'ОШИБКА отправки: {e}')
    return sent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--symbols', default='SiZ6,CRZ6')
    ap.add_argument('--min-acc', type=float, default=200.0,
                    help='минимальный прирост счетов за сессию')
    ap.add_argument('--long-thr', type=float, default=0.62,
                    help='лонги: набор не ниже этой доли диапазона')
    ap.add_argument('--short-thr', type=float, default=0.38,
                    help='шорты: набор не выше этой доли диапазона')
    ap.add_argument('--to', default=None)
    ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--force', action='store_true', help='игнорировать дедупликацию')
    ap.add_argument('--daemon', action='store_true')
    ap.add_argument('--interval', type=int, default=300)
    # [FIX 2026-12-09 tz] процентиль по умолчанию: абсолютные 200 счетов
    # не отсекают ничего ни на SiZ6 (медиана 1221), ни на CRZ6 (2350).
    ap.add_argument('--min-acc-pct', type=float, default=75.0,
                    help='порог набора как процентиль истории инструмента; '
                         '0 — использовать абсолютный --min-acc')
    ap.add_argument('--closed-only', action='store_true', default=True,
                    help='слать только по завершённой сессии (по умолчанию)')
    ap.add_argument('--allow-live', dest='closed_only', action='store_false',
                    help='разрешить сигнал по текущей живой сессии')
    ap.add_argument('--max-age-min', type=float, default=30.0,
                    help='сколько минут без новых баров считать сессию закрытой')
    ap.add_argument('--exchange-offset-hours', type=float, default=3.0,
                    help='смещение биржевого времени от UTC (MOEX = 3)')
    ap.add_argument('--send-test', action='store_true',
                    help='отправить одно тестовое письмо для проверки SMTP')
    ap.add_argument('--calibrate', action='store_true',
                    help='показать распределения и частоту срабатывания порогов')
    a = ap.parse_args()

    load_env()
    symbols = [x.strip() for x in a.symbols.split(',') if x.strip()]
    state = read_state()
    # [FIX 2026-12-09 tz] показываем реально применяемый режим порога
    if a.min_acc_pct and a.min_acc_pct > 0:
        print(f'проверка {", ".join(symbols)} · порог набора: p{a.min_acc_pct:g} '
              f'истории каждого инструмента · лонги >= {a.long_thr:.2f}, '
              f'шорты <= {a.short_thr:.2f}')
    else:
        print(f'проверка {", ".join(symbols)} · порог набора: >= {a.min_acc:g} счетов · '
              f'лонги >= {a.long_thr:.2f}, шорты <= {a.short_thr:.2f}')

    # [FIX 2026-12-09 tz] проверка доставки отдельным письмом
    if a.send_test:
        body = ('Проверка SMTP для fiz_chase_alert.\n'
                f'Время сервера: {datetime.now():%d.%m.%Y %H:%M} '
                f'({time.tzname[0]})\n'
                'Если письмо получено — доставка работает.')
        try:
            send_mail('[FIZ] тест доставки', body, a.to)
            print('тестовое письмо отправлено -> '
                  + str(a.to or os.environ.get('EMAIL_TO')
                        or os.environ.get('SMTP_USER')))
        except Exception as e:
            print(f'ОШИБКА отправки: {type(e).__name__}: {e}')
            return 1
        return 0

    if a.calibrate:
        calibrate(symbols)
        return 0

    if not a.daemon:
        cycle(symbols, a, state)
        return 0
    print(f'демон: каждые {a.interval} с')
    while True:
        try:
            cycle(symbols, a, state)
        except Exception as e:
            print(f'сбой цикла: {e}')
        time.sleep(a.interval)


if __name__ == '__main__':
    raise SystemExit(main())
