#!/usr/bin/env python3
"""moexmomentumbot_sectors_alert.py — срочное уведомление о падении держимых бумаг.
Триггер: LAST ниже цены ОТКРЫТИЯ текущего дня на DROP_PCT (по умолчанию 4%).
Проверка каждые 2 часа в основную сессию. Дедуп: повтор только при углублении на 2 п.п.
Состояние бота читается ТОЛЬКО на чтение. CLI: --dry | --send
"""
import os, sys, json, sqlite3, smtplib, ssl
from datetime import datetime, timezone, timedelta
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import requests, urllib3
from dotenv import load_dotenv
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
load_dotenv()

BASE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(BASE, 'logs', 'bot_state_moex.json')
DB = os.path.join(BASE, 'moexmomentumbot_sectors_history.db')
MSK = timezone(timedelta(hours=3))
DROP = float(os.getenv('ALERT_DROP_PCT', '4'))
SMTP_HOST = os.getenv('SMTP_HOST', 'smtp.yandex.ru')
SMTP_PORT = int(os.getenv('SMTP_PORT', '465'))
SMTP_USER = os.getenv('SMTP_USER'); SMTP_PASSWORD = os.getenv('SMTP_PASSWORD')
EMAIL_TO = os.getenv('EMAIL_TO_SECTORS', os.getenv('EMAIL_TO', SMTP_USER or ''))

def held():
    try:
        with open(STATE, encoding='utf-8') as f: t = f.read().strip()
        st = json.loads(t) if t else {}
    except Exception: return {}
    return {k: v for k, v in (st.get('current_portfolio') or {}).items() if v.get('status') == 'IN'}

def quote(sym, s):
    """Возвращает (last, open, ref_name). Если OPEN нет — fallback на PREVPRICE."""
    url = f'https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities/{sym}.json'
    try:
        j = s.get(url, params={'iss.meta': 'off'}, timeout=20).json()
        md = j.get('marketdata', {}); c = md.get('columns', [])
        for row in md.get('data', []):
            d = dict(zip(c, row))
            last = d.get('LAST') or d.get('LCURRENTPRICE')
            op = d.get('OPEN')
            if last and float(last) > 0:
                if op and float(op) > 0: return float(last), float(op), 'OPEN'
                pv = d.get('PREVPRICE')
                if pv and float(pv) > 0: return float(last), float(pv), 'PREVPRICE'
        sec = j.get('securities', {}); sc = sec.get('columns', [])
        for row in sec.get('data', []):
            d = dict(zip(sc, row))
            pv = d.get('PREVPRICE')
            if pv and float(pv) > 0: return float(pv), float(pv), 'PREVPRICE(нет LAST)'
    except Exception as e:
        print(f'  {sym}: {type(e).__name__}')
    return None, None, None

def db():
    con = sqlite3.connect(DB)
    con.execute("CREATE TABLE IF NOT EXISTS alerts("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT, msk_date TEXT, "
                "ts TEXT, drop_pct REAL, last REAL, ref REAL, ref_name TEXT)")
    con.commit(); return con

def last_level(con, sym, day):
    r = con.execute("SELECT MIN(drop_pct) FROM alerts WHERE symbol=? AND msk_date=?", (sym, day)).fetchone()
    return r[0] if r and r[0] is not None else None

def send(subject, text):
    if not SMTP_USER or not SMTP_PASSWORD:
        print('SMTP не настроен'); return False
    m = MIMEMultipart('alternative')
    m['Subject'] = subject; m['From'] = SMTP_USER; m['To'] = EMAIL_TO
    m.attach(MIMEText(text, 'plain', 'utf-8'))
    m.attach(MIMEText('<html><body><pre style="font-family:monospace">' +
                      text.replace('&','&amp;').replace('<','&lt;') + '</pre></body></html>', 'html', 'utf-8'))
    try:
        with smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=30,
                              context=ssl._create_unverified_context()) as sv:
            sv.login(SMTP_USER, SMTP_PASSWORD); sv.sendmail(SMTP_USER, [EMAIL_TO], m.as_string())
        return True
    except Exception as e:
        print(f'ошибка отправки: {type(e).__name__}: {e}'); return False

def main():
    dry = '--send' not in sys.argv
    now = datetime.now(MSK); day = now.date().isoformat()
    pos = held()
    print(f'{now:%d.%m.%Y %H:%M} МСК | держимых бумаг: {len(pos)} | порог -{DROP}%')
    if not pos:
        print('позиций нет — проверять нечего'); return
    s = requests.Session(); s.verify = False
    con = db(); hits = []; stale = []
    for sym, d in pos.items():
        last, ref, rn = quote(sym, s)
        if last is None or ref is None:
            stale.append(sym)
            print(f'  {sym:<8}НЕТ КОТИРОВКИ — возможна приостановка торгов')
            continue
        chg = (last/ref - 1) * 100
        prev = last_level(con, sym, day)
        flag = ''
        if chg <= -DROP and (prev is None or chg <= prev - 2.0):
            hits.append((sym, chg, last, ref, rn)); flag = '  <-- АЛЕРТ'
            if not dry:
                con.execute("INSERT INTO alerts(symbol,msk_date,ts,drop_pct,last,ref,ref_name) "
                            "VALUES(?,?,?,?,?,?,?)", (sym, day, now.isoformat(timespec='seconds'),
                                                      chg, last, ref, rn))
                con.commit()
        print(f'  {sym:<8}{last:>10.2f}{ref:>10.2f} ({rn}){chg:>+8.2f}%{flag}')
    if hits or stale:
        lines = [f'СРОЧНО: падение >{DROP}% от открытия или отсутствие котировок',
                 f'{now:%d.%m.%Y %H:%M} МСК', '']
        for sym, chg, last, ref, rn in hits:
            ep = float(pos[sym].get('entry_price') or 0)
            pnl = (last/ep - 1)*100 if ep > 0 else 0
            lines.append(f'{sym}: {chg:+.2f}% от {rn} {ref:.2f} -> {last:.2f} | P&L от входа {pnl:+.2f}%')
        if stale:
            lines += ['', 'НЕТ КОТИРОВКИ (возможна приостановка торгов): ' + ', '.join(stale)]
        lines += ['', 'Проверьте новости по бумаге: возможны делистинг/оферта/иные события.',
                  'Бот новости не читает — решение принимаете вы.']
        text = '\n'.join(lines)
        print('\n' + text)
        if not dry:
            _names = [h[0] for h in hits] + [f'{t}(нет котировки)' for t in stale]
            ok = send(f'🚨 sectors: {", ".join(_names)}', text)
            print('письмо отправлено' if ok else 'письмо НЕ отправлено')
    else:
        print('триггеров нет')
    if dry: print('[DRY] письма не отправлялись, алерты не записаны')
    con.close()

if __name__ == '__main__':
    main()
