#!/usr/bin/env python3
"""moexmomentumbot_sectors_notify.py — отчёт о портфеле на конец основной сессии.
Читает logs/bot_state_moex.json ТОЛЬКО на чтение. Снимает снапшот, сравнивает
с предыдущим (таблица snapshots в своей БД), шлёт HTML+plain письмо.
Размеры в RUB — РАСЧЁТНЫЕ (бот объёмов не хранит): капитал/слоты из .env.
CLI: --dry (показать текст), --send (отправить письмо), --no-fetch (без запросов цен)
"""
import os, sys, json, sqlite3, smtplib, ssl, re, html
from datetime import datetime, date, timezone, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import requests, urllib3
from dotenv import load_dotenv
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
load_dotenv()

BASE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(BASE, 'logs', 'bot_state_moex.json')
DB = os.path.join(BASE, 'moexmomentumbot_sectors_history.db')
CAPITAL = float(os.getenv('PORTFOLIO_CAPITAL', '100000'))
SLOTS = int(os.getenv('PORTFOLIO_SLOTS', '30'))
MSK = timezone(timedelta(hours=3))
SMTP_HOST = os.getenv('SMTP_HOST', 'smtp.yandex.ru')
SMTP_PORT = int(os.getenv('SMTP_PORT', '465'))
SMTP_USER = os.getenv('SMTP_USER')
SMTP_PASSWORD = os.getenv('SMTP_PASSWORD')
EMAIL_TO = os.getenv('EMAIL_TO_SECTORS', os.getenv('EMAIL_TO', SMTP_USER or ''))

def load_state():
    if not os.path.exists(STATE): return {}
    with open(STATE, encoding='utf-8') as f:
        txt = f.read().strip()
    return json.loads(txt) if txt else {}

def fetch_price(sym, s):
    url = f'https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities/{sym}.json'
    try:
        j = s.get(url, params={'iss.meta': 'off'}, timeout=20).json()
        md = j.get('marketdata', {}); cols = md.get('columns', [])
        for row in md.get('data', []):
            d = dict(zip(cols, row))
            for k in ('LAST', 'LCURRENTPRICE'):
                v = d.get(k)
                if v is not None and float(v) > 0: return float(v)
        sec = j.get('securities', {}); scols = sec.get('columns', [])
        for row in sec.get('data', []):
            d = dict(zip(scols, row))
            for k in ('PREVPRICE', 'PREVLEGALCLOSEPRICE', 'PREVADMITTEDQUOTE'):
                v = d.get(k)
                if v is not None and float(v) > 0: return float(v)
    except Exception as e:
        print(f'  цена {sym}: {type(e).__name__}')
    return None

def days_held(entry):
    if not entry: return None
    try:
        dt = datetime.fromisoformat(str(entry).replace('Z', '+00:00'))
        now = datetime.now(dt.tzinfo) if dt.tzinfo else datetime.now()
        return (now - dt).days
    except Exception:
        return None

def snapshot(state, fetch=True):
    s = requests.Session(); s.verify = False
    target = CAPITAL / SLOTS
    rows = []
    for sym, d in (state.get('current_portfolio') or {}).items():
        if d.get('status') != 'IN': continue
        ep = float(d.get('entry_price') or 0)
        cp = fetch_price(sym, s) if fetch else None
        if cp is None: cp = ep
        pnl = (cp / ep - 1) * 100 if ep > 0 else 0.0
        qty = int(target / cp) if cp > 0 else 0
        rows.append(dict(symbol=sym, name=d.get('name', sym), sector=d.get('sector', '—'),
                         entry_price=ep, price=cp, pnl_pct=pnl, qty=qty,
                         notional=qty * cp, target=target,
                         stop=float(d.get('stop_loss') or 0), days=days_held(d.get('entry_time')),
                         entry_time=str(d.get('entry_time') or '')))
    rows.sort(key=lambda r: -r['pnl_pct'])
    return rows

def db_init():
    con = sqlite3.connect(DB)
    con.execute("CREATE TABLE IF NOT EXISTS snapshots("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, msk_date TEXT, "
                "rows_json TEXT, n_pos INTEGER, avg_pnl REAL)")
    con.commit(); return con

def prev_rows(con):
    r = con.execute("SELECT rows_json, ts FROM snapshots ORDER BY id DESC LIMIT 1").fetchone()
    if not r: return [], None
    return json.loads(r[0]), r[1]

def diff(cur, prev):
    c = {r['symbol']: r for r in cur}; p = {r['symbol']: r for r in prev}
    entered = [c[s] for s in c if s not in p]
    exited = [p[s] for s in p if s not in c]
    moved = [(c[s], p[s]) for s in c if s in p]
    return entered, exited, moved

def build_text(rows, entered, exited, moved, ts, prev_ts):
    n = len(rows)
    avg = sum(r['pnl_pct'] for r in rows) / n if n else 0.0
    notional = sum(r['notional'] for r in rows)
    L = [f'ПОРТФЕЛЬ moexmomentumbot_sectors — {ts}',
         f'Позиций: {n} | средняя P&L: {avg:+.2f}% | в бумагах: {notional:,.0f} RUB'.replace(',', ' '),
         f'Расчёт размеров: капитал {CAPITAL:,.0f} / {SLOTS} слотов = {CAPITAL/SLOTS:,.0f} RUB на бумагу'.replace(',', ' '),
         '(размеры расчётные — бот объёмов не хранит)', '']
    if prev_ts: L.append(f'Предыдущий срез: {prev_ts}')
    if entered: L.append('НОВЫЕ: ' + ', '.join(f"{r['symbol']} @{r['price']:.2f}" for r in entered))
    if exited: L.append('ЗАКРЫТЫ: ' + ', '.join(f"{r['symbol']} ({r['pnl_pct']:+.2f}%)" for r in exited))
    if not entered and not exited and prev_ts: L.append('Изменений состава нет')
    L += ['', f"{'Тикер':<8}{'Сектор':<26}{'Вход':>10}{'Цена':>10}{'P&L%':>9}{'Дней':>6}{'Шт':>6}{'RUB':>10}"]
    for r in rows:
        L.append(f"{r['symbol']:<8}{r['sector'][:25]:<26}{r['entry_price']:>10.2f}{r['price']:>10.2f}"
                 f"{r['pnl_pct']:>+9.2f}{str(r['days'] if r['days'] is not None else '—'):>6}"
                 f"{r['qty']:>6}{r['notional']:>10.0f}")
    return '\n'.join(L)

def build_html(rows, entered, exited, moved, ts, prev_ts):
    n = len(rows); avg = sum(r['pnl_pct'] for r in rows) / n if n else 0.0
    notional = sum(r['notional'] for r in rows)
    def col(v): return '#28a745' if v >= 0 else '#dc3545'
    h = [f'<h2>Портфель moexmomentumbot_sectors</h2><p>{html.escape(ts)} МСК</p>',
         f'<p>Позиций: <b>{n}</b> | средняя P&L: <b style="color:{col(avg)}">{avg:+.2f}%</b>'
         f' | в бумагах: <b>{notional:,.0f} ₽</b></p>'.replace(',', ' '),
         f'<p style="color:#666;font-size:12px">Размеры расчётные: {CAPITAL:,.0f} ₽ / {SLOTS} слотов.'
         f' Бот объёмов не хранит.</p>'.replace(',', ' ')]
    if prev_ts: h.append(f'<p style="font-size:12px">Предыдущий срез: {html.escape(prev_ts)}</p>')
    if entered:
        h.append('<p><b>Новые:</b> ' + ', '.join(f"{r['symbol']} @{r['price']:.2f}" for r in entered) + '</p>')
    if exited:
        h.append('<p><b>Закрыты:</b> ' + ', '.join(f"{r['symbol']} ({r['pnl_pct']:+.2f}%)" for r in exited) + '</p>')
    if not entered and not exited and prev_ts: h.append('<p>Изменений состава нет</p>')
    h.append('<table border="0" cellpadding="6" style="border-collapse:collapse;font-family:monospace">'
             '<tr style="background:#f0f0f0"><th>Тикер</th><th>Сектор</th><th>Вход</th><th>Цена</th>'
             '<th>P&L%</th><th>Дней</th><th>Шт</th><th>₽</th><th>Стоп</th></tr>')
    for r in rows:
        h.append(f"<tr><td><b>{html.escape(r['symbol'])}</b></td><td>{html.escape(r['sector'])}</td>"
                 f"<td align=right>{r['entry_price']:.2f}</td><td align=right>{r['price']:.2f}</td>"
                 f"<td align=right style=\"color:{col(r['pnl_pct'])}\">{r['pnl_pct']:+.2f}</td>"
                 f"<td align=right>{r['days'] if r['days'] is not None else '—'}</td>"
                 f"<td align=right>{r['qty']}</td><td align=right>{r['notional']:.0f}</td>"
                 f"<td align=right>{r['stop']:.2f}</td></tr>")
    h.append('</table>')
    return '<html><body>' + ''.join(h) + '</body></html>'

def send_email(subject, text, html_body):
    if not SMTP_USER or not SMTP_PASSWORD:
        print('SMTP не настроен (SMTP_USER/SMTP_PASSWORD)'); return False
    msg = MIMEMultipart('alternative')
    msg['Subject'] = subject; msg['From'] = SMTP_USER; msg['To'] = EMAIL_TO
    msg.attach(MIMEText(text, 'plain', 'utf-8'))
    msg.attach(MIMEText(html_body, 'html', 'utf-8'))
    try:
        with smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=30,
                              context=ssl._create_unverified_context()) as sv:
            sv.login(SMTP_USER, SMTP_PASSWORD)
            sv.sendmail(SMTP_USER, [EMAIL_TO], msg.as_string())
        print(f'письмо отправлено на {EMAIL_TO}'); return True
    except Exception as e:
        print(f'ошибка отправки: {type(e).__name__}: {e}'); return False

def main():
    dry = '--dry' in sys.argv or '--send' not in sys.argv
    fetch = '--no-fetch' not in sys.argv
    state = load_state()
    ts = datetime.now(MSK).strftime('%d.%m.%Y %H:%M')
    rows = snapshot(state, fetch)
    con = db_init(); prev, prev_ts = prev_rows(con)
    entered, exited, moved = diff(rows, prev)
    text = build_text(rows, entered, exited, moved, ts, prev_ts)
    htmlb = build_html(rows, entered, exited, moved, ts, prev_ts)
    print(text)
    if not dry:
        avg = sum(r['pnl_pct'] for r in rows) / len(rows) if rows else 0.0
        ok = send_email(f'📈 Portfolio Report {ts} — позиций: {len(rows)}, P&L {avg:+.2f}%', text, htmlb)
        if ok:
            con.execute("INSERT INTO snapshots(ts,msk_date,rows_json,n_pos,avg_pnl) VALUES(?,?,?,?,?)",
                        (ts, datetime.now(MSK).date().isoformat(), json.dumps(rows, ensure_ascii=False),
                         len(rows), avg))
            con.commit(); print('снапшот сохранён')
    else:
        print('\n[DRY] письмо не отправлено, снапшот не записан')
    con.close()

if __name__ == '__main__':
    main()
