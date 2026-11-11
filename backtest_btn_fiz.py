"""
Бэктест: btn_fiz_buy_plus -> SHORT, btn_fiz_sell_plus -> LONG
TP=200 пт, SL=100 пт, 1 контракт, SiZ6, 5min
Сигналы — точно как в app.py (show_fiz_buy_plus / show_fiz_sell_plus)
"""
import sqlite3
import pandas as pd

# ============ НАСТРОЙКИ ============
SYMBOL = "SiZ6"
POINT_COST = 1       # 1 ₽/пункт (Si)
COMMISSION = 10      # ₽ за круг (вход+выход)
TP_POINTS = 200
SL_POINTS = 100
FIZ_THRESHOLD = 50   # default дашборда (в app.py annotation_threshold_fiz=50)
DB = '/home/kalian/moexbot/futoi.db'
# ===================================

def load(symbol):
    conn = sqlite3.connect(DB)
    fiz = pd.read_sql_query("""
        SELECT systime, pos_long_num, pos_short_num, pos_long, pos_short
        FROM futoi_data WHERE symbol = ? AND clgroup = 'FIZ' ORDER BY systime
    """, conn, params=(symbol,), parse_dates=['systime'])
    candles = pd.read_sql_query("""
        SELECT begin, open, high, low, close, volume
        FROM candles_cache WHERE symbol = ? AND period = '5min' ORDER BY begin
    """, conn, params=(symbol,), parse_dates=['begin'])
    conn.close()
    return fiz, candles

def build_df(fiz, candles, threshold):
    fiz = fiz.set_index('systime').resample('5min').last().dropna().reset_index()
    fiz['delta_long'] = fiz['pos_long_num'].diff()
    fiz['delta_long_contracts'] = fiz['pos_long'].diff()
    fiz['delta_short'] = fiz['pos_short_num'].diff()
    fiz['delta_short_contracts'] = fiz['pos_short'].diff()
    # Точно как в app.py (show_fiz_buy_plus / show_fiz_sell_plus):
    fiz['sig_short'] = ((fiz['delta_long'] > threshold) &
                        (fiz['delta_long_contracts'] >= 1.5 * fiz['delta_long'])).fillna(False).astype(int)
    fiz['sig_long'] = ((fiz['delta_short'] > threshold) &
                       (fiz['delta_short_contracts'].abs() >= 1.5 * fiz['delta_short'].abs())).fillna(False).astype(int)
    df = candles.merge(
        fiz[['systime', 'sig_short', 'sig_long', 'delta_long', 'delta_short',
             'delta_long_contracts', 'delta_short_contracts']],
        left_on='begin', right_on='systime', how='left'
    ).drop(columns=['systime']).fillna(0)
    return df

def backtest(df, tp=TP_POINTS, sl=SL_POINTS, tp_first=True):
    trades = []
    pos = None
    for _, r in df.iterrows():
        price, high, low = r['close'], r['high'], r['low']
        # 1) выход
        if pos is not None:
            if pos['type'] == 'SHORT':
                hit_tp = low <= pos['tp']
                hit_sl = high >= pos['sl']
                if hit_tp and hit_sl:
                    first = 'TP' if tp_first else 'SL'
                elif hit_tp:
                    first = 'TP'
                elif hit_sl:
                    first = 'SL'
                else:
                    first = None
                if first == 'TP':
                    trades.append({'type': 'SHORT', 'entry': pos['ep'], 'exit': pos['tp'],
                                   'entry_time': pos['et'], 'exit_time': r['begin'], 'reason': 'TP',
                                   'pnl': (pos['ep'] - pos['tp']) * POINT_COST - COMMISSION})
                    pos = None
                elif first == 'SL':
                    trades.append({'type': 'SHORT', 'entry': pos['ep'], 'exit': pos['sl'],
                                   'entry_time': pos['et'], 'exit_time': r['begin'], 'reason': 'SL',
                                   'pnl': (pos['ep'] - pos['sl']) * POINT_COST - COMMISSION})
                    pos = None
            else:
                hit_tp = high >= pos['tp']
                hit_sl = low <= pos['sl']
                if hit_tp and hit_sl:
                    first = 'TP' if tp_first else 'SL'
                elif hit_tp:
                    first = 'TP'
                elif hit_sl:
                    first = 'SL'
                else:
                    first = None
                if first == 'TP':
                    trades.append({'type': 'LONG', 'entry': pos['ep'], 'exit': pos['tp'],
                                   'entry_time': pos['et'], 'exit_time': r['begin'], 'reason': 'TP',
                                   'pnl': (pos['tp'] - pos['ep']) * POINT_COST - COMMISSION})
                    pos = None
                elif first == 'SL':
                    trades.append({'type': 'LONG', 'entry': pos['ep'], 'exit': pos['sl'],
                                   'entry_time': pos['et'], 'exit_time': r['begin'], 'reason': 'SL',
                                   'pnl': (pos['sl'] - pos['ep']) * POINT_COST - COMMISSION})
                    pos = None
        # 2) вход
        if pos is None:
            if r['sig_short'] == 1:
                pos = {'type': 'SHORT', 'ep': price, 'et': r['begin'],
                       'tp': price - tp, 'sl': price + sl}
            elif r['sig_long'] == 1:
                pos = {'type': 'LONG', 'ep': price, 'et': r['begin'],
                       'tp': price + tp, 'sl': price - sl}
    return pd.DataFrame(trades)

def report(name, t):
    print(f"\n=== {name} ===")
    if t.empty:
        print("⚠️ Нет сделок")
        return
    s = t['pnl']
    wr = (s > 0).mean() * 100
    wins = s[s > 0].sum(); losses = abs(s[s <= 0].sum())
    pf = wins / losses if losses > 0 else float('inf')
    print(f"  Сделок: {len(t)} | WR: {wr:.1f}% | PnL: {s.sum():+,.0f} ₽ | PF: {pf:.2f}")
    print(f"  Период: {t['entry_time'].min()} — {t['exit_time'].max()}")
    for typ in ('LONG', 'SHORT'):
        sub = t[t['type'] == typ]
        if sub.empty: continue
        ss = sub['pnl']; w = ss[ss > 0].sum(); l = abs(ss[ss <= 0].sum())
        p = w / l if l > 0 else float('inf')
        print(f"    {typ:5}: {len(sub):3} сд | WR {(ss>0).mean()*100:5.1f}% | PnL {ss.sum():+7,.0f} ₽ | PF {p:.2f}")
    eq = s.cumsum(); dd = (eq - eq.cummax()).min()
    print(f"  Max DD: {dd:+,.0f} ₽")

if __name__ == "__main__":
    fiz, candles = load(SYMBOL)
    print(f"FIZ: {len(fiz)} строк | Свечи: {len(candles)} баров")
    if fiz.empty or candles.empty:
        raise SystemExit("Нет данных")

    # Основной прогон: TP=200, SL=100, порог=50 (default дашборда)
    df = build_df(fiz, candles, FIZ_THRESHOLD)
    n_s = int(df['sig_short'].sum()); n_l = int(df['sig_long'].sum())
    print(f"Порог FIZ={FIZ_THRESHOLD}: сигналов short={n_s}, long={n_l}")
    t = backtest(df, TP_POINTS, SL_POINTS, tp_first=True)
    report(f"{SYMBOL} TP={TP_POINTS} SL={SL_POINTS} thr={FIZ_THRESHOLD} (TP-приоритет)", t)

    # Чувствительность к порогу FIZ
    for thr in (30, 50, 100):
        d = build_df(fiz, candles, thr)
        t2 = backtest(d, TP_POINTS, SL_POINTS)
        report(f"thr={thr}", t2)

    # Консервативный сценарий: SL-приоритет при неопределённости в баре
    t3 = backtest(df, TP_POINTS, SL_POINTS, tp_first=False)
    report(f"thr={FIZ_THRESHOLD} SL-приоритет (консервативно)", t3)

    if not t.empty:
        t.to_csv(f"backtest_btn_fiz_{SYMBOL}.csv", index=False)
        print(f"\n✅ Сделки сохранены: backtest_btn_fiz_{SYMBOL}.csv")
