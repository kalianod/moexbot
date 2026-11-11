"""
Логика: FIZ покупают & YUR продают -> SHORT. SL=100. Выход по close 2-й 5-минутки (N+2).
Симметрично: FIZ продают & YUR покупают -> LONG.
Только чтение БД. app.py не трогаем.
"""
import sqlite3
import pandas as pd

DB = 'futoi.db'
POINT_COST = 1
COMMISSION = 10
SL_POINTS = 100
EXIT_N_BARS = 2          # 2-я 5-минутка после входа (N+2)
FIZ_THR = 50             # default дашборда; в сетке еще 100
YUR_THR = 200            # как в успешном тесте 4; в сетке еще 100
SYMMETRIC = True         # True = шорты и лонги; False = только шорты
HOUR_FILTER = None       # None = без фильтра; (11,18) = только 11-18


def load_signal_df(symbol):
    """Загружаем FIZ, YUR, свечи и мёржим по begin. Возвращаем полный df."""
    conn = sqlite3.connect(DB)
    fiz = pd.read_sql_query(
        "SELECT systime, pos_long_num, pos_short_num, pos_long, pos_short "
        "FROM futoi_data WHERE symbol=? AND clgroup='FIZ' ORDER BY systime",
        conn, params=(symbol,), parse_dates=['systime'])
    yur = pd.read_sql_query(
        "SELECT systime, pos_long, pos_short "
        "FROM futoi_data WHERE symbol=? AND clgroup='YUR' ORDER BY systime",
        conn, params=(symbol,), parse_dates=['systime'])
    candles = pd.read_sql_query(
        "SELECT begin, open, high, low, close, volume "
        "FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",
        conn, params=(symbol,), parse_dates=['begin'])
    conn.close()
    if fiz.empty or candles.empty:
        return pd.DataFrame()

    fiz = fiz.set_index('systime').resample('5min').last().dropna().reset_index()
    fiz['delta_long'] = fiz['pos_long_num'].diff()
    fiz['delta_long_contracts'] = fiz['pos_long'].diff()
    fiz['delta_short'] = fiz['pos_short_num'].diff()
    fiz['delta_short_contracts'] = fiz['pos_short'].diff()

    yur = yur.set_index('systime').resample('5min').last().dropna().reset_index()
    yur['delta_long_y'] = yur['pos_long'].diff()
    yur['delta_short_y'] = yur['pos_short'].diff()

    df = candles.merge(
        fiz[['systime','delta_long','delta_short','delta_long_contracts','delta_short_contracts']],
        left_on='begin', right_on='systime', how='left').drop(columns=['systime'])
    df = df.merge(
        yur[['systime','delta_long_y','delta_short_y']],
        left_on='begin', right_on='systime', how='left').drop(columns=['systime'])
    df = df.fillna(0).reset_index(drop=True)
    return df


def add_signals(df, fiz_thr, yur_thr, symmetric=True):
    """FIZ_BUY_PLUS & YUR_SELL -> sig_short; FIZ_SELL_PLUS & YUR_BUY -> sig_long."""
    df = df.copy()
    fiz_buy_plus = ((df['delta_long'] > fiz_thr) &
                    (df['delta_long_contracts'] >= 1.5 * df['delta_long']))
    fiz_sell_plus = ((df['delta_short'] > fiz_thr) &
                     (df['delta_short_contracts'].abs() >= 1.5 * df['delta_short'].abs()))
    yur_sell = (df['delta_short_y'] > yur_thr)
    yur_buy  = (df['delta_long_y'] > yur_thr)

    df['sig_short'] = (fiz_buy_plus & yur_sell).astype(int)
    df['sig_long']  = ((fiz_sell_plus & yur_buy).astype(int)) if symmetric else 0
    return df


def backtest_exit_n(df, sl_points=SL_POINTS, exit_n=EXIT_N_BARS,
                     hour_filter=HOUR_FILTER, slippage=0):
    """
    Вход по close бара N (сигнального).
    SL проверяется на барах N+1..N+exit_n (по high для SHORT, по low для LONG).
    Если SL не сработал до N+exit_n, выходим по close бара N+exit_n.
    Одна позиция одновременно.
    """
    trades = []
    slip_cost = slippage * POINT_COST
    pos = None  # {'type', 'ep', 'et', 'sl', 'entry_idx', 'bars_held'}
    rows = df.reset_index(drop=True)

    for i in range(len(rows)):
        r = rows.iloc[i]
        # --- SL check для уже открытой позиции ---
        if pos is not None:
            pos['bars_held'] += 1
            closed = False
            # Проверяем SL в текущем баре
            if pos['type'] == 'SHORT':
                if r['high'] >= pos['sl']:
                    pnl = (pos['ep'] - pos['sl']) * POINT_COST - COMMISSION - slip_cost
                    trades.append({'type':'SHORT','entry':pos['ep'],'exit':pos['sl'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':'SL','pnl':pnl,'bars_held':pos['bars_held']})
                    pos = None; closed = True
            else:  # LONG
                if r['low'] <= pos['sl']:
                    pnl = (pos['sl'] - pos['ep']) * POINT_COST - COMMISSION - slip_cost
                    trades.append({'type':'LONG','entry':pos['ep'],'exit':pos['sl'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':'SL','pnl':pnl,'bars_held':pos['bars_held']})
                    pos = None; closed = True

            # Если дошли до N+exit_n — закрываем по close
            if not closed and pos['bars_held'] >= exit_n:
                pnl = ((pos['ep'] - r['close']) if pos['type']=='SHORT'
                       else (r['close'] - pos['ep'])) * POINT_COST - COMMISSION - slip_cost
                trades.append({'type':pos['type'],'entry':pos['ep'],'exit':r['close'],
                               'entry_time':pos['et'],'exit_time':r['begin'],
                               'reason':f'TIME_N+{exit_n}','pnl':pnl,
                               'bars_held':pos['bars_held']})
                pos = None

        # --- Вход ---
        if pos is None:
            if hour_filter is not None:
                if not (hour_filter[0] <= r['begin'].hour < hour_filter[1]):
                    continue
            if r['sig_short'] == 1:
                pos = {'type':'SHORT','ep':r['close'],'et':r['begin'],
                       'sl':r['close'] + sl_points,'bars_held':0}
            elif r['sig_long'] == 1:
                pos = {'type':'LONG','ep':r['close'],'et':r['begin'],
                       'sl':r['close'] - sl_points,'bars_held':0}

    return pd.DataFrame(trades)


def report(name, t):
    print(f"\n=== {name} ===")
    if t is None or t.empty:
        print("⚠️ Нет сделок"); return None
    s = t['pnl']
    wr = (s > 0).mean() * 100
    w = s[s > 0].sum(); l = abs(s[s <= 0].sum())
    pf = w / l if l > 0 else float('inf')
    eq = s.cumsum(); dd = (eq - eq.cummax()).min()
    print(f"  Сделок: {len(t)} | WR: {wr:.1f}% | PnL: {s.sum():+,.0f} ₽ | PF: {pf:.2f} | DD: {dd:+,.0f} ₽")
    for typ in ('LONG','SHORT'):
        sub = t[t['type']==typ]
        if sub.empty: continue
        ss = sub['pnl']; w2 = ss[ss>0].sum(); l2 = abs(ss[ss<=0].sum())
        p2 = w2/l2 if l2>0 else float('inf')
        print(f"    {typ:5}: {len(sub):3} сд | WR {(ss>0).mean()*100:5.1f}% | PnL {ss.sum():+7,.0f} ₽ | PF {p2:.2f}")
    # разбивка по причине выхода
    for reason in t['reason'].unique():
        sub = t[t['reason'] == reason]
        print(f"    {reason:10}: {len(sub):3} сд | PnL {sub['pnl'].sum():+7,.0f} ₽")
    return {'trades': len(t), 'wr': wr, 'pnl': s.sum(), 'pf': pf}


def walk_forward(df, label, **kwargs):
    print(f"\n--- walk-forward: {label} ---")
    if df.empty:
        print("⚠️ пусто"); return
    mid_time = df['begin'].quantile(0.5)
    df1 = df[df['begin'] < mid_time]
    df2 = df[df['begin'] >= mid_time]
    print(f"  Разделитель: {mid_time}")
    t1 = backtest_exit_n(df1, **kwargs)
    r1 = report(f"{label} [1st half]", t1)
    t2 = backtest_exit_n(df2, **kwargs)
    r2 = report(f"{label} [2nd half]", t2)
    return r1, r2


if __name__ == "__main__":
    print("=" * 100)
    print("Логика: FIZ_BUY_PLUS & YUR_SELL -> SHORT | SL=100 | exit по close N+2")
    print("=" * 100)

    for symbol in ('SiZ6', 'SiU6'):
        print("\n" + "#" * 100)
        print(f"# {symbol}")
        print("#" * 100)
        df_raw = load_signal_df(symbol)
        if df_raw.empty:
            print(f"❌ {symbol}: нет данных"); continue
        print(f"Баров: {len(df_raw)} | период {df_raw['begin'].min()} — {df_raw['begin'].max()}")

        # --- Основной прогон ---
        df = add_signals(df_raw, FIZ_THR, YUR_THR, SYMMETRIC)
        n_s = int(df['sig_short'].sum()); n_l = int(df['sig_long'].sum())
        print(f"Сигналов: short={n_s}, long={n_l} (FIZ_THR={FIZ_THR}, YUR_THR={YUR_THR})")
        t = backtest_exit_n(df)
        report(f"{symbol} BASE (thr={FIZ_THR}/{YUR_THR}, exit=N+2, slip=0)", t)

        # --- Проскальзывание ---
        print(f"\n--- {symbol}: чувствительность к проскальзыванию ---")
        for sl_p in (0, 1, 2):
            t = backtest_exit_n(df, slippage=sl_p)
            report(f"{symbol} slip={sl_p}", t)

        # --- Grid THR × YUR × exit_n ---
        print(f"\n--- {symbol}: GRID THR × YUR × exit_n (slip=0) ---")
        print(f"{'FIZ':>4} {'YUR':>4} {'N':>2} | {'Trades':>6} {'WR':>6} {'PnL':>9} {'PF':>5}")
        for fiz_thr in (50, 100):
            for yur_thr in (100, 200):
                df_g = add_signals(df_raw, fiz_thr, yur_thr, SYMMETRIC)
                for exit_n in (1, 2, 3):
                    tg = backtest_exit_n(df_g, exit_n=exit_n)
                    if tg.empty:
                        print(f"{fiz_thr:>4} {yur_thr:>4} {exit_n:>2} | (нет сделок)"); continue
                    s = tg['pnl']; w = s[s>0].sum(); l = abs(s[s<=0].sum())
                    pf = w/l if l > 0 else float('inf')
                    mark = "✅" if s.sum() > 0 else "❌"
                    print(f"{fiz_thr:>4} {yur_thr:>4} {exit_n:>2} | {mark} {len(tg):>3}   {(s>0).mean()*100:5.1f}% {s.sum():+8,.0f}₽ {pf:>5.2f}")

        # --- Walk-forward для базовой конфигурации ---
        walk_forward(df, f"{symbol} BASE")

    print("\n✅ Готово. В БД ничего не записано.")
