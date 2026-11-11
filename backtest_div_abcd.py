"""
A: без SL, exit N+2
B: SL=10/20/50, exit N+2
C: N=3/5/10/20, SL=100 и без SL
D: entry=open N+1, SL=100, exit N+2
F: фильтр 11-18 vs без фильтра
Логика сигнала: FIZ_BUY_PLUS & YUR_SELL -> SHORT (симметрично LONG).
Только чтение БД. app.py не трогаем.
"""
import sqlite3
import pandas as pd

DB = 'futoi.db'
POINT_COST = 1
COMMISSION = 10
FIZ_THR = 50
YUR_THR = 200


def load_signal_df(symbol):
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
    return df.fillna(0).reset_index(drop=True)


def add_signals(df, fiz_thr=FIZ_THR, yur_thr=YUR_THR):
    df = df.copy()
    fiz_buy_plus = ((df['delta_long'] > fiz_thr) &
                    (df['delta_long_contracts'] >= 1.5 * df['delta_long']))
    fiz_sell_plus = ((df['delta_short'] > fiz_thr) &
                     (df['delta_short_contracts'].abs() >= 1.5 * df['delta_short'].abs()))
    yur_sell = (df['delta_short_y'] > yur_thr)
    yur_buy  = (df['delta_long_y'] > yur_thr)
    df['sig_short'] = (fiz_buy_plus & yur_sell).astype(int)
    df['sig_long']  = (fiz_sell_plus & yur_buy).astype(int)
    return df


def backtest(df, sl_points=100, exit_n=2, entry_mode='close_N',
             hour_filter=None, slippage=0):
    """
    entry_mode='close_N': вход по close бара N (сигнального), выход по close N+exit_n.
    entry_mode='open_N1': вход по open бара N+1, выход по close N+exit_n.
    sl_points=None -> без SL, выход только по времени.
    """
    trades = []
    slip_cost = slippage * POINT_COST
    pos = None
    pending = None
    rows = df.reset_index(drop=True)

    for i in range(len(rows)):
        r = rows.iloc[i]

        # 1) Исполнение pending (open N+1)
        if pending is not None and pos is None:
            ep = r['open']
            pos = {'type': pending, 'ep': ep, 'et': r['begin'],
                   'sl': (ep + sl_points) if (sl_points and pending == 'SHORT')
                         else ((ep - sl_points) if (sl_points and pending == 'LONG') else None),
                   'bars_held': 0}
            pending = None

        # 2) Управление открытой позицией
        if pos is not None:
            closed = False
            # SL
            if pos['sl'] is not None:
                if pos['type'] == 'SHORT' and r['high'] >= pos['sl']:
                    pnl = (pos['ep'] - pos['sl']) * POINT_COST - COMMISSION - slip_cost
                    trades.append({'type':'SHORT','entry':pos['ep'],'exit':pos['sl'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':'SL','pnl':pnl,'bars_held':pos['bars_held']+1})
                    pos = None; closed = True
                elif pos['type'] == 'LONG' and r['low'] <= pos['sl']:
                    pnl = (pos['sl'] - pos['ep']) * POINT_COST - COMMISSION - slip_cost
                    trades.append({'type':'LONG','entry':pos['ep'],'exit':pos['sl'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':'SL','pnl':pnl,'bars_held':pos['bars_held']+1})
                    pos = None; closed = True
            # Time exit
            if not closed:
                pos['bars_held'] += 1
                if pos['bars_held'] >= exit_n:
                    pnl = ((pos['ep'] - r['close']) if pos['type']=='SHORT'
                           else (r['close'] - pos['ep'])) * POINT_COST - COMMISSION - slip_cost
                    trades.append({'type':pos['type'],'entry':pos['ep'],'exit':r['close'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':f'TIME_N+{exit_n}','pnl':pnl,
                                   'bars_held':pos['bars_held']})
                    pos = None

        # 3) Новый вход
        if pos is None and pending is None:
            if hour_filter is not None and not (hour_filter[0] <= r['begin'].hour < hour_filter[1]):
                continue
            if r['sig_short'] == 1:
                if entry_mode == 'close_N':
                    ep = r['close']
                    pos = {'type':'SHORT','ep':ep,'et':r['begin'],
                           'sl':(ep + sl_points) if sl_points else None,'bars_held':0}
                else:
                    pending = 'SHORT'
            elif r['sig_long'] == 1:
                if entry_mode == 'close_N':
                    ep = r['close']
                    pos = {'type':'LONG','ep':ep,'et':r['begin'],
                           'sl':(ep - sl_points) if sl_points else None,'bars_held':0}
                else:
                    pending = 'LONG'

    return pd.DataFrame(trades)


def fmt_report(name, t):
    if t is None or t.empty:
        print(f"  {name:<45} | нет сделок")
        return None
    s = t['pnl']
    wr = (s > 0).mean() * 100
    w = s[s > 0].sum(); l = abs(s[s <= 0].sum())
    pf = w / l if l > 0 else float('inf')
    mark = "✅" if s.sum() > 0 else "❌"
    sl_cnt = (t['reason'] == 'SL').sum()
    time_cnt = (t['reason'] != 'SL').sum()
    sl_pnl = t.loc[t['reason'] == 'SL', 'pnl'].sum()
    time_pnl = t.loc[t['reason'] != 'SL', 'pnl'].sum()
    print(f"  {mark} {name:<42} | {len(t):>3} сд | WR {wr:5.1f}% | PnL {s.sum():+7,.0f}₽ | PF {pf:4.2f} | "
          f"SL {sl_cnt:>2}({sl_pnl:+6,.0f}₽) TIME {time_cnt:>2}({time_pnl:+6,.0f}₽)")
    return {'trades': len(t), 'wr': wr, 'pnl': s.sum(), 'pf': pf}


def run_block(symbol, df, title, **kwargs):
    t = backtest(df, **kwargs)
    return fmt_report(f"{title}", t)


if __name__ == "__main__":
    print("=" * 110)
    print("A-F диагностика логики: FIZ_BUY_PLUS & YUR_SELL -> SHORT (симметрично LONG)")
    print("=" * 110)

    all_results = {}

    for symbol in ('SiZ6', 'SiU6'):
        print("\n" + "#" * 110)
        print(f"# {symbol}")
        print("#" * 110)
        df_raw = load_signal_df(symbol)
        if df_raw.empty:
            print("❌ нет данных"); continue
        df = add_signals(df_raw)
        n_s = int(df['sig_short'].sum()); n_l = int(df['sig_long'].sum())
        print(f"Баров: {len(df)} | сигналов: short={n_s}, long={n_l}")

        sym_res = {}

        print("\n--- A: БЕЗ SL, exit N+2 (чистый сигнал) ---")
        sym_res['A'] = run_block(symbol, df, f"{symbol} A: no SL, N+2", sl_points=None, exit_n=2)

        print("\n--- B: SL=10/20/50, exit N+2 ---")
        for sl_v in (10, 20, 50):
            sym_res[f'B_sl{sl_v}'] = run_block(symbol, df, f"{symbol} B: SL={sl_v}, N+2",
                                                sl_points=sl_v, exit_n=2)

        print("\n--- C: N=3/5/10/20 при SL=100 ---")
        for N in (3, 5, 10, 20):
            sym_res[f'C_sl100_N{N}'] = run_block(symbol, df, f"{symbol} C: N={N}, SL=100",
                                                  sl_points=100, exit_n=N)

        print("\n--- C': N=3/5/10/20 БЕЗ SL (чистый time-exit) ---")
        for N in (3, 5, 10, 20):
            sym_res[f'C_noSL_N{N}'] = run_block(symbol, df, f"{symbol} C: N={N}, no SL",
                                                 sl_points=None, exit_n=N)

        print("\n--- D: entry=open N+1, SL=100, exit=N+2 ---")
        sym_res['D'] = run_block(symbol, df, f"{symbol} D: open_N+1, SL=100, N+2",
                                  sl_points=100, exit_n=2, entry_mode='open_N1')

        print("\n--- F: фильтр 11-18, SL=100, exit=N+2 ---")
        sym_res['F'] = run_block(symbol, df, f"{symbol} F: 11-18, SL=100, N+2",
                                  sl_points=100, exit_n=2, hour_filter=(11, 18))

        all_results[symbol] = sym_res

    # ===== СВОДКА =====
    print("\n" + "=" * 110)
    print("СВОДКА: положительные конфигурации на ОБОИХ контрактах")
    print("=" * 110)

    z = all_results.get('SiZ6', {})
    u = all_results.get('SiU6', {})
    keys = list(z.keys())
    any_pos = False
    print(f"{'Config':<20} | {'SiZ6 PnL':>10} {'PF':>5} | {'SiU6 PnL':>10} {'PF':>5} | both+")
    for k in keys:
        rz = z.get(k); ru = u.get(k)
        if rz is None or ru is None:
            continue
        pz = rz['pnl']; pu = ru['pnl']
        both = "✅" if (pz > 0 and pu > 0) else ""
        if both:
            any_pos = True
        print(f"{k:<20} | {pz:>+10,.0f} {rz['pf']:>5.2f} | {pu:>+10,.0f} {ru['pf']:>5.2f} | {both}")

    if not any_pos:
        print("\n⚠️ Ни одна конфигурация A-F не дала плюс на ОБОИХ контрактах.")
    else:
        print("\n✅ Есть конфигурации с плюсом на обоих контрактах — см. выше.")

    print("\n✅ Готово. В БД ничего не записано.")
