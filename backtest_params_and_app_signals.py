"""
E: параметрическая чувствительность теста 4 (THR × YUR_THR × TP/SL)
F: standalone-прогон сигналов из таблиц app.py
G: AND-комбинация лучших сигналов с тестом 4
Только чтение БД. app.py не трогаем.
"""
import sqlite3
import pandas as pd

DB = 'futoi.db'
POINT_COST = 1
COMMISSION = 10
ACC_MAX = 5
CONTR_MIN = 700


def build_base_df(symbol):
    conn = sqlite3.connect(DB)
    df_fiz = pd.read_sql_query(
        "SELECT systime, pos_long_num, pos_short_num, pos_long, pos_short "
        "FROM futoi_data WHERE symbol=? AND clgroup='FIZ' ORDER BY systime",
        conn, params=(symbol,), parse_dates=['systime'])
    df_yur = pd.read_sql_query(
        "SELECT systime, pos_long, pos_short "
        "FROM futoi_data WHERE symbol=? AND clgroup='YUR' ORDER BY systime",
        conn, params=(symbol,), parse_dates=['systime'])
    df_candles = pd.read_sql_query(
        "SELECT begin, open, high, low, close, volume "
        "FROM candles_cache WHERE symbol=? AND period='5min' ORDER BY begin",
        conn, params=(symbol,), parse_dates=['begin'])
    conn.close()
    if df_fiz.empty or df_candles.empty:
        return pd.DataFrame()
    df_fiz = df_fiz.set_index('systime').resample('5min').last().dropna().reset_index()
    df_fiz['delta_long'] = df_fiz['pos_long_num'].diff()
    df_fiz['delta_long_contracts'] = df_fiz['pos_long'].diff()
    df_fiz['delta_short'] = df_fiz['pos_short_num'].diff()
    df_fiz['delta_short_contracts'] = df_fiz['pos_short'].diff()
    df_yur = df_yur.set_index('systime').resample('5min').last().dropna().reset_index()
    df_yur['delta_long_y'] = df_yur['pos_long'].diff()
    df_yur['delta_short_y'] = df_yur['pos_short'].diff()
    df = df_candles.merge(
        df_fiz[['systime','delta_long','delta_short','delta_long_contracts','delta_short_contracts']],
        left_on='begin', right_on='systime', how='left').drop(columns=['systime'])
    df = df.merge(
        df_yur[['systime','delta_long_y','delta_short_y']],
        left_on='begin', right_on='systime', how='left').drop(columns=['systime'])
    df = df.fillna(0)
    df = df[(df['begin'].dt.hour >= 11) & (df['begin'].dt.hour < 18)].copy()
    df['ema50'] = df['close'].ewm(span=50, adjust=False).mean()
    df['vol_ma20'] = df['volume'].rolling(20).mean()
    return df


def add_signals_test4(df, thresh=100, yur_thr=200):
    df = df.copy()
    df['signal_short_base'] = ((df['delta_long'] > thresh) &
        (df['delta_long_contracts'] >= 1.5 * df['delta_long'])).astype(int)
    df['signal_long_base'] = ((df['delta_short'] > thresh) &
        (df['delta_short_contracts'].abs() >= 1.5 * df['delta_short'].abs())).astype(int)
    df['conc_short'] = ((df['delta_long'].abs() <= ACC_MAX) &
        (df['delta_long_contracts'] >= CONTR_MIN)).astype(int)
    df['conc_long'] = ((df['delta_short'].abs() <= ACC_MAX) &
        (df['delta_short_contracts'] >= CONTR_MIN)).astype(int)
    df['sig_short_base'] = ((df['signal_short_base'] == 1) | (df['conc_short'] == 1)).astype(int)
    df['sig_long_base'] = ((df['signal_long_base'] == 1) | (df['conc_long'] == 1)).astype(int)
    df['yur_against_short'] = (df['delta_long_y'] > yur_thr).astype(int)
    df['yur_against_long'] = (df['delta_short_y'] > yur_thr).astype(int)
    df['sig_short'] = ((df['sig_short_base'] == 1) & (df['yur_against_short'] == 1)).astype(int)
    df['sig_long'] = ((df['sig_long_base'] == 1) & (df['yur_against_long'] == 1)).astype(int)
    return df


def simple_backtest(df, tp, sl, commission=COMMISSION, slippage=0):
    if 'sig_long' not in df.columns or 'sig_short' not in df.columns:
        return None
    trades = []
    pos = None
    slip_cost = slippage * POINT_COST
    for _, r in df.iterrows():
        price, high, low = r['close'], r['high'], r['low']
        if pos is not None:
            if pos['type'] == 'SHORT':
                if low <= pos['tp']:
                    trades.append((pos['ep'] - pos['tp']) * POINT_COST - commission - slip_cost); pos = None
                elif high >= pos['sl']:
                    trades.append((pos['ep'] - pos['sl']) * POINT_COST - commission - slip_cost); pos = None
            else:
                if high >= pos['tp']:
                    trades.append((pos['tp'] - pos['ep']) * POINT_COST - commission - slip_cost); pos = None
                elif low <= pos['sl']:
                    trades.append((pos['sl'] - pos['ep']) * POINT_COST - commission - slip_cost); pos = None
        if pos is None:
            if r.get('sig_long') == 1:
                pos = {'type':'LONG','ep':price,'tp':price+tp,'sl':price-sl}
            elif r.get('sig_short') == 1:
                pos = {'type':'SHORT','ep':price,'tp':price-tp,'sl':price+sl}
    if len(trades) < 5:
        return None
    tdf = pd.Series(trades)
    w = tdf[tdf > 0].sum(); l = abs(tdf[tdf <= 0].sum())
    pf = w / l if l > 0 else float('inf')
    return {'trades': len(tdf), 'wr': (tdf > 0).mean() * 100,
            'pnl': tdf.sum(), 'pf': pf, 'avg': tdf.mean()}


def fmt(r):
    if r is None:
        return "   <5 сд"
    mark = "✅" if r['pnl'] > 0 else "❌"
    return f"{mark} {r['trades']:>3} сд WR {r['wr']:5.1f}% PnL {r['pnl']:+7,.0f}₽ PF {r['pf']:.2f}"


# ---------- E: PARAM GRID ----------
def run_e(symbol, df_base):
    print(f"\n{'='*100}\nE: PARAMETER GRID | {symbol} | TP=300/SL=150\n{'='*100}")
    print(f"{'THR':>4} {'YUR':>4} | {symbol}")
    results_by_cell = {}
    for thresh in (80, 100, 120):
        for yur_thr in (150, 200, 250):
            d = add_signals_test4(df_base, thresh, yur_thr)
            r = simple_backtest(d, 300, 150)
            results_by_cell[(thresh, yur_thr)] = r
            print(f"  {thresh:>3} {yur_thr:>4} | {fmt(r)}")
    return results_by_cell


def run_e_tpsl(symbol, df_base):
    print(f"\nE2: TP/SL sensitivity at THR=100, YUR_THR=200 | {symbol}")
    d = add_signals_test4(df_base, 100, 200)
    for tp, sl in [(200,100),(250,125),(300,150),(350,175)]:
        r = simple_backtest(d, tp, sl)
        print(f"  TP={tp}/SL={sl} | {fmt(r)}")


# ---------- F: APP.PY SIGNAL SOURCES ----------
def apply_signal_source(df, symbol, source):
    conn = sqlite3.connect(DB)
    df2 = df.copy()
    df2['sig_long'] = 0
    df2['sig_short'] = 0
    try:
        if source == 'divergence':
            t = pd.read_sql_query("SELECT bar_ts, div_type FROM divergence_events WHERE symbol=? ORDER BY bar_ts",
                                   conn, params=(symbol,), parse_dates=['bar_ts'])
            if t.empty: return None
            t = t.groupby(['bar_ts','div_type']).size().unstack(fill_value=0)
            t = (t > 0).astype(int).reset_index()
            df2 = df2.merge(t, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            if 'F_BUY_Y_SELL' in df2.columns:
                df2['sig_long'] = df2['F_BUY_Y_SELL'].fillna(0).astype(int)
            if 'F_SELL_Y_BUY' in df2.columns:
                df2['sig_short'] = df2['F_SELL_Y_BUY'].fillna(0).astype(int)
        elif source == 'absorption':
            t = pd.read_sql_query("SELECT bar_ts, abs_level FROM yur_absorption WHERE symbol=? AND abs_level IS NOT NULL ORDER BY bar_ts",
                                   conn, params=(symbol,), parse_dates=['bar_ts'])
            if t.empty: return None
            t_b = t[t['abs_level'].str.contains('BUY')][['bar_ts']].drop_duplicates(); t_b['_l'] = 1
            t_s = t[t['abs_level'].str.contains('SELL')][['bar_ts']].drop_duplicates(); t_s['_s'] = 1
            df2 = df2.merge(t_b, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            df2 = df2.merge(t_s, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            df2['sig_long'] = df2['_l'].fillna(0).astype(int)
            df2['sig_short'] = df2['_s'].fillna(0).astype(int)
        elif source == 'breakout':
            t = pd.read_sql_query("SELECT bar_ts, combo_type FROM breakout_combo WHERE symbol=? ORDER BY bar_ts",
                                   conn, params=(symbol,), parse_dates=['bar_ts'])
            if t.empty: return None
            t = t.groupby(['bar_ts','combo_type']).size().unstack(fill_value=0)
            t = (t > 0).astype(int).reset_index()
            df2 = df2.merge(t, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            if 'BREAK_UP' in df2.columns:
                df2['sig_long'] = df2['BREAK_UP'].fillna(0).astype(int)
            if 'BREAK_DOWN' in df2.columns:
                df2['sig_short'] = df2['BREAK_DOWN'].fillna(0).astype(int)
        elif source == 'squeeze':
            t = pd.read_sql_query("SELECT bar_ts, direction FROM squeeze_events WHERE symbol=? ORDER BY bar_ts",
                                   conn, params=(symbol,), parse_dates=['bar_ts'])
            if t.empty: return None
            t = t.groupby(['bar_ts','direction']).size().unstack(fill_value=0)
            t = (t > 0).astype(int).reset_index()
            df2 = df2.merge(t, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            if 'LONG' in df2.columns:
                df2['sig_long'] = df2['LONG'].fillna(0).astype(int)
            if 'SHORT' in df2.columns:
                df2['sig_short'] = df2['SHORT'].fillna(0).astype(int)
        elif source == 'trap':
            t = pd.read_sql_query("SELECT bar_ts, direction FROM trap_events WHERE symbol=? ORDER BY bar_ts",
                                   conn, params=(symbol,), parse_dates=['bar_ts'])
            if t.empty: return None
            t = t.groupby(['bar_ts','direction']).size().unstack(fill_value=0)
            t = (t > 0).astype(int).reset_index()
            df2 = df2.merge(t, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            if 'LONG' in df2.columns:
                df2['sig_long'] = df2['LONG'].fillna(0).astype(int)
            if 'SHORT' in df2.columns:
                df2['sig_short'] = df2['SHORT'].fillna(0).astype(int)
        elif source == 'yur_limit_abs':
            t = pd.read_sql_query("SELECT bar_ts, signal_type FROM yur_limit_absorption WHERE symbol=? ORDER BY bar_ts",
                                   conn, params=(symbol,), parse_dates=['bar_ts'])
            if t.empty: return None
            t = t.groupby(['bar_ts','signal_type']).size().unstack(fill_value=0)
            t = (t > 0).astype(int).reset_index()
            df2 = df2.merge(t, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            if 'YUR_LIMIT_BUY_ABSORPTION' in df2.columns:
                df2['sig_long'] = df2['YUR_LIMIT_BUY_ABSORPTION'].fillna(0).astype(int)
            if 'YUR_LIMIT_SELL_ABSORPTION' in df2.columns:
                df2['sig_short'] = df2['YUR_LIMIT_SELL_ABSORPTION'].fillna(0).astype(int)
        elif source in ('passive_v1','passive_v2','passive_v25','passive_v3'):
            t = pd.read_sql_query("SELECT bar_ts, z_v1, z_v2, z_v25, agree FROM legal_passive_estimate WHERE symbol=? ORDER BY bar_ts",
                                   conn, params=(symbol,), parse_dates=['bar_ts'])
            if t.empty: return None
            if source == 'passive_v1':
                z = t['z_v1']; sl = (z >= 2.0).astype(int); ss = (z <= -2.0).astype(int)
            elif source == 'passive_v2':
                z = t['z_v2']; sl = (z >= 2.0).astype(int); ss = (z <= -2.0).astype(int)
            elif source == 'passive_v25':
                z = t['z_v25']; sl = (z >= 2.0).astype(int); ss = (z <= -2.0).astype(int)
            else:
                z = (t['z_v1'] + t['z_v2']) / 2
                sl = ((t['agree'] == 1) & (z >= 2.0)).astype(int)
                ss = ((t['agree'] == 1) & (z <= -2.0)).astype(int)
            t2 = pd.DataFrame({'bar_ts': t['bar_ts'], '_l': sl, '_s': ss})
            df2 = df2.merge(t2, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            df2['sig_long'] = df2['_l'].fillna(0).astype(int)
            df2['sig_short'] = df2['_s'].fillna(0).astype(int)
        elif source == 'otc_strict':
            t = pd.read_sql_query("SELECT bar_ts, delta_oi FROM otc_suspect_events WHERE symbol=? AND otc_strict=1 ORDER BY bar_ts",
                                   conn, params=(symbol,), parse_dates=['bar_ts'])
            if t.empty: return None
            t2 = t.groupby('bar_ts').agg({'delta_oi':'sum'}).reset_index()
            t2['_l'] = (t2['delta_oi'] > 0).astype(int)
            t2['_s'] = (t2['delta_oi'] < 0).astype(int)
            df2 = df2.merge(t2[['bar_ts','_l','_s']], left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'], errors='ignore')
            df2['sig_long'] = df2['_l'].fillna(0).astype(int)
            df2['sig_short'] = df2['_s'].fillna(0).astype(int)
        elif source == 'yur_signal':
            f_l = df2['delta_long_contracts'].clip(lower=0)
            y_l = df2['delta_long_y'].clip(lower=0)
            den_l = f_l + y_l
            share_l = (y_l / den_l.replace(0, pd.NA) * 100).fillna(0)
            df2['sig_long'] = ((share_l > 50) & (df2['delta_long_y'] >= 1000)).astype(int)
            f_s = df2['delta_short_contracts'].clip(lower=0)
            y_s = df2['delta_short_y'].clip(lower=0)
            den_s = f_s + y_s
            share_s = (y_s / den_s.replace(0, pd.NA) * 100).fillna(0)
            df2['sig_short'] = ((share_s > 50) & (df2['delta_short_y'] >= 1000)).astype(int)
        else:
            return None
    except Exception as e:
        print(f"    ⚠️ {source}: {e}")
        return None
    finally:
        conn.close()
    if df2['sig_long'].sum() + df2['sig_short'].sum() == 0:
        return None
    return df2


APP_SOURCES = [
    'divergence','absorption','breakout','squeeze','trap',
    'yur_limit_abs','passive_v1','passive_v2','passive_v25','passive_v3',
    'otc_strict','yur_signal'
]


def run_f(symbol, df_base):
    print(f"\n{'='*100}\nF: APP.PY SIGNALS standalone | {symbol} | TP=300/SL=150\n{'='*100}")
    rows = {}
    for src in APP_SOURCES:
        d = apply_signal_source(df_base, symbol, src)
        if d is None:
            print(f"  {src:<15} | (нет данных или 0 сигналов)")
            rows[src] = None
            continue
        r = simple_backtest(d, 300, 150)
        print(f"  {src:<15} | {fmt(r)}")
        rows[src] = r
    return rows


# ---------- G: AND COMBINATIONS ----------
def run_g(symbol, df_base, f_results):
    print(f"\n{'='*100}\nG: test4 AND <signal> | {symbol} | TP=300/SL=150\n{'='*100}")
    d4 = add_signals_test4(df_base, 100, 200)
    for src, r_src in f_results.items():
        if r_src is None or r_src['pnl'] <= 0:
            continue
        d_src = apply_signal_source(df_base, symbol, src)
        if d_src is None:
            continue
        # AND: both test4 AND src must signal the same direction
        d4_sub = d4[['begin','sig_long','sig_short']].rename(columns={'sig_long':'t4_l','sig_short':'t4_s'})
        d_src_sub = d_src[['begin','sig_long','sig_short']].rename(columns={'sig_long':'s_l','sig_short':'s_s'})
        m = d4_sub.merge(d_src_sub, on='begin', how='inner')
        m['sig_long'] = (m['t4_l'] & m['s_l']).astype(int)
        m['sig_short'] = (m['t4_s'] & m['s_s']).astype(int)
        d_comb = d4[['begin','open','high','low','close','volume']].merge(m[['begin','sig_long','sig_short']], on='begin', how='left').fillna(0)
        r = simple_backtest(d_comb, 300, 150)
        print(f"  test4 AND {src:<15} | {fmt(r)}")


if __name__ == "__main__":
    print("=" * 100)
    print("E+F+G: параметрическая устойчивость теста 4 + сигналы app.py")
    print("=" * 100)

    for symbol in ('SiZ6','SiU6'):
        df_base = build_base_df(symbol)
        if df_base.empty:
            print(f"\n❌ {symbol}: нет данных\n"); continue
        print(f"\n[{symbol}] баров после 11-18: {len(df_base)}")
        run_e(symbol, df_base)
        run_e_tpsl(symbol, df_base)
        f_res = run_f(symbol, df_base)
        run_g(symbol, df_base, f_res)

    print("\n✅ Готово. В БД ничего не записано.")
