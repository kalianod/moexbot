"""
Variant 4: месячная разбивка PnL теста 4 (SiZ6 / SiU6)
Variant 1: режимные фильтры для WF-провала
Формула теста 4 — как в backtest_test4_final.py (БЕЗ .abs() в long-ветке, проверка TP/SL на каждом баре).
Только чтение БД. app.py не трогаем.
"""
import sqlite3
import pandas as pd

DB = 'futoi.db'
POINT_COST = 1
COMMISSION = 10
ACC_MAX = 5
CONTR_MIN = 700
THRESHOLD = 100
YUR_THR = 200
TP = 300
SL = 150
HOUR_FROM, HOUR_TO = 11, 18
MIN_N_PER_CELL = 8   # минимум сделок в ячейке, иначе помечаем как шум


def build_base(symbol):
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
    df = df.fillna(0)
    df = df[(df['begin'].dt.hour >= HOUR_FROM) & (df['begin'].dt.hour < HOUR_TO)].copy()
    return df.reset_index(drop=True)


def add_signals_and_regime(df):
    df = df.copy()
    # Тест 4 base signals
    df['signal_short_base'] = ((df['delta_long'] > THRESHOLD) &
        (df['delta_long_contracts'] >= 1.5 * df['delta_long'])).astype(int)
    df['signal_long_base'] = ((df['delta_short'] > THRESHOLD) &
        (df['delta_short_contracts'] >= 1.5 * df['delta_short'])).astype(int)
    df['conc_short'] = ((df['delta_long'].abs() <= ACC_MAX) &
        (df['delta_long_contracts'] >= CONTR_MIN)).astype(int)
    df['conc_long'] = ((df['delta_short'].abs() <= ACC_MAX) &
        (df['delta_short_contracts'] >= CONTR_MIN)).astype(int)
    df['sig_short_base'] = ((df['signal_short_base'] == 1) | (df['conc_short'] == 1)).astype(int)
    df['sig_long_base'] = ((df['signal_long_base'] == 1) | (df['conc_long'] == 1)).astype(int)
    df['yur_against_short'] = (df['delta_long_y'] > YUR_THR).astype(int)
    df['yur_against_long'] = (df['delta_short_y'] > YUR_THR).astype(int)
    df['sig_short'] = ((df['sig_short_base'] == 1) & (df['yur_against_short'] == 1)).astype(int)
    df['sig_long'] = ((df['sig_long_base'] == 1) & (df['yur_against_long'] == 1)).astype(int)

    # Режимные признаки
    df['ema50'] = df['close'].ewm(span=50, adjust=False).mean()
    df['ema200'] = df['close'].ewm(span=200, adjust=False).mean()
    df['trend_up'] = (df['ema50'] > df['ema200']).astype(int)
    df['above_ema200'] = (df['close'] > df['ema200']).astype(int)
    df['atr'] = (df['high'] - df['low']).rolling(20).mean()
    df['atr_med'] = df['atr'].rolling(200, min_periods=50).median()
    df['high_vol'] = (df['atr'] > df['atr_med']).astype(int)
    df['vol_ma'] = df['volume'].rolling(20).mean()
    df['high_volume'] = (df['volume'] > df['vol_ma']).astype(int)
    df['bar_range'] = df['high'] - df['low']
    df['bar_range_med'] = df['bar_range'].rolling(200, min_periods=50).median()
    df['wide_bar'] = (df['bar_range'] > df['bar_range_med']).astype(int)
    df['short_roll'] = df['sig_short'].rolling(100, min_periods=10).sum()
    df['long_roll'] = df['sig_long'].rolling(100, min_periods=10).sum()
    df['long_dominant'] = (df['long_roll'] > df['short_roll']).astype(int)
    return df


def backtest_with_tags(df, tp=TP, sl=SL):
    trades = []
    pos = None
    for _, r in df.iterrows():
        price, high, low = r['close'], r['high'], r['low']
        if pos is not None:
            if pos['type'] == 'SHORT':
                if low <= pos['tp']:
                    pos['pnl'] = (pos['ep'] - pos['tp']) * POINT_COST - COMMISSION
                    pos['reason'] = 'TP'
                    trades.append(pos); pos = None
                elif high >= pos['sl']:
                    pos['pnl'] = (pos['ep'] - pos['sl']) * POINT_COST - COMMISSION
                    pos['reason'] = 'SL'
                    trades.append(pos); pos = None
            else:
                if high >= pos['tp']:
                    pos['pnl'] = (pos['tp'] - pos['ep']) * POINT_COST - COMMISSION
                    pos['reason'] = 'TP'
                    trades.append(pos); pos = None
                elif low <= pos['sl']:
                    pos['pnl'] = (pos['sl'] - pos['ep']) * POINT_COST - COMMISSION
                    pos['reason'] = 'SL'
                    trades.append(pos); pos = None
        if pos is None:
            if r['sig_long'] == 1:
                pos = {'type':'LONG','ep':price,'et':r['begin'],'tp':price+tp,'sl':price-sl,
                       'tag_trend_up': r['trend_up'],'tag_above_ema200': r['above_ema200'],
                       'tag_high_vol': r['high_vol'],'tag_high_volume': r['high_volume'],
                       'tag_wide_bar': r['wide_bar'],'tag_long_dominant': r['long_dominant'],
                       'signal_kind': _kind(r, 'LONG')}
            elif r['sig_short'] == 1:
                pos = {'type':'SHORT','ep':price,'et':r['begin'],'tp':price-tp,'sl':price+sl,
                       'tag_trend_up': r['trend_up'],'tag_above_ema200': r['above_ema200'],
                       'tag_high_vol': r['high_vol'],'tag_high_volume': r['high_volume'],
                       'tag_wide_bar': r['wide_bar'],'tag_long_dominant': r['long_dominant'],
                       'signal_kind': _kind(r, 'SHORT')}
    return pd.DataFrame(trades)


def _kind(r, side):
    if side == 'SHORT':
        b = r.get('signal_short_base', 0); c = r.get('conc_short', 0)
    else:
        b = r.get('signal_long_base', 0); c = r.get('conc_long', 0)
    if b == 1 and c == 1: return 'both'
    if b == 1: return 'base'
    if c == 1: return 'conc'
    return 'unknown'


def stats(t):
    if t is None or t.empty:
        return {'n': 0, 'pnl': 0, 'wr': 0, 'pf': 0}
    s = t['pnl']
    w = s[s > 0].sum(); l = abs(s[s <= 0].sum())
    pf = w / l if l > 0 else float('inf')
    return {'n': len(t), 'pnl': s.sum(), 'wr': (s > 0).mean() * 100, 'pf': pf}


def fmt_st(m, label=""):
    mark = "✅" if m['pnl'] > 0 else "❌"
    n_tag = "" if m['n'] >= MIN_N_PER_CELL else " ⚠️n<8"
    return f"{mark} {label:<18} {m['n']:>3} сд | WR {m['wr']:5.1f}% | PnL {m['pnl']:+7,.0f}₽ | PF {m['pf']:4.2f}{n_tag}"


TAGS = ['tag_trend_up','tag_above_ema200','tag_high_vol','tag_high_volume',
        'tag_wide_bar','tag_long_dominant']


def run_variant4(trades, symbol):
    """Месячная разбивка."""
    print(f"\n--- V4: месячная разбивка | {symbol} ---")
    if trades.empty:
        print("  нет сделок"); return
    t = trades.copy()
    t['month'] = t['et'].dt.to_period('M')
    print(f"  {'Month':<10} | {'ALL':<10} | {'LONG':<22} | {'SHORT':<22}")
    for m in sorted(t['month'].unique()):
        mt = t[t['month'] == m]
        sa = stats(mt)
        sl_ = stats(mt[mt['type']=='LONG'])
        ss = stats(mt[mt['type']=='SHORT'])
        def f(s): return f"{s['pnl']:+6,.0f}₽/{s['n']:>2}/{s['wr']:>4.0f}%"
        print(f"  {str(m):<10} | {sa['pnl']:+7,.0f}₽ ({sa['n']:>2}) | "
              f"{f(sl_):<22} | {f(ss):<22}")


def run_variant1(trades, symbol):
    """Разбивка по фильтрам на каждой половине. Возвращает dict для cross-contract сводки."""
    if trades.empty:
        return {}
    mid = trades['et'].quantile(0.5)
    h1 = trades[trades['et'] < mid]
    h2 = trades[trades['et'] >= mid]

    print(f"\n--- V1: режимные фильтры | {symbol} ---")
    print(f"  Разделитель: {mid}")
    print(f"  h1: {len(h1)} сд (PnL {h1['pnl'].sum():+,.0f}₽) | h2: {len(h2)} сд (PnL {h2['pnl'].sum():+,.0f}₽)")

    results = {}  # {tag: {'h1_on', 'h1_off', 'h2_on', 'h2_off'}}
    for tag in TAGS:
        r = {}
        for h_name, h in (('h1', h1), ('h2', h2)):
            on = h[h[tag] == 1]
            off = h[h[tag] == 0]
            r[f'{h_name}_on'] = stats(on)
            r[f'{h_name}_off'] = stats(off)
        results[tag] = r

    # Печать компактной матрицы
    print(f"\n  {'Tag':<22} | {'h1 on (n,PnL)':<20} | {'h1 off':<20} | {'h2 on':<20} | {'h2 off':<20}")
    for tag, r in results.items():
        def s(k): return f"{r[k]['pnl']:+7,.0f}₽ n={r[k]['n']:>2}"
        print(f"  {tag:<22} | {s('h1_on'):<20} | {s('h1_off'):<20} | {s('h2_on'):<20} | {s('h2_off'):<20}")

    # Разбивка по типу сигнала
    print(f"\n  --- Разбивка по signal_kind ---")
    for kind in trades['signal_kind'].unique():
        kt = trades[trades['signal_kind'] == kind]
        kt_h1 = kt[kt['et'] < mid]; kt_h2 = kt[kt['et'] >= mid]
        s_all = stats(kt); s_h1 = stats(kt_h1); s_h2 = stats(kt_h2)
        print(f"    {kind:<8} | ALL {s_all['pnl']:+7,.0f}₽ n={s_all['n']:>2} | "
              f"h1 {s_h1['pnl']:+6,.0f}₽ n={s_h1['n']:>2} | h2 {s_h2['pnl']:+6,.0f}₽ n={s_h2['n']:>2}")

    return results


def cross_contract_check(all_results):
    """Ищем фильтры, где 'on' сторона положительна в ОБЕИХ половинах на ОБОИХ контрактах."""
    print("\n" + "=" * 110)
    print("CROSS-CONTRACT: фильтры, при которых 'on' сторона положительна в обеих половинах на обоих контрактах")
    print("=" * 110)
    if 'SiZ6' not in all_results or 'SiU6' not in all_results:
        print("⚠️ нет данных по обоим контрактам"); return

    found = []
    for tag in TAGS:
        rz = all_results['SiZ6'].get(tag, {})
        ru = all_results['SiU6'].get(tag, {})
        if not rz or not ru: continue
        # Проверяем только 'on' сторону
        checks = {
            'SiZ6 h1_on': rz['h1_on']['pnl'] > 0 and rz['h1_on']['n'] >= MIN_N_PER_CELL,
            'SiZ6 h2_on': rz['h2_on']['pnl'] > 0 and rz['h2_on']['n'] >= MIN_N_PER_CELL,
            'SiU6 h1_on': ru['h1_on']['pnl'] > 0 and ru['h1_on']['n'] >= MIN_N_PER_CELL,
            'SiU6 h2_on': ru['h2_on']['pnl'] > 0 and ru['h2_on']['n'] >= MIN_N_PER_CELL,
        }
        passed = sum(1 for v in checks.values() if v)
        mark = "✅✅" if passed == 4 else ("✅" if passed >= 2 else "  ")
        found.append((tag, passed, checks, rz, ru))
        print(f"\n  {mark} {tag}: пройдено {passed}/4")
        for k, v in checks.items():
            print(f"      {'✅' if v else '❌'} {k}")

    winners = [x for x in found if x[1] == 4]
    print(f"\n  ИТОГО фильтров с полным прохождением (4/4): {len(winners)}")
    if winners:
        print(f"  ⚠️ ВНИМАНИЕ: при 6 фильтрах × 2 половины × 2 контракта = 24 проверки,")
        print(f"     вероятность случайно получить 4/4 для хотя бы одного фильтра ~ {1 - (15/16)**24:.0%}")
        print(f"     Это НЕ значит, что фильтр не работает — это значит, что нужен forward-тест.")
        for w in winners:
            print(f"     - {w[0]}")


if __name__ == "__main__":
    print("=" * 110)
    print("V4 (месяцы) + V1 (режимные фильтры) для теста 4")
    print("=" * 110)

    all_data = {}
    all_trades = {}

    for symbol in ('SiZ6', 'SiU6'):
        df_base = build_base(symbol)
        if df_base.empty:
            print(f"\n❌ {symbol}: нет данных"); continue
        df = add_signals_and_regime(df_base)
        trades = backtest_with_tags(df)
        all_data[symbol] = df
        all_trades[symbol] = trades
        print(f"\n[{symbol}] баров: {len(df)} | сделок: {len(trades)} | "
              f"PnL {trades['pnl'].sum():+,.0f}₽ | WR {(trades['pnl']>0).mean()*100:.1f}%")

    # V4: месяцы
    print("\n" + "#" * 110)
    print("# V4: МЕСЯЧНАЯ РАЗБИВКА")
    print("#" * 110)
    for symbol in ('SiZ6', 'SiU6'):
        if symbol in all_trades:
            run_variant4(all_trades[symbol], symbol)

    # V1: режимные фильтры
    print("\n" + "#" * 110)
    print("# V1: РЕЖИМНЫЕ ФИЛЬТРЫ")
    print("#" * 110)
    regime_results = {}
    for symbol in ('SiZ6', 'SiU6'):
        if symbol in all_trades:
            regime_results[symbol] = run_variant1(all_trades[symbol], symbol)

    # Cross-check
    cross_contract_check(regime_results)

    print("\n" + "=" * 110)
    print("ИНТЕРПРЕТАЦИЯ:")
    print(" - V4 показывает, плюс во всех месяцах или только в одном (режимность).")
    print(" - V1 показывает, есть ли фильтр, который делает плюс в ОБЕИХ половинах.")
    print(" - Если найден фильтр с 4/4 — это КАНДИДАТ, не доказательство.")
    print("   Нужен forward-тест (paper) на новых данных.")
    print("=" * 110)
    print("\n✅ Готово. В БД ничего не записано.")
