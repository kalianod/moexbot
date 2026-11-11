"""
ФИНАЛЬНАЯ ВАЛИДАЦИЯ ТЕСТА 4 (дивергенция Ф/Ю).
Формула — 1:1 как в оригинальном SYMMETRIC_ANALYSIS (БЕЗ .abs() в long-ветке).
Проверяем: воспроизведение, устойчивость THR/YUR_THR, устойчивость TP/SL,
walk-forward, чувствительность к проскальзыванию.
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


def build_base(symbol):
    """FIZ + YUR + свечи, без сигналов, с фильтром 11-18. Возвращает df."""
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


def add_signals(df, thresh=THRESHOLD, yur_thr=YUR_THR):
    """
    Оригинальная формула SYMMETRIC_ANALYSIS.
    ВАЖНО: long-ветка БЕЗ .abs() (как в исходнике; в прошлом прогоне E был баг).
    """
    df = df.copy()
    df['signal_short_base'] = ((df['delta_long'] > thresh) &
        (df['delta_long_contracts'] >= 1.5 * df['delta_long'])).astype(int)
    # БЕЗ .abs() — как в оригинале
    df['signal_long_base'] = ((df['delta_short'] > thresh) &
        (df['delta_short_contracts'] >= 1.5 * df['delta_short'])).astype(int)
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


def backtest(df, tp=TP, sl=SL, slippage=0):
    """Оригинальный бэктест SYMMETRIC_ANALYSIS + slip (default=0)."""
    trades = []
    pos = None
    slip_cost = slippage * POINT_COST
    for _, r in df.iterrows():
        price, high, low = r['close'], r['high'], r['low']
        if pos is not None:
            if pos['type'] == 'SHORT':
                if low <= pos['tp']:
                    trades.append({'type':'SHORT','entry':pos['ep'],'exit':pos['tp'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':'TP','pnl':(pos['ep']-pos['tp'])*POINT_COST - COMMISSION - slip_cost})
                    pos = None
                elif high >= pos['sl']:
                    trades.append({'type':'SHORT','entry':pos['ep'],'exit':pos['sl'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':'SL','pnl':(pos['ep']-pos['sl'])*POINT_COST - COMMISSION - slip_cost})
                    pos = None
            else:
                if high >= pos['tp']:
                    trades.append({'type':'LONG','entry':pos['ep'],'exit':pos['tp'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':'TP','pnl':(pos['tp']-pos['ep'])*POINT_COST - COMMISSION - slip_cost})
                    pos = None
                elif low <= pos['sl']:
                    trades.append({'type':'LONG','entry':pos['ep'],'exit':pos['sl'],
                                   'entry_time':pos['et'],'exit_time':r['begin'],
                                   'reason':'SL','pnl':(pos['sl']-pos['ep'])*POINT_COST - COMMISSION - slip_cost})
                    pos = None
        if pos is None:
            if r['sig_long'] == 1:
                pos = {'type':'LONG','ep':price,'et':r['begin'],'tp':price+tp,'sl':price-sl}
            elif r['sig_short'] == 1:
                pos = {'type':'SHORT','ep':price,'et':r['begin'],'tp':price-tp,'sl':price+sl}
    return pd.DataFrame(trades)


def metrics(t):
    if t is None or t.empty:
        return None
    s = t['pnl']
    w = s[s > 0].sum(); l = abs(s[s <= 0].sum())
    pf = w / l if l > 0 else float('inf')
    eq = s.cumsum(); dd = (eq - eq.cummax()).min()
    return {'trades': len(t), 'wr': (s > 0).mean() * 100, 'pnl': s.sum(),
            'pf': pf, 'dd': dd,
            'long_n': (t['type']=='LONG').sum(), 'short_n': (t['type']=='SHORT').sum()}


def fmt(m, mark=True):
    if m is None:
        return "нет сделок"
    s = "✅" if m['pnl'] > 0 else "❌"
    prefix = f"{s} " if mark else ""
    return (f"{prefix}{m['trades']:>3} сд | WR {m['wr']:5.1f}% | "
            f"PnL {m['pnl']:+7,.0f}₽ | PF {m['pf']:4.2f} | DD {m['dd']:+6,.0f}₽")


def run_repro(symbol, df_base):
    """R: воспроизведение оригинального результата."""
    df = add_signals(df_base, THRESHOLD, YUR_THR)
    m = metrics(backtest(df, TP, SL, slippage=0))
    return m


def run_e(df_base):
    """E: grid THR × YUR_THR при TP=300/SL=150."""
    res = {}
    for thresh in (80, 100, 120):
        for yur_thr in (150, 200, 250):
            df = add_signals(df_base, thresh, yur_thr)
            m = metrics(backtest(df, TP, SL, slippage=0))
            res[(thresh, yur_thr)] = m
    return res


def run_e2(df_base):
    """E2: grid TP/SL при THR=100, YUR_THR=200."""
    res = {}
    df = add_signals(df_base, THRESHOLD, YUR_THR)
    for tp, sl in [(200,100), (250,125), (300,150), (350,175)]:
        m = metrics(backtest(df, tp, sl, slippage=0))
        res[(tp, sl)] = m
    return res


def run_wf(df_base):
    """WF: walk-forward по времени, 2 половины."""
    df = add_signals(df_base, THRESHOLD, YUR_THR)
    if df.empty:
        return None, None
    mid = df['begin'].quantile(0.5)
    df1 = df[df['begin'] < mid]
    df2 = df[df['begin'] >= mid]
    m1 = metrics(backtest(df1, TP, SL, slippage=0))
    m2 = metrics(backtest(df2, TP, SL, slippage=0))
    return (m1, m2, mid)


def run_slip(df_base):
    """SLIP: 0/1/2 на базовой конфигурации."""
    df = add_signals(df_base, THRESHOLD, YUR_THR)
    res = {}
    for sl_p in (0, 1, 2):
        m = metrics(backtest(df, TP, SL, slippage=sl_p))
        res[sl_p] = m
    return res


if __name__ == "__main__":
    print("=" * 110)
    print("ФИНАЛЬНАЯ ВАЛИДАЦИЯ ТЕСТА 4 (дивергенция Ф/Ю) — формула БЕЗ .abs() как в SYMMETRIC_ANALYSIS")
    print("=" * 110)

    data = {}
    for symbol in ('SiZ6', 'SiU6'):
        df_base = build_base(symbol)
        if df_base.empty:
            print(f"\n❌ {symbol}: нет данных\n"); continue
        data[symbol] = df_base
        print(f"\n[{symbol}] баров после 11-18: {len(df_base)} "
              f"| период {df_base['begin'].min()} — {df_base['begin'].max()}")

    # ================ R: ВОСПРОИЗВЕДЕНИЕ ================
    print("\n" + "#" * 110)
    print("# R: ВОСПРОИЗВЕДЕНИЕ (SiZ6, THR=100, YUR=200, TP=300, SL=150)")
    print("#" * 110)
    if 'SiZ6' in data:
        m = run_repro('SiZ6', data['SiZ6'])
        print(f"  Результат сейчас:  {fmt(m)}")
        print(f"  Ожидалось (P1):    37 сд | WR 51.4% | PnL +2,630₽ | PF 1.91")
        if m and m['trades'] == 37 and abs(m['pnl'] - 2630) < 50:
            print("  ✅ СОВПАДАЕТ 1:1")
        else:
            print("  ⚠️ РАСХОЖДЕНИЕ — данные или формула отличаются")

    # ================ E: GRID ================
    print("\n" + "#" * 110)
    print("# E: GRID THR × YUR_THR (TP=300/SL=150)")
    print("#" * 110)
    e_results = {}
    for symbol in ('SiZ6', 'SiU6'):
        if symbol not in data: continue
        print(f"\n[{symbol}]")
        res = run_e(data[symbol])
        e_results[symbol] = res
        print(f"  {'THR':>4} {'YUR':>4} | результат")
        for (thresh, yur_thr), m in res.items():
            print(f"  {thresh:>4} {yur_thr:>4} | {fmt(m)}")

    # Summary E — сколько положительны на обоих
    print(f"\n--- E: сводка по ячейкам (положительны на ОБОИХ контрактах) ---")
    if 'SiZ6' in e_results and 'SiU6' in e_results:
        both_pos = 0
        total = 0
        for k in e_results['SiZ6'].keys():
            mz = e_results['SiZ6'].get(k); mu = e_results['SiU6'].get(k)
            if mz is None or mu is None: continue
            total += 1
            if mz['pnl'] > 0 and mu['pnl'] > 0:
                both_pos += 1
        print(f"  {both_pos} из {total} ячеек положительны на обоих контрактах")

    # ================ E2: TP/SL ================
    print("\n" + "#" * 110)
    print("# E2: TP/SL sensitivity (THR=100, YUR=200)")
    print("#" * 110)
    e2_results = {}
    for symbol in ('SiZ6', 'SiU6'):
        if symbol not in data: continue
        print(f"\n[{symbol}]")
        res = run_e2(data[symbol])
        e2_results[symbol] = res
        for (tp, sl), m in res.items():
            print(f"  TP={tp}/SL={sl} | {fmt(m)}")

    # ================ WF: WALK-FORWARD ================
    print("\n" + "#" * 110)
    print("# WF: WALK-FORWARD (по времени, 2 половины)")
    print("#" * 110)
    wf_results = {}
    for symbol in ('SiZ6', 'SiU6'):
        if symbol not in data: continue
        print(f"\n[{symbol}]")
        m1, m2, mid = run_wf(data[symbol])
        wf_results[symbol] = (m1, m2)
        print(f"  Разделитель: {mid}")
        print(f"  1st half | {fmt(m1)}")
        print(f"  2nd half | {fmt(m2)}")

    # ================ SLIP ================
    print("\n" + "#" * 110)
    print("# SLIP: чувствительность к проскальзыванию")
    print("#" * 110)
    slip_results = {}
    for symbol in ('SiZ6', 'SiU6'):
        if symbol not in data: continue
        print(f"\n[{symbol}]")
        res = run_slip(data[symbol])
        slip_results[symbol] = res
        for sl_p, m in res.items():
            print(f"  slip={sl_p} | {fmt(m)}")

    # ================ ИТОГОВАЯ СВОДКА ================
    print("\n" + "=" * 110)
    print("ИТОГОВАЯ СВОДКА (критерий: положительный на ОБОИХ контрактах, обеих половинах, slip=2)")
    print("=" * 110)

    crit_base_z = slip_results.get('SiZ6', {}).get(0)
    crit_base_u = slip_results.get('SiU6', {}).get(0)
    crit_slip2_z = slip_results.get('SiZ6', {}).get(2)
    crit_slip2_u = slip_results.get('SiU6', {}).get(2)
    crit_wf1_z, crit_wf2_z = wf_results.get('SiZ6', (None, None))
    crit_wf1_u, crit_wf2_u = wf_results.get('SiU6', (None, None))

    checks = [
        ("SiZ6 base (slip=0) положителен", crit_base_z and crit_base_z['pnl'] > 0),
        ("SiU6 base (slip=0) положителен", crit_base_u and crit_base_u['pnl'] > 0),
        ("SiZ6 slip=2 положителен", crit_slip2_z and crit_slip2_z['pnl'] > 0),
        ("SiU6 slip=2 положителен", crit_slip2_u and crit_slip2_u['pnl'] > 0),
        ("SiZ6 1st half положителен", crit_wf1_z and crit_wf1_z['pnl'] > 0),
        ("SiZ6 2nd half положителен", crit_wf2_z and crit_wf2_z['pnl'] > 0),
        ("SiU6 1st half положителен", crit_wf1_u and crit_wf1_u['pnl'] > 0),
        ("SiU6 2nd half положителен", crit_wf2_u and crit_wf2_u['pnl'] > 0),
    ]
    passed = 0
    for name, ok in checks:
        print(f"  {'✅' if ok else '❌'} {name}")
        if ok: passed += 1
    print(f"\n  Пройдено: {passed} из {len(checks)}")

    if passed == len(checks):
        print("\n✅ Стратегия теста 4 выжила по всем критериям.")
    elif passed >= 6:
        print("\n⚠️ Стратегия выжила частично — часть критериев не выполнена. См. выше.")
    else:
        print("\n❌ Стратегия не выжила по большинству критериев.")

    print("\n✅ Готово. В БД ничего не записано.")
