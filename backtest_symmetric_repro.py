"""
Воспроизведение и валидация SYMMETRIC_ANALYSIS.
P1: SiZ6, все 13 тестов, slip=0 (воспроизведение 1:1)
P1-slip: SiZ6, тест 4, slip=0/1/2
P2: SiU6, все 13 тестов, slip=0
P2-slip: SiU6, тест 4, slip=0/1/2
P3: SiZ6, walk-forward тест 4 (2 половины), slip=0/1/2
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
TP = 300
SL = 150


def load_and_build(symbol):
    conn = sqlite3.connect(DB)
    df_futoi = pd.read_sql_query("""
        SELECT systime, pos_long_num, pos_short_num, pos_long, pos_short
        FROM futoi_data WHERE symbol = ? AND clgroup = 'FIZ' ORDER BY systime
    """, conn, params=(symbol,), parse_dates=['systime'])
    df_yur = pd.read_sql_query("""
        SELECT systime, pos_long, pos_short
        FROM futoi_data WHERE symbol = ? AND clgroup = 'YUR' ORDER BY systime
    """, conn, params=(symbol,), parse_dates=['systime'])
    df_candles = pd.read_sql_query("""
        SELECT begin, open, high, low, close, volume
        FROM candles_cache WHERE symbol = ? AND period = '5min' ORDER BY begin
    """, conn, params=(symbol,), parse_dates=['begin'])
    conn.close()

    if df_futoi.empty or df_candles.empty:
        return pd.DataFrame()

    df_futoi = df_futoi.set_index('systime').resample('5min').last().dropna().reset_index()
    df_futoi['delta_long'] = df_futoi['pos_long_num'].diff()
    df_futoi['delta_long_contracts'] = df_futoi['pos_long'].diff()
    df_futoi['delta_short'] = df_futoi['pos_short_num'].diff()
    df_futoi['delta_short_contracts'] = df_futoi['pos_short'].diff()

    df_futoi['signal_short_base'] = ((df_futoi['delta_long'] > THRESHOLD) &
        (df_futoi['delta_long_contracts'] >= 1.5 * df_futoi['delta_long'])).astype(int)
    df_futoi['signal_long_base'] = ((df_futoi['delta_short'] > THRESHOLD) &
        (df_futoi['delta_short_contracts'] >= 1.5 * df_futoi['delta_short'])).astype(int)

    df_futoi['conc_short'] = ((df_futoi['delta_long'].abs() <= ACC_MAX) &
        (df_futoi['delta_long_contracts'] >= CONTR_MIN)).astype(int)
    df_futoi['conc_long'] = ((df_futoi['delta_short'].abs() <= ACC_MAX) &
        (df_futoi['delta_short_contracts'] >= CONTR_MIN)).astype(int)

    df_futoi['sig_short_base'] = ((df_futoi['signal_short_base'] == 1) | (df_futoi['conc_short'] == 1)).astype(int)
    df_futoi['sig_long_base'] = ((df_futoi['signal_long_base'] == 1) | (df_futoi['conc_long'] == 1)).astype(int)

    df_yur = df_yur.set_index('systime').resample('5min').last().dropna().reset_index()
    df_yur['delta_long_y'] = df_yur['pos_long'].diff()
    df_yur['delta_short_y'] = df_yur['pos_short'].diff()

    df = df_candles.merge(
        df_futoi[['systime', 'sig_short_base', 'sig_long_base', 'signal_short_base', 'signal_long_base',
                  'delta_long', 'delta_short', 'delta_long_contracts', 'delta_short_contracts']],
        left_on='begin', right_on='systime', how='left'
    ).merge(
        df_yur[['systime', 'delta_long_y', 'delta_short_y']],
        left_on='begin', right_on='systime', how='left'
    ).fillna(0)

    # Фильтр 11-18 (как в оригинале)
    df = df[(df['begin'].dt.hour >= 11) & (df['begin'].dt.hour < 18)].copy()

    df['ema50'] = df['close'].ewm(span=50).mean()
    df['ema200'] = df['close'].ewm(span=200).mean()
    df['trend_up'] = (df['ema50'] > df['ema200']).astype(int)
    df['trend_down'] = (df['ema50'] < df['ema200']).astype(int)
    df['above_ema50'] = (df['close'] > df['ema50']).astype(int)
    df['below_ema50'] = (df['close'] < df['ema50']).astype(int)

    df['div_long'] = ((df['delta_short'] > 50) & (df['delta_long_y'] > 200)).astype(int)
    df['div_short'] = ((df['delta_long'] > 50) & (df['delta_short_y'] > 200)).astype(int)

    df['vol_ma20'] = df['volume'].rolling(20).mean()
    df['high_volume'] = (df['volume'] > df['vol_ma20'] * 1.5).astype(int)

    df['atr'] = (df['high'] - df['low']).rolling(20).mean()
    df['high_volatility'] = (df['atr'] > df['atr'].quantile(0.7)).astype(int)
    df['low_volatility'] = (df['atr'] < df['atr'].quantile(0.3)).astype(int)

    df['strong_short'] = (df['delta_long_contracts'] > 1000).astype(int)
    df['strong_long'] = (df['delta_short_contracts'] > 1000).astype(int)

    df['yur_confirm_long'] = (df['delta_long_y'] > 200).astype(int)
    df['yur_confirm_short'] = (df['delta_short_y'] > 200).astype(int)
    df['yur_against_long'] = (df['delta_short_y'] > 200).astype(int)
    df['yur_against_short'] = (df['delta_long_y'] > 200).astype(int)

    return df


def run_backtest(df_test, tp, sl, point_cost, label, commission=10, slippage=0):
    """Оригинальная логика + slippage (default=0 = оригинал)."""
    trades = []
    position = None
    slip_cost = slippage * point_cost
    for _, row in df_test.iterrows():
        price, high, low = row['close'], row['high'], row['low']
        if position is not None:
            if position['type'] == 'SHORT':
                if low <= position['tp']:
                    trades.append((position['ep'] - position['tp']) * point_cost - commission - slip_cost)
                    position = None
                elif high >= position['sl']:
                    trades.append((position['ep'] - position['sl']) * point_cost - commission - slip_cost)
                    position = None
            else:
                if high >= position['tp']:
                    trades.append((position['tp'] - position['ep']) * point_cost - commission - slip_cost)
                    position = None
                elif low <= position['sl']:
                    trades.append((position['sl'] - position['ep']) * point_cost - commission - slip_cost)
                    position = None
        if position is None:
            if row.get('sig_long') == 1:
                position = {'type': 'LONG', 'ep': price, 'tp': price + tp, 'sl': price - sl}
            elif row.get('sig_short') == 1:
                position = {'type': 'SHORT', 'ep': price, 'tp': price - tp, 'sl': price + sl}

    if len(trades) < 5:
        return None
    tdf = pd.Series(trades)
    w = tdf[tdf > 0].sum()
    l = abs(tdf[tdf <= 0].sum())
    pf = w / l if l > 0 else float('inf')
    return {
        'label': label, 'trades': len(tdf), 'wr': (tdf > 0).mean() * 100,
        'pnl': tdf.sum(), 'pf': pf, 'avg': tdf.mean()
    }


def test4_only(df, slippage, label_suffix=""):
    """Только тест 4 (дивергенция Ф/Ю) — победитель SYMMETRIC_ANALYSIS."""
    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['yur_against_short'] == 1)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['yur_against_long'] == 1)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    return run_backtest(d, TP, SL, POINT_COST,
                        f"4. Дивергенция Ф/Ю{label_suffix}",
                        commission=COMMISSION, slippage=slippage)


def run_all_13(df, slippage=0):
    results = []
    df_base = df[(df['sig_short_base'] == 1) | (df['sig_long_base'] == 1)].copy()
    df_base['sig_short'] = df_base['sig_short_base']
    df_base['sig_long'] = df_base['sig_long_base']
    r = run_backtest(df_base, TP, SL, POINT_COST, "1. Базовая (без фильтров)", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['trend_down'] == 1)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['trend_up'] == 1)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "2. Шорты в даунтренде, Лонги в аптренде", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['above_ema50'] == 1)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['below_ema50'] == 1)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "3. Шорты выше EMA50, Лонги ниже EMA50", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    r = test4_only(df, slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['high_volume'] == 1)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['high_volume'] == 1)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "5. Высокий объём", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['high_volatility'] == 1)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['high_volatility'] == 1)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "6. Высокая волатильность", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['strong_short'] == 1)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['strong_long'] == 1)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "7. Сильный сигнал (>1000 контрактов)", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['yur_confirm_short'] == 1)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['yur_confirm_long'] == 1)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "8. Подтверждение юрлицами", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) &
        ((d['above_ema50'] == 1) | (d['yur_against_short'] == 1) | (d['strong_short'] == 1))).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) &
        ((d['below_ema50'] == 1) | (d['yur_against_long'] == 1) | (d['strong_long'] == 1))).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "9. Комбо: умные фильтры для обоих", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & ((d['above_ema50'] == 1) | (d['yur_against_short'] == 1))).astype(int)
    d['sig_long'] = 0
    d = d[d['sig_short'] == 1]
    r = run_backtest(d, TP, SL, POINT_COST, "10. Только шорты (с фильтрами)", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = 0
    d['sig_long'] = ((d['sig_long_base'] == 1) & ((d['below_ema50'] == 1) | (d['yur_against_long'] == 1))).astype(int)
    d = d[d['sig_long'] == 1]
    r = run_backtest(d, TP, SL, POINT_COST, "11. Только лонги (с фильтрами)", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['trend_up'] == 0)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['trend_down'] == 0)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "12. Шорты НЕ в аптренде, Лонги НЕ в даунтренде", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    d = df.copy()
    d['sig_short'] = ((d['sig_short_base'] == 1) & (d['above_ema50'] == 1) & (d['yur_against_short'] == 1)).astype(int)
    d['sig_long'] = ((d['sig_long_base'] == 1) & (d['below_ema50'] == 1) & (d['yur_against_long'] == 1)).astype(int)
    d = d[(d['sig_short'] == 1) | (d['sig_long'] == 1)]
    r = run_backtest(d, TP, SL, POINT_COST, "13. Строгий: EMA + дивергенция", commission=COMMISSION, slippage=slippage)
    if r: results.append(r)

    return results


def print_table(results, title):
    print(f"\n--- {title} ---")
    if not results:
        print("  ⚠️ Нет результатов")
        return
    results_sorted = sorted(results, key=lambda x: x['pf'], reverse=True)
    for i, r in enumerate(results_sorted):
        mark = "✅" if r['pnl'] > 0 else "❌"
        print(f"  {mark} {r['label']:<45} | {r['trades']:>3} сд | WR {r['wr']:5.1f}% | "
              f"PnL {r['pnl']:+7,.0f}₽ | PF {r['pf']:.2f}")


def find_result(results, label_prefix):
    for r in results:
        if r['label'].startswith(label_prefix):
            return r
    return None


if __name__ == "__main__":
    print("=" * 100)
    print("P1-P3: Воспроизведение SYMMETRIC_ANALYSIS + slippage + walk-forward")
    print("=" * 100)

    # ---------- P1: SiZ6, все 13, slip=0 ----------
    print("\n" + "#" * 100)
    print("# P1: SiZ6 — воспроизведение 1:1 (slip=0)")
    print("#" * 100)
    df_z = load_and_build("SiZ6")
    if df_z.empty:
        print("❌ SiZ6: пустой датафрейм")
    else:
        print(f"SiZ6: {len(df_z)} баров после фильтра 11-18")
        res_p1 = run_all_13(df_z, slippage=0)
        print_table(res_p1, "P1: SiZ6, slip=0")
        t4_p1 = find_result(res_p1, "4. Дивергенция")
        if t4_p1:
            print(f"\n🎯 Тест 4 SiZ6 slip=0: {t4_p1['trades']} сд, WR {t4_p1['wr']:.1f}%, PnL {t4_p1['pnl']:+,.0f}₽, PF {t4_p1['pf']:.2f}")
            print(f"   Ожидалось по вашему выводу: 37 сд, WR 51.4%, PnL +2630₽, PF 1.91")
            match = (t4_p1['trades'] == 37 and abs(t4_p1['pnl'] - 2630) < 100)
            print(f"   {'✅ СОВПАДАЕТ' if match else '⚠️ НЕ СОВПАДАЕТ (данные обновились)'}")

    # ---------- P1-slip: SiZ6 тест 4, slip=0/1/2 ----------
    if not df_z.empty:
        print("\n" + "#" * 100)
        print("# P1-slip: SiZ6 тест 4 — чувствительность к проскальзыванию")
        print("#" * 100)
        for sl_p in (0, 1, 2):
            r = test4_only(df_z, slippage=sl_p, label_suffix=f" slip={sl_p}")
            if r:
                ok = "✅" if r['pnl'] > 0 else "❌"
                print(f"  {ok} slip={sl_p}: {r['trades']} сд, WR {r['wr']:.1f}%, PnL {r['pnl']:+,.0f}₽, PF {r['pf']:.2f}")
            else:
                print(f"  ⚠️ slip={sl_p}: <5 сделок")

    # ---------- P2: SiU6, все 13, slip=0 ----------
    print("\n" + "#" * 100)
    print("# P2: SiU6 — out-of-sample (slip=0)")
    print("#" * 100)
    df_u = load_and_build("SiU6")
    if df_u.empty:
        print("❌ SiU6: пустой датафрейм")
    else:
        print(f"SiU6: {len(df_u)} баров после фильтра 11-18")
        res_p2 = run_all_13(df_u, slippage=0)
        print_table(res_p2, "P2: SiU6, slip=0")
        t4_p2 = find_result(res_p2, "4. Дивергенция")
        if t4_p2:
            print(f"\n🎯 Тест 4 SiU6 slip=0: {t4_p2['trades']} сд, WR {t4_p2['wr']:.1f}%, PnL {t4_p2['pnl']:+,.0f}₽, PF {t4_p2['pf']:.2f}")
            print(f"   {'✅ Положительный PnL' if t4_p2['pnl'] > 0 else '❌ Отрицательный PnL — стратегия не выжила out-of-sample'}")

    # ---------- P2-slip: SiU6 тест 4, slip=0/1/2 ----------
    if not df_u.empty:
        print("\n" + "#" * 100)
        print("# P2-slip: SiU6 тест 4 — чувствительность к проскальзыванию")
        print("#" * 100)
        for sl_p in (0, 1, 2):
            r = test4_only(df_u, slippage=sl_p, label_suffix=f" slip={sl_p}")
            if r:
                ok = "✅" if r['pnl'] > 0 else "❌"
                print(f"  {ok} slip={sl_p}: {r['trades']} сд, WR {r['wr']:.1f}%, PnL {r['pnl']:+,.0f}₽, PF {r['pf']:.2f}")
            else:
                print(f"  ⚠️ slip={sl_p}: <5 сделок")

    # ---------- P3: walk-forward SiZ6 тест 4 ----------
    if not df_z.empty:
        print("\n" + "#" * 100)
        print("# P3: SiZ6 walk-forward тест 4 (по времени, 2 половины)")
        print("#" * 100)
        mid = df_z['begin'].quantile(0.5)
        print(f"Разделитель: {mid}")
        df_first = df_z[df_z['begin'] < mid]
        df_second = df_z[df_z['begin'] >= mid]
        print(f"1-я половина: {len(df_first)} баров | 2-я половина: {len(df_second)} баров")

        for sl_p in (0, 1, 2):
            print(f"\n  --- slip={sl_p} ---")
            r1 = test4_only(df_first, slippage=sl_p, label_suffix=f" slip={sl_p} 1st half")
            r2 = test4_only(df_second, slippage=sl_p, label_suffix=f" slip={sl_p} 2nd half")
            for tag, rr in (("1st half", r1), ("2nd half", r2)):
                if rr:
                    ok = "✅" if rr['pnl'] > 0 else "❌"
                    print(f"    {ok} {tag}: {rr['trades']} сд, WR {rr['wr']:.1f}%, PnL {rr['pnl']:+,.0f}₽, PF {rr['pf']:.2f}")
                else:
                    print(f"    ⚠️ {tag}: <5 сделок")

    print("\n✅ Все прогоны завершены. В БД ничего не записано.")
    print("Критерий 'успеха': положительный PnL в P1 (slip=0), P2 (slip=0) И обеих половинах P3.")
