"""
Диагностика btn_fiz_buy_plus / btn_fiz_sell_plus — гипотезы A–L
Только чтение БД. app.py не трогаем. В БД не пишем.
"""
import sqlite3
import pandas as pd

DB = '/home/kalian/moexbot/futoi.db'
POINT_COST = 1
COMMISSION = 10
TP_POINTS = 200
SL_POINTS = 100
FIZ_THRESHOLD = 50
DIV_THRESHOLD = 100   # для ручного расчёта (таблица div_events имеет свой порог)
SYMBOL = "SiZ6"
SYMBOL_OOS = "SiU6"


def load_raw(symbol):
    conn = sqlite3.connect(DB)
    fiz = pd.read_sql_query("""
        SELECT systime, pos_long_num, pos_short_num, pos_long, pos_short
        FROM futoi_data WHERE symbol = ? AND clgroup = 'FIZ' ORDER BY systime
    """, conn, params=(symbol,), parse_dates=['systime'])
    yur = pd.read_sql_query("""
        SELECT systime, pos_long, pos_short
        FROM futoi_data WHERE symbol = ? AND clgroup = 'YUR' ORDER BY systime
    """, conn, params=(symbol,), parse_dates=['systime'])
    candles = pd.read_sql_query("""
        SELECT begin, open, high, low, close, volume
        FROM candles_cache WHERE symbol = ? AND period = '5min' ORDER BY begin
    """, conn, params=(symbol,), parse_dates=['begin'])
    try:
        div = pd.read_sql_query("""
            SELECT bar_ts, div_type FROM divergence_events
            WHERE symbol = ? ORDER BY bar_ts
        """, conn, params=(symbol,), parse_dates=['bar_ts'])
    except Exception:
        div = pd.DataFrame(columns=['bar_ts','div_type'])
    conn.close()
    return fiz, yur, candles, div


def build_df(fiz, yur, candles, div, threshold, inverse=False):
    if fiz.empty or candles.empty:
        return pd.DataFrame(), []
    fiz = fiz.set_index('systime').resample('5min').last().dropna().reset_index()
    fiz['delta_long'] = fiz['pos_long_num'].diff()
    fiz['delta_long_contracts'] = fiz['pos_long'].diff()
    fiz['delta_short'] = fiz['pos_short_num'].diff()
    fiz['delta_short_contracts'] = fiz['pos_short'].diff()
    fiz['fiz_buy_plus'] = ((fiz['delta_long'] > threshold) &
                           (fiz['delta_long_contracts'] >= 1.5 * fiz['delta_long'])).fillna(False).astype(int)
    fiz['fiz_sell_plus'] = ((fiz['delta_short'] > threshold) &
                            (fiz['delta_short_contracts'].abs() >= 1.5 * fiz['delta_short'].abs())).fillna(False).astype(int)

    if inverse:
        fiz['sig_short'] = fiz['fiz_sell_plus']
        fiz['sig_long'] = fiz['fiz_buy_plus']
    else:
        fiz['sig_short'] = fiz['fiz_buy_plus']
        fiz['sig_long'] = fiz['fiz_sell_plus']

    df = candles.merge(
        fiz[['systime','sig_short','sig_long','delta_long','delta_short',
             'delta_long_contracts','delta_short_contracts']],
        left_on='begin', right_on='systime', how='left'
    ).drop(columns=['systime']).fillna(0)

    # YUR для ручного расчёта дивергенции
    if not yur.empty:
        yur = yur.set_index('systime').resample('5min').last().dropna().reset_index()
        yur['delta_long_y'] = yur['pos_long'].diff()
        yur['delta_short_y'] = yur['pos_short'].diff()
        df = df.merge(yur[['systime','delta_long_y','delta_short_y']],
                      left_on='begin', right_on='systime', how='left').drop(columns=['systime'])
    else:
        df['delta_long_y'] = 0
        df['delta_short_y'] = 0
    df[['delta_long_y','delta_short_y']] = df[['delta_long_y','delta_short_y']].fillna(0)

    # Ручная дивергенция (для сравнения с таблицей)
    df['div_manual_short'] = ((df['delta_long'] > 50) & (df['delta_short_y'] > DIV_THRESHOLD)).astype(int)
    df['div_manual_long']  = ((df['delta_short'] > 50) & (df['delta_long_y'] > DIV_THRESHOLD)).astype(int)

    # Дивергенция из таблицы: флаг по каждому типу
    div_cols = []
    if div is not None and not div.empty:
        dw = div.groupby(['bar_ts','div_type']).size().unstack(fill_value=0)
        dw = (dw > 0).astype(int).reset_index()
        dw = dw.rename(columns={c: f'tbl_{c}' for c in dw.columns if c != 'bar_ts'})
        div_cols = [c for c in dw.columns if c.startswith('tbl_')]
        df = df.merge(dw, left_on='begin', right_on='bar_ts', how='left').drop(columns=['bar_ts'])
        for c in div_cols:
            df[c] = df[c].fillna(0).astype(int)

    df['ema50'] = df['close'].ewm(span=50, adjust=False).mean()
    df['vol_ma20'] = df['volume'].rolling(20).mean()
    return df, div_cols


def backtest(df, tp=TP_POINTS, sl=SL_POINTS, commission=COMMISSION,
             hour_range=None, only_long=False, only_short=False,
             ema_filter=False, vol_filter=False,
             div_short_col=None, div_long_col=None):
    trades = []
    pos = None
    for _, r in df.iterrows():
        price, high, low = r['close'], r['high'], r['low']

        # MFE/MAE tracking
        if pos is not None:
            if pos['type'] == 'SHORT':
                pos['mfe'] = max(pos['mfe'], pos['ep'] - low)
                pos['mae'] = max(pos['mae'], high - pos['ep'])
            else:
                pos['mfe'] = max(pos['mfe'], high - pos['ep'])
                pos['mae'] = max(pos['mae'], pos['ep'] - low)

            if pos['type'] == 'SHORT':
                hit_tp = low <= pos['tp']; hit_sl = high >= pos['sl']
            else:
                hit_tp = high >= pos['tp']; hit_sl = low <= pos['sl']
            reason = 'TP' if hit_tp else ('SL' if hit_sl else None)
            if reason:
                exit_price = pos['tp'] if reason == 'TP' else pos['sl']
                pnl = ((pos['ep'] - exit_price) if pos['type'] == 'SHORT'
                       else (exit_price - pos['ep'])) * POINT_COST - commission
                trades.append({
                    'type': pos['type'], 'entry': pos['ep'], 'exit': exit_price,
                    'entry_time': pos['et'], 'exit_time': r['begin'],
                    'reason': reason, 'pnl': pnl,
                    'mfe': pos['mfe'], 'mae': pos['mae'],
                    'duration_min': (r['begin'] - pos['et']).total_seconds() / 60
                })
                pos = None

        # Entry
        if pos is None:
            if hour_range is not None and not (hour_range[0] <= r['begin'].hour < hour_range[1]):
                continue
            if vol_filter and not (pd.notna(r['vol_ma20']) and r['volume'] > 1.5 * r['vol_ma20']):
                continue

            short_ok = (r['sig_short'] == 1) and not only_long
            long_ok  = (r['sig_long'] == 1) and not only_short

            if short_ok:
                if div_short_col and (div_short_col not in df.columns or r[div_short_col] != 1):
                    short_ok = False
                elif ema_filter and not (price > r['ema50']):
                    short_ok = False
            if long_ok:
                if div_long_col and (div_long_col not in df.columns or r[div_long_col] != 1):
                    long_ok = False
                elif ema_filter and not (price < r['ema50']):
                    long_ok = False

            if short_ok:
                pos = {'type':'SHORT','ep':price,'et':r['begin'],
                       'tp':price - tp,'sl':price + sl,'mfe':0,'mae':0}
            elif long_ok:
                pos = {'type':'LONG','ep':price,'et':r['begin'],
                       'tp':price + tp,'sl':price - sl,'mfe':0,'mae':0}
    return pd.DataFrame(trades)


def report(name, t):
    print(f"\n=== {name} ===")
    if t.empty:
        print("⚠️ Нет сделок"); return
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


def run_all(symbol, inverse=False, label=""):
    fiz, yur, candles, div = load_raw(symbol)
    print(f"\n[{symbol}] FIZ={len(fiz)} YUR={len(yur)} Свечи={len(candles)} DivEvents={len(div)}")
    df, div_cols = build_df(fiz, yur, candles, div, FIZ_THRESHOLD, inverse=inverse)
    if df.empty:
        print("⚠️ Пустой датафрейм"); return
    print(f"  Сигналов: short={int(df['sig_short'].sum())}, long={int(df['sig_long'].sum())}")

    # BASE
    t_base = backtest(df)
    report(f"{label} БАЗА thr={FIZ_THRESHOLD} TP={TP_POINTS}/SL={SL_POINTS}", t_base)

    # B: сетка TP/SL
    print(f"\n[{label}] --- B: сетка TP/SL ---")
    for tp, sl in [(100,100),(150,75),(150,150),(100,50),(250,125),(300,150)]:
        report(f"{label} B TP={tp}/SL={sl}", backtest(df, tp=tp, sl=sl))

    # C: без комиссии
    report(f"{label} C без комиссии", backtest(df, commission=0))

    # D: фильтр часов
    report(f"{label} D фильтр 11-18", backtest(df, hour_range=(11,18)))

    # F: объём
    report(f"{label} F high volume", backtest(df, vol_filter=True))

    # G: MFE/MAE
    if not t_base.empty:
        print(f"\n[{label}] --- G: MFE/MAE ---")
        print(f"  MFE (favorable): медиана {t_base['mfe'].median():.1f}, p75 {t_base['mfe'].quantile(0.75):.1f} (TP={TP_POINTS})")
        print(f"  MAE (adverse):   медиана {t_base['mae'].median():.1f}, p75 {t_base['mae'].quantile(0.75):.1f} (SL={SL_POINTS})")
        print(f"  Доля сделок с MFE>={TP_POINTS}: {(t_base['mfe']>=TP_POINTS).mean()*100:.1f}%")
        print(f"  Доля сделок с MAE>={SL_POINTS}: {(t_base['mae']>=SL_POINTS).mean()*100:.1f}%")

    # H: по часу
    if not t_base.empty:
        t_base = t_base.copy(); t_base['hour'] = t_base['entry_time'].dt.hour
        print(f"\n[{label}] --- H: PnL по часу входа ---")
        for h, g in t_base.groupby('hour'):
            s = g['pnl']
            print(f"  {h:02d}ч: {len(g):3} сд | WR {(s>0).mean()*100:5.1f}% | PnL {s.sum():+7,.0f} ₽")

    # I: фильтры по div
    print(f"\n[{label}] --- I: фильтры по дивергенции ---")
    if div_cols:
        for dc in div_cols:
            report(f"{label} I table.{dc}", backtest(df, div_short_col=dc, div_long_col=dc))
    else:
        print("  ⚠️ divergence_events пусты")
    report(f"{label} I ручная (thr={DIV_THRESHOLD})", backtest(df, div_short_col='div_manual_short', div_long_col='div_manual_long'))

    # J: EMA
    report(f"{label} J EMA50-фильтр", backtest(df, ema_filter=True))


def walk_forward(symbol):
    fiz, yur, candles, div = load_raw(symbol)
    df, _ = build_df(fiz, yur, candles, div, FIZ_THRESHOLD)
    if df.empty: return
    mid = df['begin'].quantile(0.5)
    print(f"\n[{symbol}] --- K: walk-forward, разделитель {mid} ---")
    report(f"{symbol} K 1-я половина", backtest(df[df['begin'] < mid]))
    report(f"{symbol} K 2-я половина", backtest(df[df['begin'] >= mid]))


if __name__ == "__main__":
    print("=" * 90)
    print(f"Диагностика btn_fiz_* | SYMBOL={SYMBOL} TP={TP_POINTS} SL={SL_POINTS} COMM={COMMISSION} THR_FIZ={FIZ_THRESHOLD}")
    print("=" * 90)

    print("\n" + "#" * 90)
    print("# [BASE] SiZ6, buy_plus->SHORT")
    print("#" * 90)
    run_all(SYMBOL, inverse=False, label=f"{SYMBOL} BASE")

    print("\n" + "#" * 90)
    print("# [A] SiZ6 ИНВЕРСИЯ: buy_plus->LONG")
    print("#" * 90)
    run_all(SYMBOL, inverse=True, label=f"{SYMBOL} INV")

    print("\n" + "#" * 90)
    print(f"# [E] Out-of-sample: {SYMBOL_OOS}")
    print("#" * 90)
    run_all(SYMBOL_OOS, inverse=False, label=f"{SYMBOL_OOS} BASE")
    run_all(SYMBOL_OOS, inverse=True, label=f"{SYMBOL_OOS} INV")

    print("\n" + "#" * 90)
    print("# [K] Walk-forward SiZ6")
    print("#" * 90)
    walk_forward(SYMBOL)

    print("\n✅ Диагностика завершена")
