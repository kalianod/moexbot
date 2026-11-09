#!/usr/bin/env python3
"""
Вычисляет сигналы набора позиций юридическими лицами.
1. YUR_LIMIT_BUY_ABSORPTION: Лимитные покупки поглощают рыночные продажи.
2. YUR_SHORT_BUILD: Наращивание шортов юрлицами (универсальная формула: доля >= 35%, объем >= медианы).
"""
import sqlite3
import pandas as pd
from pathlib import Path
from datetime import datetime
import argparse
import time

BASE_DIR = Path(__file__).parent
DB_PATH = BASE_DIR / 'futoi.db'

# [NEW 2026-11-10] Символы, исключенные из расчета YUR-сигналов
EXCLUDED_SYMBOLS = ['BRX6', 'BTX6']

def get_symbols(conn):
    df = pd.read_sql_query("SELECT DISTINCT symbol FROM tradestats_data", conn)
    return df['symbol'].tolist()

def process_symbol(conn, symbol: str, days: int = 14):
    # 1. Загружаем FUTOI YUR
    futoi_yur = pd.read_sql_query("""
        SELECT tradedate, tradetime, pos_long, pos_short
        FROM futoi_data 
        WHERE symbol=? AND tradedate >= date('now', ?) AND clgroup='YUR'
        ORDER BY tradedate, tradetime
    """, conn, params=[symbol, f'-{days} days'])
    
    if futoi_yur.empty:
        return 0, 0
    
    # 2. Загружаем tradestats
    ts = pd.read_sql_query("""
        SELECT tradedate, tradetime, vol, vol_b, vol_s, (vol_b - vol_s) as delta
        FROM tradestats_data 
        WHERE symbol=? AND tradedate >= date('now', ?)
        ORDER BY tradedate, tradetime
    """, conn, params=[symbol, f'-{days} days'])
    
    # 3. Загружаем свечи для цен
    candles = pd.read_sql_query("""
        SELECT begin, close
        FROM candles_cache 
        WHERE symbol=? AND begin >= date('now', ?)
        ORDER BY begin
    """, conn, params=[symbol, f'-{days} days'])
    
    # 4. Расчет дельт (строго внутри дня, без .abs() ловушек)
    futoi_yur['delta_pos_long'] = futoi_yur.groupby('tradedate')['pos_long'].diff()
    futoi_yur['delta_pos_short_raw'] = futoi_yur.groupby('tradedate')['pos_short'].diff()
    futoi_yur['delta_total_oi'] = futoi_yur['delta_pos_long'] + futoi_yur['delta_pos_short_raw']
    
    futoi_yur['dt'] = pd.to_datetime(futoi_yur['tradedate'] + ' ' + futoi_yur['tradetime'])
    ts['dt'] = pd.to_datetime(ts['tradedate'] + ' ' + ts['tradetime'])
    candles['dt'] = pd.to_datetime(candles['begin'])
    
    # 5. Merge данных
    merged = futoi_yur.merge(ts[['dt', 'vol', 'delta']], on='dt', how='inner')
    merged = merged.merge(candles[['dt', 'close']], on='dt', how='left')
    
    # 6. Расчет производных метрик
    merged['prev_close'] = merged.groupby(merged['dt'].dt.date)['close'].shift(1)
    merged['price_change'] = merged['close'] - merged['prev_close']
    
    # Доли в объеме (%)
    merged['delta_share_pct'] = (merged['delta'].abs() / merged['vol'].replace(0, pd.NA)) * 100
    merged['short_share_pct'] = (merged['delta_pos_short_raw'].abs() / merged['vol'].replace(0, pd.NA)) * 100
    
    # Медианный объем для этого символа (для универсального порога)
    median_vol = merged['vol'].median()
    
    buy_count, short_count = 0, 0
    all_signals = []

    # ==========================================
    # СИГНАЛ 1: YUR_LIMIT_BUY_ABSORPTION
    # ==========================================
    buy_signals = merged[
        (merged['delta'] < 0) &
        (merged['delta_pos_long'] > 0) &
        (merged['price_change'] > 0) &
        (merged['vol'] >= 8000) &
        (merged['delta_share_pct'] >= 20.0)
    ].copy()
    
    if not buy_signals.empty:
        buy_signals['signal_type'] = 'YUR_LIMIT_BUY_ABSORPTION'
        buy_signals['status'] = 'production'
        all_signals.append(buy_signals)
        buy_count = len(buy_signals)

    # ==========================================
    # СИГНАЛ 2: YUR_SHORT_BUILD (Универсальная формула)
    # ==========================================
    short_signals = merged[
        (merged['delta_pos_short_raw'] < 0) &          # Шорты именно растут (становятся более отрицательными)
        (merged['short_share_pct'] >= 30.0) &          # Доля роста шортов >= 35% от объема
        (merged['vol'] >= median_vol)                  # Объем не ниже медианного
    ].copy()
    
    if not short_signals.empty:
        short_signals['signal_type'] = 'YUR_SHORT_BUILD'
        short_signals['status'] = 'production'
        all_signals.append(short_signals)
        short_count = len(short_signals)

    if not all_signals:
        return 0, 0

    # 7. Подготовка данных для UPSERT
    final_df = pd.concat(all_signals, ignore_index=True)
    
    upsert_sql = """
        INSERT INTO yur_limit_absorption 
            (symbol, bar_ts, signal_type, status, delta, delta_pos_long, delta_pos_short_raw, 
             delta_total_oi, delta_share_pct, short_share_pct, volume, close_price, prev_close, price_change)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol, bar_ts, signal_type) DO UPDATE SET
            status=excluded.status,
            delta=excluded.delta,
            delta_pos_long=excluded.delta_pos_long,
            delta_pos_short_raw=excluded.delta_pos_short_raw,
            delta_total_oi=excluded.delta_total_oi,
            delta_share_pct=excluded.delta_share_pct,
            short_share_pct=excluded.short_share_pct,
            volume=excluded.volume,
            close_price=excluded.close_price,
            prev_close=excluded.prev_close,
            price_change=excluded.price_change,
            updated_at=CURRENT_TIMESTAMP
    """
    
    data = []
    for _, row in final_df.iterrows():
        data.append((
            symbol,
            row['dt'].strftime('%Y-%m-%d %H:%M:%S'),
            row['signal_type'],
            row['status'],
            int(row['delta']) if pd.notna(row['delta']) else 0,
            int(row['delta_pos_long']) if pd.notna(row['delta_pos_long']) else 0,
            int(row['delta_pos_short_raw']) if pd.notna(row['delta_pos_short_raw']) else 0,
            int(row['delta_total_oi']) if pd.notna(row['delta_total_oi']) else 0,
            float(row['delta_share_pct']) if pd.notna(row['delta_share_pct']) else 0.0,
            float(row['short_share_pct']) if pd.notna(row['short_share_pct']) else 0.0,
            int(row['vol']) if pd.notna(row['vol']) else 0,
            float(row['close']) if pd.notna(row['close']) else 0.0,
            float(row['prev_close']) if pd.notna(row['prev_close']) else 0.0,
            float(row['price_change']) if pd.notna(row['price_change']) else 0.0
        ))
    
    conn.executemany(upsert_sql, data)
    return buy_count, short_count

def run_once():
    """Выполняет один цикл расчета сигналов (без daemon-режима)."""
    conn = sqlite3.connect(DB_PATH)
    try:
        symbols = get_symbols(conn)
        # [NEW 2026-11-10] Исключаем BRX6 и BTX6 из расчета
        symbols = [s for s in symbols if s not in EXCLUDED_SYMBOLS]
        print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] Анализ {len(symbols)} символов (исключены: {EXCLUDED_SYMBOLS})...")
        
        total_buy, total_short = 0, 0
        for sym in symbols:
            b_count, s_count = process_symbol(conn, sym, days=14)
            if b_count > 0 or s_count > 0:
                print(f"  {sym:6s}: BUY={b_count:2d}, SHORT_BUILD={s_count:2d}")
            total_buy += b_count
            total_short += s_count
            
        print("-" * 60)
        print(f"ИТОГО: YUR_LIMIT_BUY={total_buy}, YUR_SHORT_BUILD={total_short}")
    finally:
        conn.commit()
        conn.close()

def main():
    parser = argparse.ArgumentParser(description="YUR signals calculator")
    parser.add_argument(
        '--daemon',
        action='store_true',
        help='Run in continuous daemon mode (recalculate every 60 seconds)'
    )
    args = parser.parse_args()
    
    if args.daemon:
        # [NEW 2026-11-10] Daemon mode: бесконечный цикл с интервалом 60 сек
        print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] 🚀 YUR Compute Daemon запущен (интервал 5 мин)")
        while True:
            try:
                run_once()
            except Exception as e:
                print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] ❌ Ошибка в цикле: {e}")
            time.sleep(300)  # [MOD 2026-11-10] Интервал изменен на 5 минут
    else:
        # [LEGACY] Одиночный запуск (старое поведение сохраняется)
        run_once()

if __name__ == '__main__':
    main()
