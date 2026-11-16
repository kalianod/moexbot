import streamlit as st
import pandas as pd
import json
import os
from datetime import datetime
import subprocess
import plotly.graph_objects as go
from plotly.subplots import make_subplots

st.set_page_config(page_title="Squeeze Bot Monitor", page_icon="📈", layout="wide")

# === ПУТИ К ФАЙЛАМ ===
STATE_FILE = "/home/kalian/moexbot/moex_gridbot_state.json"
LOG_FILE = "/home/kalian/moexbot/moex_gridbot_paper.log"
TRADES_FILE = "/home/kalian/moexbot/moex_gridbot_paper_trades.csv"
SERVICE_NAME = "moex_gridbot_squeeze"

# === ЭТАЛОННЫЕ ПОКАЗАТЕЛИ (из OOS-теста на SiU6) ===
OOS_BENCHMARK = {
    "pf": 1.96,
    "wr": 51.6,
    "pnl": 8282,
    "trades_per_day": 2.78,  # 192 / 69
    "max_dd": -1735,
    "stopped_days": 9,
}

st.title("📈 Мониторинг Squeeze Бота")
st.caption("Real-time статус, логи и история сделок бота. Параметры: SL=100, Trail=150, Max 2 pos, 10:00-19:00")

# === 1. ПРОВЕРКА СТАТУСА СЛУЖБЫ ===
try:
    result = subprocess.run(["systemctl", "is-active", SERVICE_NAME], 
                          capture_output=True, text=True, timeout=5)
    is_running = result.stdout.strip() == "active"
    
    # Получаем uptime
    result_uptime = subprocess.run(
        ["systemctl", "show", SERVICE_NAME, "--property=ActiveEnterTimestamp", "--value"],
        capture_output=True, text=True, timeout=5
    )
    uptime_str = result_uptime.stdout.strip()
except Exception:
    is_running = False
    uptime_str = "Неизвестно"

sc1, sc2, sc3, sc4 = st.columns(4)
with sc1:
    if is_running:
        st.success("🟢 Служба активна")
    else:
        st.error("🔴 Служба остановлена")
with sc2:
    st.metric("Запущена", uptime_str[:19] if uptime_str else "—")
with sc3:
    if os.path.exists(LOG_FILE):
        mtime = datetime.fromtimestamp(os.path.getmtime(LOG_FILE)).strftime("%H:%M:%S")
        st.info(f"📝 Лог обновлён: {mtime}")
    else:
        st.warning("📝 Лог не найден")
with sc4:
    st.markdown("**Управление:**")
    st.code("sudo systemctl restart moex_gridbot_squeeze", language="bash")

st.markdown("---")

# === 2. КЛЮЧЕВЫЕ МЕТРИКИ (из STATE файла) ===
st.subheader("⚙️ Текущее состояние")

state_data = {}
if os.path.exists(STATE_FILE):
    try:
        with open(STATE_FILE, "r") as f:
            state_data = json.load(f)
    except Exception as e:
        st.warning(f"Не удалось прочитать файл состояния: {e}")

m1, m2, m3, m4, m5 = st.columns(5)

current_date = state_data.get("current_date", "Неизвестно")
daily_losses = state_data.get("daily_losses", 0)
stop_trading = state_data.get("stop_trading_today", False)
entry_history = state_data.get("entry_history_ts", [])
now_ts = int(datetime.now().timestamp())
entries_last_hour = len([t for t in entry_history if (now_ts - t) <= 3600])

m1.metric("📅 Текущая дата", current_date)
m2.metric("📉 Убытков сегодня", f"{daily_losses} / 4", 
         delta="🛑 STOP" if stop_trading else "✅ OK",
         delta_color="inverse" if stop_trading else "normal")
m3.metric("🚦 Торговля", "🛑 Остановлена" if stop_trading else "✅ Активна")
m4.metric("🕒 Входов за последний час", entries_last_hour)
m5.metric("📊 Обработано баров", len(state_data.get("processed_bars", [])))

st.markdown("---")

# === 2.5. ИНФОРМАЦИЯ О СЧЕТЕ ===
st.subheader("💰 Состояние счета")

account_file = "/home/kalian/moexbot/moex_gridbot_account.json"
if os.path.exists(account_file):
    try:
        with open(account_file, 'r', encoding='utf-8') as f:
            account_info = json.load(f)
        
        # Извлекаем данные
        forts = account_info.get("forts_stability", {})
        portfolio = account_info.get("portfolio_value", {})
        futures_params = account_info.get("futures_parameters", {})
        positions = account_info.get("positions", [])
        timestamp = account_info.get("timestamp", "Неизвестно")
        
        # Парсим timestamp
        try:
            from datetime import datetime
            ts_dt = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
            ts_str = ts_dt.strftime("%d.%m.%Y %H:%M:%S")
        except:
            ts_str = timestamp
        
        st.caption(f"Последнее обновление: {ts_str}")
        
        # Метрики счета
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("💵 Собственные средства (FORTS)", f"{forts.get('ownFunds', 0):+,.2f} ₽")
        m2.metric("�� Свободные средства", f"{forts.get('freeCash', 0):+,.2f} ₽")
        m3.metric("📊 Стоимость портфеля", f"{portfolio.get('currentValueRub', 0):+,.2f} ₽")
        m4.metric("📈 Изменение за день", f"{portfolio.get('dailyPortfolioChangeRub', 0):+,.2f} ₽ ({portfolio.get('dailyPortfolioChangePerc', 0):+.2f}%)")
        
        # Статус устойчивости
        stability_status = forts.get("stabilityStatusName", "Unknown")
        risk_level = forts.get("riskLevel", 0)
        risk_names = {0: "Не указан", 1: "КНУР", 2: "КСУР", 3: "КПУР", 4: "КОУР"}
        
        s1, s2, s3 = st.columns(3)
        s1.metric("🛡️ Статус устойчивости", stability_status)
        s2.metric("⚠️ Уровень риска", risk_names.get(risk_level, str(risk_level)))
        s3.metric("📉 Вариационная маржа", f"{portfolio.get('varMargin', 0):+,.2f} ₽")
        
        # ГО по фьючерсам
        futures_value = futures_params.get("futuresValue", 0)
        futures_positions = futures_params.get("positions", [])
        
        if futures_value > 0 or len(futures_positions) > 0:
            st.markdown("**📋 Позиции по фьючерсам:**")
            if futures_positions:
                for fp in futures_positions:
                    ticker = fp.get("ticker", "?")
                    display_name = fp.get("displayName", "")
                    current_value = fp.get("currentValue", 0)
                    balance_value = fp.get("balanceValue", 0)
                    futures_collateral = fp.get("futuresCollateral", 0)
                    
                    st.markdown(f"  • **{ticker}** ({display_name})")
                    st.markdown(f"    - Текущая стоимость: {current_value:+,.2f} ₽")
                    st.markdown(f"    - Балансовая стоимость: {balance_value:+,.2f} ₽")
                    st.markdown(f"    - ГО: {futures_collateral:,.2f} ₽")
            else:
                st.info("Открытых позиций по фьючерсам нет")
        
        # Предупреждения
        if forts.get("stabilityStatusId", 5) <= 2:
            st.warning(f"⚠️ Низкая устойчивость счета! Статус: {stability_status}")
            if forts.get("refillSum", 0) > 0:
                st.error(f"🆘 Необходимо пополнение: {forts['refillSum']:,.2f} ₽")
        
        # Детальная информация (expander)
        with st.expander("📊 Детальная информация о счете"):
            st.json(account_info)
    except Exception as e:
        st.error(f"Ошибка чтения информации о счете: {e}")
else:
    st.info("⏳ Информация о счете еще не загружена. Подождите 5 минут после запуска бота.")

st.markdown("---")

# === 3. ИСТОРИЯ СДЕЛОК + ГРАФИК ЭКВИТИ ===
st.subheader("📊 История сделок и кривая капитала")

df_trades = pd.DataFrame()
total_pnl = 0.0
win_rate = 0.0
actual_pf = 0.0

if os.path.exists(TRADES_FILE) and os.path.getsize(TRADES_FILE) > 0:
    try:
        df_trades = pd.read_csv(TRADES_FILE)
        
        if not df_trades.empty:
            # Парсим PnL (может быть строкой с "₽" или числом)
            if df_trades['pnl'].dtype == object:
                df_trades['pnl'] = df_trades['pnl'].astype(str).str.replace(' ₽', '').str.replace('+', '').str.replace(',', '')
            df_trades['pnl'] = pd.to_numeric(df_trades['pnl'], errors='coerce')
            
            # Считаем метрики
            total_pnl = df_trades['pnl'].sum()
            wins = df_trades[df_trades['pnl'] > 0]['pnl'].sum()
            losses = abs(df_trades[df_trades['pnl'] <= 0]['pnl'].sum())
            actual_pf = wins / losses if losses > 0 else 0.0
            win_rate = (df_trades['pnl'] > 0).mean() * 100
            
            # Сводка
            c1, c2, c3, c4, c5 = st.columns(5)
            c1.metric("Общий PnL", f"{total_pnl:+,.0f} ₽")
            c2.metric("Всего сделок", len(df_trades))
            c3.metric("Win Rate", f"{win_rate:.1f}%", 
                     delta=f"{win_rate - OOS_BENCHMARK['wr']:+.1f}% vs OOS")
            c4.metric("Profit Factor", f"{actual_pf:.2f}",
                     delta=f"{actual_pf - OOS_BENCHMARK['pf']:+.2f} vs OOS")
            c5.metric("Сделок в день", 
                     f"{len(df_trades) / max(1, df_trades['entry_time'].nunique()):.1f}" if 'entry_time' in df_trades.columns else "—")
            
            # График эквити
            if 'exit_time' in df_trades.columns:
                df_trades['exit_time'] = pd.to_datetime(df_trades['exit_time'], errors='coerce')
                df_trades = df_trades.sort_values('exit_time')
                df_trades['equity'] = df_trades['pnl'].cumsum()
                df_trades['running_max'] = df_trades['equity'].cummax()
                df_trades['drawdown'] = df_trades['equity'] - df_trades['running_max']
                
                fig = make_subplots(rows=1, cols=1)
                fig.add_trace(go.Scatter(
                    x=df_trades['exit_time'], y=df_trades['equity'],
                    mode='lines', name='Эквити',
                    line=dict(color='#26A69A', width=2)
                ))
                fig.add_trace(go.Scatter(
                    x=df_trades['exit_time'], y=df_trades['drawdown'],
                    mode='lines', name='Просадка',
                    line=dict(color='#EF5350', width=1),
                    fill='tozeroy'
                ))
                fig.update_layout(
                    height=300,
                    template="plotly_dark",
                    margin=dict(l=10, r=10, t=30, b=10),
                    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
                )
                fig.update_yaxes(title_text="₽", row=1, col=1)
                st.plotly_chart(fig, use_container_width=True)
            
            # Таблица последних сделок
            st.markdown("**Последние 20 сделок:**")
            df_display = df_trades.tail(20).copy()
            if 'entry_time' in df_display.columns:
                df_display['entry_time'] = pd.to_datetime(df_display['entry_time']).dt.strftime("%Y-%m-%d %H:%M")
            if 'exit_time' in df_display.columns:
                df_display['exit_time'] = pd.to_datetime(df_display['exit_time']).dt.strftime("%Y-%m-%d %H:%M")
            
            st.dataframe(
                df_display.reset_index(drop=True),
                use_container_width=True,
                hide_index=True,
                column_config={
                    "entry_time": "Вход",
                    "exit_time": "Выход",
                    "type": "Тип",
                    "entry_price": st.column_config.NumberColumn("Цена входа", format="%.1f"),
                    "exit_price": st.column_config.NumberColumn("Цена выхода", format="%.1f"),
                    "pnl": st.column_config.NumberColumn("PnL, ₽", format="%+.0f"),
                    "reason": "Причина"
                }
            )
        else:
            st.info("Файл сделок пуст. Сделок пока не было.")
    except Exception as e:
        st.error(f"Ошибка чтения файла сделок: {e}")
else:
    st.info("Файл сделок не найден. Бот ещё не совершил ни одной сделки.")

st.markdown("---")

# === 4. СРАВНЕНИЕ С OOS-БЕНЧМАРКОМ ===
st.subheader("🎯 Сравнение с OOS-бенчмарком (SiU6, 69 дней)")

if not df_trades.empty and len(df_trades) > 0:
    bench_df = pd.DataFrame({
        "Метрика": ["Profit Factor", "Win Rate, %", "PnL, ₽", "Сделок в день", "Max DD, ₽"],
        "OOS (эталон)": [
            f"{OOS_BENCHMARK['pf']:.2f}",
            f"{OOS_BENCHMARK['wr']:.1f}",
            f"{OOS_BENCHMARK['pnl']:+,}",
            f"{OOS_BENCHMARK['trades_per_day']:.2f}",
            f"{OOS_BENCHMARK['max_dd']:+,}",
        ],
        "Факт (сейчас)": [
            f"{actual_pf:.2f}" if actual_pf > 0 else "—",
            f"{win_rate:.1f}" if win_rate > 0 else "—",
            f"{total_pnl:+,.0f}" if total_pnl != 0 else "—",
            f"{len(df_trades) / max(1, df_trades['entry_time'].nunique()):.2f}" if 'entry_time' in df_trades.columns else "—",
            f"{df_trades['drawdown'].min():+,.0f}" if 'drawdown' in df_trades.columns else "—",
        ]
    })
    st.dataframe(bench_df, use_container_width=True, hide_index=True)
else:
    st.info("Недостаточно данных для сравнения. Подождите первых сделок.")

st.markdown("---")

# === 5. ПРОСМОТР ЛОГА ===
st.subheader("📜 Системный лог (последние 50 строк)")

if os.path.exists(LOG_FILE):
    try:
        with open(LOG_FILE, "r", encoding="utf-8") as f:
            lines = f.readlines()
            last_lines = lines[-50:] if len(lines) > 50 else lines
        
        log_text = "".join(last_lines)
        st.code(log_text, language="text")
        
        if st.button("🔄 Обновить", use_container_width=False):
            st.rerun()
    except Exception as e:
        st.error(f"Ошибка чтения лога: {e}")
else:
    st.warning("Файл лога не найден.")

# === 6. СПРАВОЧНАЯ ИНФОРМАЦИЯ ===
with st.expander("ℹ️ Параметры стратегии и команды управления"):
    st.markdown("""
    **Финальные параметры (утверждены после OOS-валидации):**
    - Вход: `open` бара T+1 по сигналу бара T
    - SL: 100 пунктов (начальный)
    - Trailing: 150 пунктов от экстремума
    - Окно: 10:00 — 19:00 МСК
    - Макс. 2 входа за 60 минут
    - Макс. 2 одновременные позиции
    - Дневной стоп: 4 убытка → закрытие всех позиций
    - Комиссия: 15 ₽/круг, Slippage: 2 пункта
    
    **Команды управления службой:**
    ```bash
    sudo systemctl status moex_gridbot_squeeze    # Статус
    sudo systemctl restart moex_gridbot_squeeze   # Перезапуск
    sudo systemctl stop moex_gridbot_squeeze      # Остановка
    sudo systemctl start moex_gridbot_squeeze     # Запуск
    sudo journalctl -u moex_gridbot_squeeze -f    # Логи в реальном времени
    ```
    
    **Переключение в боевой режим:**
    В файле `moex_gridbot_squeeze.py` измените `"safe_mode": True` на `"safe_mode": False`.
    """)
