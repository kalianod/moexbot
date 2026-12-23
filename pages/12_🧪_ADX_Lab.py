"""12_🧪_ADX_Lab — встраивает исследовательскую страницу ADX/DI в дашборд.
Read-only: данные зашиты в HTML, пересчёт идёт в браузере. Бот не затрагивается."""
from pathlib import Path
import streamlit as st
import streamlit.components.v1 as components

st.set_page_config(page_title="ADX Lab · CRZ6", page_icon="🧪", layout="wide")

BASE = Path(__file__).resolve().parent.parent
HTML = BASE / "fizikbot_adx_lab.html"

st.markdown("""<style>
section[data-testid="stSidebar"]{background:#0a1020;border-right:1px solid #22305a}
.stApp{background:linear-gradient(180deg,#050912,#0a1020)}
*::-webkit-scrollbar{width:11px;height:11px}
*::-webkit-scrollbar-track{background:#080e1c;border-left:1px solid #16204a}
*::-webkit-scrollbar-thumb{background:linear-gradient(180deg,#8b5cf6,#ff4fa3);border-radius:9px;border:2px solid #080e1c}
*::-webkit-scrollbar-thumb:hover{background:linear-gradient(180deg,#ffb020,#ff3355)}
.lab-hd{padding:16px 20px;border-radius:16px;border:1px solid #22305a;
 background:linear-gradient(118deg,#111a40,#20123f 48%,#0b2b28);margin-bottom:12px;
 box-shadow:0 0 50px rgba(139,92,246,.12)}
.lab-t{font-size:22px;font-weight:800;
 background:linear-gradient(94deg,#a3e635,#22d3ee 38%,#ff4fa3 72%,#ffb020);
 -webkit-background-clip:text;background-clip:text;color:transparent}
.lab-s{color:#8d97ba;font-size:12.5px;margin-top:5px}
.lab-ref{color:#8d97ba;font-size:12px;line-height:1.6}
.lab-ref b{color:#e9edf9}
</style>""", unsafe_allow_html=True)

st.markdown(
    '<div class="lab-hd"><div class="lab-t">ADX / DI — лаборатория режимов</div>'
    '<div class="lab-s">CRZ6 · 1061 событие · 102 сессии · 30.06–17.12.2026. '
    'Все рычаги применяются мгновенно, пять ворот приёмки подсвечиваются вживую. '
    'Read-only — торговая логика бота не меняется.</div></div>',
    unsafe_allow_html=True)

if not HTML.exists():
    st.error("Файл страницы не найден: %s" % HTML)
    st.stop()

raw = HTML.read_text(encoding="utf-8")

c1, c2, c3 = st.columns([1, 1, 2])
with c1:
    st.download_button("⬇ Скачать HTML", raw, file_name="fizikbot_adx_lab.html",
                       mime="text/html", help="Автономный файл — открывается в любом браузере без сервера")
with c2:
    height = st.selectbox("Высота фрейма", [1600, 2200, 2800, 3400, 4200], index=2)
with c3:
    st.markdown('<div class="lab-ref">Опорные значения при сбросе: база <b>23 718 ₽</b>; '
                'G/DI against=140 окно 14 → <b>25 901 ₽</b> (Δ+2 183, P≈0.84); '
                'E пропуск ADX&gt;20 окно 48 → <b>26 144 ₽</b> (Δ+2 426). '
                'Совпадают с <b>fizikbot_adaptive.main_adx()</b>.</div>', unsafe_allow_html=True)

# ОБНОВЛЕНО: st.iframe вместо устаревшего components.html (срок удаления 2026-06-01
# уже прошёл). Сигнатура снята по факту на Streamlit 1.60.0:
#   st.iframe(src: str|Path, *, width='stretch', height='content', tab_index=None)
# параметра scrolling нет; локальный Path поддерживается по документации функции.
# Фолбэк на components.html сохранён для старых версий — импорт остаётся используемым.
_iframe = getattr(st, "iframe", None)
if callable(_iframe):
    _iframe(HTML, height=int(height))
else:
    components.html(raw, height=int(height), scrolling=True)

st.caption("Если фрейм пустой — скачайте HTML кнопкой выше и откройте локально: "
           "страница полностью автономна, внешних зависимостей нет.")
