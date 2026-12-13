import streamlit as st
from pathlib import Path
st.set_page_config(page_title="Trubin November", page_icon="📈", layout="wide")
p = Path(__file__).resolve().parent.parent / 'trubin_app_page.html'
if p.exists():
    st.components.v1.html(p.read_text(encoding='utf-8'), height=1700, scrolling=True)
else:
    st.error("Сначала выполните: ./venv/bin/python plot_app_page.py")
