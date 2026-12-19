from pathlib import Path
import py_compile
q = Path('pages/📈_Trubin_November.py')
t = q.read_text(encoding='utf-8')
a = "today = dt.date.today()"
n = "today = min(dt.date.today(), HI)"
if a in t:
    t = t.replace(a, n, 1); print('patch1 applied')
elif n in t:
    print('patch1 present')
else:
    print('patch1 ANCHOR MISSING')
b = "    d0 = st.date_input('С', key='tn_d0', min_value=LO, max_value=HI)"
if 'зажимаем сохранённые даты' in t:
    print('patch2 present')
else:
    assert b in t, 'patch2 ANCHOR MISSING'
    clamp = ("    # зажимаем сохранённые даты в диапазон данных\n"
             "    for _k in ('tn_d0', 'tn_d1'):\n"
             "        _v = st.session_state.get(_k)\n"
             "        if isinstance(_v, dt.date):\n"
             "            st.session_state[_k] = min(max(_v, LO), HI)\n")
    t = t.replace(b, clamp + b, 1); print('patch2 applied')
q.write_text(t, encoding='utf-8')
py_compile.compile(str(q), doraise=True)
print('compile OK')
