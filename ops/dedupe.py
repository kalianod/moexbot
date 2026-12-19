import subprocess, re, os, signal
def sh(c): return subprocess.run(c, shell=True, capture_output=True, text=True).stdout
own = set()
for ln in sh('ss -ltnp').splitlines():
    if ':8501' in ln or ':8502' in ln:
        own |= {int(x) for x in re.findall(r'pid=(\d+)', ln)}
print('владельцы портов:', sorted(own))
for l in sh('pgrep -af "streamlit run"').splitlines():
    if not l.strip(): continue
    pid, cmd = l.split(None, 1)
    p = int(pid)
    if p not in own:
        print('kill streamlit', p, cmd[-40:]); os.kill(p, signal.SIGTERM)
print('--- боты (только список) ---')
for l in sh('pgrep -af "hedgebot|futoi_alert|momentumbot"').splitlines():
    if 'grep' not in l: print(' ', l[:120])
