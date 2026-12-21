"""fizikbot_backtest.py — раннер §6 дословно. READ-ONLY."""
import pandas as pd
import fizikbot_events as E

def run(symbol, tp=350, sl=425, win=3, cost=3, ms=0.001, spx=1.0, against=True):
    _, m = E.load_bars(symbol)
    m = m.dropna(subset=["sess"]).reset_index(drop=True)
    ev = E.causal_events(symbol)
    names = sorted(m["sess"].unique()); pos = {s: k for k, s in enumerate(names)}
    last = {s: g.index[-1] for s, g in m.groupby("sess", sort=True)}
    o=m["open"].to_numpy(float); c=m["close"].to_numpy(float)
    h=m["high"].to_numpy(float); l=m["low"].to_numpy(float)
    sess=m["sess"].to_numpy(); dts=m["dt"]
    TP=tp*ms; SL=sl*ms; COST=cost*ms
    out=[]; busy=-1
    for _, e in ev.iterrows():
        i=int(dts.searchsorted(e["bar_ts"])); stb=i+1
        if stb>=len(m)-1 or stb<=busy: continue
        k=pos[sess[stb]]; en=last[names[min(k+win, len(names)-1)]]
        if en<=stb: continue
        d=("short" if e["side"]=="yur_long" else "long") if against else \
          ("long" if e["side"]=="yur_long" else "short")
        entry=o[stb]; px=c[en]; reason="timeout"; jx=en
        for j in range(stb+1, en+1):
            adv = h[j]-entry if d=="short" else entry-l[j]
            fav = entry-l[j] if d=="short" else h[j]-entry
            if SL>0 and adv>=SL:
                px = entry+SL if d=="short" else entry-SL; reason="stop"; jx=j; break
            if fav>=TP:
                px = entry-TP if d=="short" else entry+TP; reason="take"; jx=j; break
        pnl = ((entry-px) if d=="short" else (px-entry)) - COST
        out.append({"dir":d,"reason":reason,"pnl_rub":pnl/ms*spx,
                    "entry_dt":str(dts.iloc[stb])[:16],"exit_dt":str(dts.iloc[jx])[:16],
                    "sess":names[k]})
        busy=jx
    return pd.DataFrame(out)

if __name__ == "__main__":
    for s in ("SiZ6","SiU6","CRZ6","CRH7"):
        try:
            t=run(s)
            if t.empty: print("%-6s сделок 0"%s); continue
            print("%-6s сделок=%d  итог=%.1f RUB  сред=%.1f  выходы=%s" %
                  (s,len(t),t.pnl_rub.sum(),t.pnl_rub.mean(),t.reason.value_counts().to_dict()))
        except Exception as ex: print(s,"ERR",type(ex).__name__,str(ex)[:130])
    print("-- зеркало (за юриками), ожидаю отрицательное:")
    for s in ("CRZ6","SiZ6"):
        try:
            t=run(s,against=False); print("  %-6s сделок=%d итог=%.1f"%(s,len(t),t.pnl_rub.sum()))
        except Exception as ex: print("  ",s,"ERR",str(ex)[:100])
