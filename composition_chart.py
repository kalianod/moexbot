#!/usr/bin/env python3
"""composition_chart.py — 100%-стек экспозиции по дням (plotly), standalone HTML.
Кэш снизу серым, далее топ-N бумаг по среднему весу, хвост в «прочие акции».
CLI: python composition_chart.py [top_n]   (по умолчанию 16)
"""
import sys, csv
import plotly.graph_objects as go

CSV = '/home/kalian/moexbot/composition_2026_full.csv'
OUT = '/home/kalian/moexbot/composition_2026.html'

def build(top_n=16):
    with open(CSV, encoding='utf-8') as f:
        rows = list(csv.DictReader(f))
    dates = [r['date'] for r in rows]
    syms = [k for k in rows[0] if k not in ('date', 'cash_w')]
    mean = {s: sum(float(r.get(s) or 0) for r in rows)/len(rows) for s in syms}
    top = [s for s, _ in sorted(mean.items(), key=lambda x: -x[1])[:top_n]]
    series = [('КЭШ (денежный рынок)', [float(r['cash_w']) for r in rows], '#9e9e9e')]
    palette = ['#1f77b4','#ff7f0e','#2ca02c','#d62728','#9467bd','#8c564b','#e377c2',
               '#17becf','#bcbd22','#7f7f7f','#aec7e8','#ffbb78','#98df8a','#ff9896',
               '#c5b0d5','#c49c94','#f7b6d2','#c7c7c7','#dbdb8d','#9edae5']
    for i, s in enumerate(top):
        series.append((s, [float(r.get(s) or 0) for r in rows], palette[i % len(palette)]))
    other = [sum(float(r.get(s) or 0) for s in syms if s not in top) for r in rows]
    series.append(('прочие акции', other, '#d9d9d9'))
    fig = go.Figure()
    for name, ys, color in series:
        fig.add_trace(go.Scatter(x=dates, y=ys, name=name, mode='lines',
                                 stackgroup='one', groupnorm='percent',
                                 line=dict(width=0.5, color=color),
                                 fillcolor=color,
                                 hovertemplate='%{x}<br>' + name + ': %{y:.1f}%<extra></extra>'))
    fig.update_layout(title=f'Экспозиция портфеля по дням, 2026 (топ-{top_n} бумаг + кэш)',
                      yaxis=dict(title='доля портфеля, %', range=[0,100]),
                      xaxis=dict(title='дата'), hovermode='x unified',
                      height=700, legend=dict(orientation='v', x=1.01, y=1),
                      margin=dict(r=180))
    return fig, top, mean

if __name__ == '__main__':
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 16
    fig, top, mean = build(n)
    fig.write_html(OUT, include_plotlyjs=True)
    print(f'ЗАПИСАНО: {OUT} (self-contained, открывается без интернета)')
    print(f'топ-{n}:', ', '.join(f'{s} {mean[s]:.1f}%' for s in top))
