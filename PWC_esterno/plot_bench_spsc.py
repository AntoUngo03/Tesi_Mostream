#!/usr/bin/env python3
"""Riepilogo e grafico della campagna run_bench_spsc.sh.

Stampa la tabella dei ns per messaggio (mediana [minimo-massimo]) per variante, capacità e
posizionamento, e salva bench_spsc.png / .pdf nella cartella dei risultati: un riquadro per
posizionamento, barre raggruppate per capacità.

Uso:  python3 PWC_esterno/plot_bench_spsc.py <cartella_risultati>
"""
import csv
import statistics as st
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

KINDS = ['pwc', 'ff', 'ff_pop', 'ffu', 'ff8', 'lamport']
PLACES = ['libero', 'core', 'smt']
TITLES = {'libero': 'thread liberi', 'core': 'due core fisici', 'smt': 'stesso core (hyperthread)'}

res = Path(sys.argv[1])
D = defaultdict(list)
bad = 0
for r in csv.DictReader(open(res / 'results.csv')):
    if r['ok'] != '1':
        bad += 1
    D[(r['place'], int(r['capacity']), r['kind'])].append(float(r['ns_per_msg']))
caps = sorted({k[1] for k in D})
places = [p for p in PLACES if any(k[0] == p for k in D)]

print(f'esecuzioni con messaggi fuori ordine: {bad}\n')
print('ns per messaggio, mediana [min-max]')
for place in places:
    print(f'\n{TITLES[place]}')
    print('variante  ' + ''.join(f'{"cap " + str(c):>22}' for c in caps))
    for k in KINDS:
        cells = []
        for c in caps:
            v = D.get((place, c, k))
            cells.append(f'{st.median(v):7.1f} [{min(v):5.1f}-{max(v):5.1f}]' if v else '-')
        print(f'{k:<10}' + ''.join(f'{x:>22}' for x in cells))

fig, axes = plt.subplots(1, len(places), figsize=(4.6 * len(places), 4), sharey=True)
if len(places) == 1:
    axes = [axes]
width = 0.8 / len(caps)
colors = ['#9ecae1', '#3182bd', '#08519c']
for ax, place in zip(axes, places):
    for j, c in enumerate(caps):
        xs, ys, lo, hi = [], [], [], []
        for i, k in enumerate(KINDS):
            v = D.get((place, c, k))
            if not v:
                continue
            m = st.median(v)
            xs.append(i + (j - (len(caps) - 1) / 2) * width)
            ys.append(m)
            lo.append(m - min(v))
            hi.append(max(v) - m)
        ax.bar(xs, ys, width, yerr=[lo, hi], capsize=2, label=f'capacità {c}',
               color=colors[j % len(colors)], error_kw={'elinewidth': 0.8})
    ax.set_xticks(range(len(KINDS)))
    ax.set_xticklabels(KINDS)
    ax.set_title(TITLES[place])
    ax.grid(axis='y', alpha=0.3)
axes[0].set_ylabel('ns per messaggio (mediana, min-max)')
axes[0].legend(fontsize=8)
fig.tight_layout()
for ext in ('png', 'pdf'):
    fig.savefig(res / f'bench_spsc.{ext}', dpi=150)
print(f'\nsalvato {res / "bench_spsc.png"}')
