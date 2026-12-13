#!/usr/bin/env python3
"""Grafico del benchmark bench_pwc.mojo (run_bench_pwc.sh): PWCChannel contro Vyukov e Rigtorp.

Riga 1: configurazioni simmetriche P = C, throughput in funzione di P (scala logaritmica, mediana e
        fascia min-max delle 5 ripetizioni), senza lavoro (W=0) e con lavoro per messaggio (W=100).
Riga 2: configurazioni asimmetriche, barre con la mediana e i baffi min-max.
Salva bench_pwc.png e bench_pwc.pdf nella cartella dei risultati.

Uso: python3 PWC_esterno/plot_bench_pwc.py <cartella_risultati> [libero|fisso|pin]
Se il CSV ha la colonna place (campagne dal 2026-12-09), disegna solo il posizionamento indicato
(default libero) e salva bench_pwc_<posizionamento>.png / .pdf.
"""
import csv
import statistics as st
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

KINDS = ('pwc', 'rigtorp', 'vyukov')
LABEL = {'pwc': 'PW-c (push_to, code SPSC)', 'rigtorp': 'Rigtorp (coda condivisa)', 'vyukov': 'Vyukov (coda condivisa)'}
# Vyukov e Rigtorp con i colori di sempre; PW-c con uno slot libero della palette (verde).
COLOR = {'pwc': '#008a17', 'rigtorp': '#f47230', 'vyukov': '#257de0'}
MARKER = {'pwc': 'D', 'rigtorp': 's', 'vyukov': 'o'}
HATCH = {'pwc': '', 'rigtorp': '////', 'vyukov': '....'}
INK, INK2, GRID = '#0b0b0b', '#52514e', '#e4e3df'
ASYM = [(1, 8), (1, 16), (8, 1), (16, 1), (4, 16), (16, 4)]


def style(ax, grid_axis='y'):
    for s in ('top', 'right'):
        ax.spines[s].set_visible(False)
    for s in ('left', 'bottom'):
        ax.spines[s].set_color(INK2)
    ax.tick_params(colors=INK2, labelsize=9)
    ax.grid(axis=grid_axis, color=GRID, linewidth=0.8, which='major')
    ax.set_axisbelow(True)


def main():
    folder = Path(sys.argv[1])
    place = sys.argv[2] if len(sys.argv) > 2 else 'libero'
    d = defaultdict(list)
    has_place = False
    with open(folder / 'results.csv') as f:
        for r in csv.DictReader(f):
            has_place = has_place or 'place' in r
            if r.get('place', 'libero') != place:
                continue
            d[(int(r['W']), int(r['P']), int(r['C']), r['kind'])].append(float(r['mmsg_s']))
    works = sorted({k[0] for k in d})
    sym = sorted({k[1] for k in d if k[1] == k[2]})

    fig, axes = plt.subplots(2, len(works), figsize=(13, 8.4), gridspec_kw={'height_ratios': [1.25, 1]})
    for j, w in enumerate(works):
        ax = axes[0][j]
        xs_sym = list(range(len(sym)))   # configurazioni equidistanti: l'asse è per categoria
        for q in KINDS:
            vals = [d[(w, p, p, q)] for p in sym]
            ax.fill_between(xs_sym, [min(v) for v in vals], [max(v) for v in vals], color=COLOR[q], alpha=0.15, linewidth=0)
            ax.plot(xs_sym, [st.median(v) for v in vals], color=COLOR[q], marker=MARKER[q], markersize=6, linewidth=2,
                    label=LABEL[q], markeredgecolor='white', markeredgewidth=1)
            # Etichetta diretta solo sull'ultimo punto.
            last = st.median(vals[-1])
            ax.annotate(f'{last:.0f}' if last >= 10 else f'{last:.1f}', (xs_sym[-1], last), xytext=(6, 0),
                        textcoords='offset points', va='center', fontsize=9, color=INK)
        style(ax)
        ax.set_yscale('log')
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f'{v:g}'))
        ax.set_xticks(xs_sym)
        ax.set_xticklabels([f'{p}×{p}' for p in sym])
        ax.set_xlim(-0.4, len(sym) - 0.4)
        ax.set_xlabel('produttori × consumatori', color=INK2, fontsize=9)
        ax.set_title('Senza lavoro per messaggio (W=0)' if w == 0 else f'Con lavoro per messaggio (W={w})',
                     color=INK, fontsize=11, loc='left')
        # Barre per le configurazioni asimmetriche.
        bx = axes[1][j]
        width = 0.26
        for i, q in enumerate(KINDS):
            xs = [k + (i - 1) * width for k in range(len(ASYM))]
            meds = [st.median(d[(w, p, c, q)]) for p, c in ASYM]
            lo = [m - min(d[(w, p, c, q)]) for m, (p, c) in zip(meds, ASYM)]
            hi = [max(d[(w, p, c, q)]) - m for m, (p, c) in zip(meds, ASYM)]
            bx.bar(xs, meds, width=width - 0.03, color=COLOR[q], hatch=HATCH[q], edgecolor='white', linewidth=0.6,
                   yerr=[lo, hi], error_kw={'ecolor': INK2, 'elinewidth': 0.9, 'capsize': 2}, label=LABEL[q])
        style(bx)
        bx.set_xticks(range(len(ASYM)))
        bx.set_xticklabels([f'{p}×{c}' for p, c in ASYM])
        bx.set_xlabel('produttori × consumatori', color=INK2, fontsize=9)
        bx.set_title('Configurazioni asimmetriche', color=INK, fontsize=10.5, loc='left')
    axes[0][0].set_ylabel('milioni di messaggi/s (scala log)', color=INK2, fontsize=9.5)
    axes[1][0].set_ylabel('milioni di messaggi/s', color=INK2, fontsize=9.5)
    top = max(ax.get_ylim()[1] for ax in axes[1])
    for ax in axes[1]:
        ax.set_ylim(0, top)
    lo0 = min(ax.get_ylim()[0] for ax in axes[0])
    hi0 = max(ax.get_ylim()[1] for ax in axes[0])
    for ax in axes[0]:
        ax.set_ylim(lo0, hi0)
    axes[0][0].legend(frameon=False, fontsize=9, loc='upper left', labelcolor=INK)
    where = {'libero': 'thread liberi', 'fisso': 'thread su CPU fissate',
             'pin': 'ogni thread su una CPU precisa'}.get(place, place)
    fig.suptitle('PW-c contro code MPMC condivise: 16 milioni di messaggi, capacità 1024, mediana di 5 run '
                 f'(fascia e baffi = min–max), {where}', color=INK, fontsize=11.5, x=0.01, ha='left')
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    name = f'bench_pwc_{place}' if has_place else 'bench_pwc'
    for ext in ('png', 'pdf'):
        fig.savefig(folder / f'{name}.{ext}', dpi=200)
    print('salvato', folder / f'{name}.png')


if __name__ == '__main__':
    main()
