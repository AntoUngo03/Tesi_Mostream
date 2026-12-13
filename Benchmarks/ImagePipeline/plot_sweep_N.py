#!/usr/bin/env python3
"""Grafici della sweep del grado di parallelismo di ImagePipeline (run_sweep_N.sh).

Tre famiglie di configurazioni (1-N-N-N-1, 1-N-N-N-N, N-N-N-N-N), code Vyukov e Rigtorp,
512x512, runtime standard, 60 s, 5 ripetizioni. Stampa la tabella delle mediane e salva nella
cartella della campagna, in PNG e PDF:
  sweep_N   riga 1: throughput mediano in funzione di N (banda = min-max delle ripetizioni)
            riga 2: Rigtorp rispetto a Vyukov (rapporto delle mediane, in %)
Sotto ogni N e indicato il numero totale di thread; la linea tratteggiata segna i 28 core fisici.

Uso: python3 plot_sweep_N.py <cartella_campagna>
"""
import argparse
import csv
import statistics as st
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

QUEUES = ('vyukov', 'rigtorp')
LABEL = {'vyukov': 'Vyukov', 'rigtorp': 'Rigtorp'}
COLOR = {'vyukov': '#257de0', 'rigtorp': '#f47230'}   # stessi colori di plot_campaign_4code.py
MARKER = {'vyukov': 'o', 'rigtorp': 's'}
FAMILIES = ('1-N-N-N-1', '1-N-N-N-N', 'N-N-N-N-N')
THREADS = {'1-N-N-N-1': lambda n: 3 * n + 2, '1-N-N-N-N': lambda n: 4 * n + 1, 'N-N-N-N-N': lambda n: 5 * n}
CORES = 28
INK, INK2, GRID = '#0b0b0b', '#52514e', '#e4e3df'


def load(folder):
    d = defaultdict(list)
    with open(folder / 'results_sweep.csv') as f:
        for r in csv.DictReader(f):
            d[(r['family'], int(r['N']), r['queue'])].append(float(r['throughput']))
    # N=1 e la stessa configurazione 1-1-1-1-1 per tutte le famiglie: misurata una volta sola
    for fam in FAMILIES[1:]:
        for q in QUEUES:
            d[(fam, 1, q)] = d[('1-N-N-N-1', 1, q)]
    return d


def style(ax):
    for s in ('top', 'right'):
        ax.spines[s].set_visible(False)
    for s in ('left', 'bottom'):
        ax.spines[s].set_color(INK2)
    ax.tick_params(colors=INK2, labelsize=9)
    ax.grid(axis='y', color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('folder', type=Path)
    folder = ap.parse_args().folder
    d = load(folder)
    base = st.median(d[('1-N-N-N-1', 1, 'vyukov')])

    print(f"{'famiglia':10} {'N':>3} {'thr':>4} {'Vyukov':>8} {'Rigtorp':>8} {'R/V':>7} {'speedup V':>9} {'speedup R':>9}")
    for fam in FAMILIES:
        for n in sorted({k[1] for k in d if k[0] == fam}):
            v, r = st.median(d[(fam, n, 'vyukov')]), st.median(d[(fam, n, 'rigtorp')])
            print(f"{fam:10} {n:3d} {THREADS[fam](n):4d} {v:8.0f} {r:8.0f} {100 * (r / v - 1):+6.1f}% {v / base:9.2f} {r / base:9.2f}")

    fig, axes = plt.subplots(2, 3, figsize=(13, 6.6), sharey='row', gridspec_kw={'height_ratios': [2.2, 1]})
    for j, fam in enumerate(FAMILIES):
        Ns = sorted({k[1] for k in d if k[0] == fam})
        top, bot = axes[0][j], axes[1][j]
        for q in QUEUES:
            vals = [d[(fam, n, q)] for n in Ns]
            med = [st.median(v) / 1000 for v in vals]
            top.fill_between(Ns, [min(v) / 1000 for v in vals], [max(v) / 1000 for v in vals], color=COLOR[q], alpha=0.18, linewidth=0)
            top.plot(Ns, med, color=COLOR[q], marker=MARKER[q], markersize=6, linewidth=2, label=LABEL[q],
                     markeredgecolor='white', markeredgewidth=1)
        ratio = [100 * (st.median(d[(fam, n, 'rigtorp')]) / st.median(d[(fam, n, 'vyukov')]) - 1) for n in Ns]
        bot.axhline(0, color=INK2, linewidth=1)
        bot.plot(Ns, ratio, color=INK, marker='D', markersize=5, linewidth=1.6)
        top.set_title(fam, color=INK, fontsize=11, loc='left')
        xc = (CORES - THREADS[fam](0)) / (THREADS[fam](1) - THREADS[fam](0))   # N con 28 thread
        for ax in (top, bot):
            style(ax)
            ax.axvline(xc, color=INK2, linestyle='--', linewidth=1)
            ax.set_xlim(0, max(Ns) + 1)
            ax.set_xticks(Ns)
        top.set_xticklabels([])
        bot.set_xticklabels([f"{n}\n{THREADS[fam](n)}" for n in Ns])
        top.text(xc + 0.25, 1.5, f'{CORES} core fisici', color=INK2, fontsize=8.5, rotation=90, va='bottom')
        bot.set_xlabel('N  (sotto: thread totali)', color=INK2, fontsize=9)
    axes[0][0].set_ylabel('Throughput (migliaia di img/s)', color=INK2, fontsize=9.5)
    axes[1][0].set_ylabel('Rigtorp vs Vyukov (%)', color=INK2, fontsize=9.5)
    axes[0][0].set_ylim(0, 22)
    axes[0][0].legend(frameon=False, fontsize=9.5, loc='upper left', labelcolor=INK)
    fig.suptitle('ImagePipeline 512×512, runtime standard: throughput al variare del parallelismo '
                 '(mediana di 5 run da 60 s, banda = min–max)', color=INK, fontsize=11.5, x=0.01, ha='left')
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    for ext in ('png', 'pdf'):
        fig.savefig(folder / f'sweep_N.{ext}', dpi=200)
    print('salvato', folder / 'sweep_N.png')


if __name__ == '__main__':
    main()
