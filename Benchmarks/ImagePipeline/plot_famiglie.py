#!/usr/bin/env python3
"""Confronto diretto delle tre famiglie di configurazioni (1-N-N-N-1, 1-N-N-N-N, N-N-N-N-N).

Un pannello per lato dell'immagine (16, 32, 64, 128, 512), in ascissa il numero totale di thread,
in ordinata il throughput mediano con Rigtorp, una linea per famiglia. Serve a vedere a parità di
thread se conviene replicare anche Source e Sink.

Uso: python3 plot_famiglie.py <cartella sweepN_20261201> <cartella sweepN_small_20261202> <png di uscita>
"""
import csv
import statistics as st
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from plot_sweep_N import FAMILIES, THREADS, CORES, INK, INK2, style

# Slot categorici 3, 5, 7 della palette: diversi dal blu e dall'arancio usati per le code.
FAM_COLOR = {'1-N-N-N-1': '#00b894', '1-N-N-N-N': '#ee7fac', 'N-N-N-N-N': '#6a4ce2'}
FAM_MARKER = {'1-N-N-N-1': 'o', '1-N-N-N-N': 's', 'N-N-N-N-N': '^'}
QUEUE = 'rigtorp'


def load(big, small):
    d = defaultdict(list)
    with open(big / 'results_sweep.csv') as f:
        for r in csv.DictReader(f):
            d[(512, r['family'], int(r['N']), r['queue'])].append(float(r['throughput']))
    with open(small / 'results_sweep_small.csv') as f:
        for r in csv.DictReader(f):
            d[(int(r['size']), r['family'], int(r['N']), r['queue'])].append(float(r['throughput']))
    return d


def main():
    big, small, out = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
    d = load(big, small)
    sizes = [16, 32, 64, 128, 512]
    fig, axes = plt.subplots(1, 5, figsize=(16, 3.9))
    for ax, z in zip(axes, sizes):
        for fam in FAMILIES:
            Ns = sorted({k[2] for k in d if k[0] == z and k[1] == fam} | {1})
            pts = [(THREADS[fam](n), st.median(d[(z, fam if n > 1 else '1-N-N-N-1', n, QUEUE)])) for n in Ns]
            ax.plot([p[0] for p in pts], [p[1] / 1e3 for p in pts], color=FAM_COLOR[fam], marker=FAM_MARKER[fam],
                    markersize=4.5, linewidth=1.8, label=fam, markeredgecolor='white', markeredgewidth=0.8)
        style(ax)
        ax.axvline(CORES, color=INK2, linestyle='--', linewidth=1)
        ax.set_xlim(0, 58)
        ax.set_xticks([5, 14, 28, 42, 56])
        ax.set_ylim(bottom=0)
        ax.set_title(f'{z}×{z}', color=INK, fontsize=11, loc='left')
        ax.set_xlabel('thread totali', color=INK2, fontsize=9)
    axes[0].set_ylabel('migliaia di img/s (Rigtorp)', color=INK2, fontsize=9.5)
    axes[0].legend(frameon=False, fontsize=9, loc='upper left', labelcolor=INK)
    fig.suptitle('Le tre famiglie a parità di thread, runtime standard, coda Rigtorp '
                 '(mediana di 5 run; tratteggio = 28 core fisici)', color=INK, fontsize=11.5, x=0.01, ha='left')
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    fig.savefig(out, dpi=200)
    print('salvato', out)


if __name__ == '__main__':
    main()
