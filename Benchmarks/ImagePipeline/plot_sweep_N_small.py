#!/usr/bin/env python3
"""Grafici della sweep del grado di parallelismo con immagini piccole (run_sweep_N_small.sh).

Stampa la tabella delle mediane e salva nella cartella della campagna, in PNG e PDF:
  sweep_N_small_tp     throughput in funzione di N: una riga per lato, una colonna per famiglia
                       (banda = min-max delle 5 ripetizioni); scala y propria per ogni riga
  sweep_N_small_ratio  Rigtorp rispetto a Vyukov (rapporto delle mediane, %), una linea per lato
Sotto ogni N e indicato il numero totale di thread; la linea tratteggiata segna i 28 core fisici.

Uso: python3 plot_sweep_N_small.py <cartella_campagna>
"""
import argparse
import csv
import statistics as st
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from plot_sweep_N import QUEUES, LABEL, COLOR, MARKER, FAMILIES, THREADS, CORES, INK, INK2, style

# Lato dell'immagine: grandezza ordinata, quindi una sola tinta neutra dal chiaro allo scuro
SIZE_COLOR = {16: '#a3a29e', 32: '#7a7975', 64: '#4a4946', 128: '#0b0b0b'}
SIZE_MARKER = {16: 'o', 32: 's', 64: '^', 128: 'D'}


def load(folder):
    d = defaultdict(list)
    with open(folder / 'results_sweep_small.csv') as f:
        for r in csv.DictReader(f):
            d[(int(r['size']), r['family'], int(r['N']), r['queue'])].append(float(r['throughput']))
    sizes = sorted({k[0] for k in d})
    for z in sizes:   # N=1 e 1-1-1-1-1 per tutte le famiglie
        for fam in FAMILIES[1:]:
            for q in QUEUES:
                d[(z, fam, 1, q)] = d[(z, '1-N-N-N-1', 1, q)]
    return d, sizes


def Ns_of(d, z, fam):
    return sorted({k[2] for k in d if k[0] == z and k[1] == fam})


def ratio(d, z, fam, n):
    return 100 * (st.median(d[(z, fam, n, 'rigtorp')]) / st.median(d[(z, fam, n, 'vyukov')]) - 1)


def xaxis(ax, fam, Ns, labels):
    xc = (CORES - THREADS[fam](0)) / (THREADS[fam](1) - THREADS[fam](0))
    style(ax)
    ax.axvline(xc, color=INK2, linestyle='--', linewidth=1)
    ax.set_xlim(0, max(Ns) + 1)
    ax.set_xticks(Ns)
    ax.set_xticklabels([f"{n}\n{THREADS[fam](n)}" for n in Ns] if labels else [])
    return xc


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('folder', type=Path)
    folder = ap.parse_args().folder
    d, sizes = load(folder)

    print(f"{'lato':>4} {'famiglia':10} {'N':>3} {'thr':>4} {'Vyukov':>9} {'Rigtorp':>9} {'R/V':>7} {'spV':>5} {'spR':>5}")
    for z in sizes:
        b = st.median(d[(z, '1-N-N-N-1', 1, 'vyukov')])
        for fam in FAMILIES:
            for n in Ns_of(d, z, fam):
                v, r = (d[(z, fam, n, q)] for q in QUEUES)
                sp = lambda x: (max(x) - min(x)) / st.median(x) * 100
                print(f"{z:4d} {fam:10} {n:3d} {THREADS[fam](n):4d} {st.median(v):9.0f} {st.median(r):9.0f} "
                      f"{ratio(d, z, fam, n):+6.1f}% {sp(v):4.1f}% {sp(r):4.1f}%  speedupV={st.median(v) / b:5.2f}")

    # throughput
    fig, axes = plt.subplots(len(sizes), 3, figsize=(13, 3.0 * len(sizes) + 0.8), sharey='row')
    for i, z in enumerate(sizes):
        for j, fam in enumerate(FAMILIES):
            ax, Ns = axes[i][j], Ns_of(d, z, fam)
            for q in QUEUES:
                vals = [d[(z, fam, n, q)] for n in Ns]
                ax.fill_between(Ns, [min(v) / 1e3 for v in vals], [max(v) / 1e3 for v in vals], color=COLOR[q], alpha=0.18, linewidth=0)
                ax.plot(Ns, [st.median(v) / 1e3 for v in vals], color=COLOR[q], marker=MARKER[q], markersize=5, linewidth=2,
                        label=LABEL[q], markeredgecolor='white', markeredgewidth=1)
            xaxis(ax, fam, Ns, i == len(sizes) - 1)
            ax.set_ylim(bottom=0)
            if i == 0:
                ax.set_title(fam, color=INK, fontsize=11, loc='left')
            if j == 0:
                ax.set_ylabel(f'{z}×{z}\nmigliaia di img/s', color=INK2, fontsize=9.5)
        if i == len(sizes) - 1:
            for ax in axes[i]:
                ax.set_xlabel('N  (sotto: thread totali)', color=INK2, fontsize=9)
    axes[0][0].legend(frameon=False, fontsize=9.5, loc='upper left', labelcolor=INK)
    fig.suptitle('ImagePipeline, immagini piccole, runtime standard: throughput al variare del parallelismo '
                 '(mediana di 5 run da 20 s, banda = min–max; tratteggio = 28 core fisici)', color=INK, fontsize=11, x=0.01, ha='left')
    fig.tight_layout(rect=(0, 0, 1, 0.975))
    for ext in ('png', 'pdf'):
        fig.savefig(folder / f'sweep_N_small_tp.{ext}', dpi=200)

    # Rigtorp vs Vyukov
    fig, axes = plt.subplots(1, 3, figsize=(13, 4.2), sharey=True)
    for j, fam in enumerate(FAMILIES):
        ax = axes[j]
        ax.axhline(0, color=INK2, linewidth=1)
        for z in sizes:
            Ns = Ns_of(d, z, fam)
            ax.plot(Ns, [ratio(d, z, fam, n) for n in Ns], color=SIZE_COLOR[z], marker=SIZE_MARKER[z], markersize=5,
                    linewidth=1.8, label=f'{z}×{z}')
        xaxis(ax, fam, Ns_of(d, sizes[0], fam), True)
        ax.set_title(fam, color=INK, fontsize=11, loc='left')
        ax.set_xlabel('N  (sotto: thread totali)', color=INK2, fontsize=9)
    axes[0].set_ylabel('Rigtorp vs Vyukov (%)', color=INK2, fontsize=9.5)
    axes[0].legend(frameon=False, fontsize=9, loc='upper left', labelcolor=INK, title='lato', title_fontsize=9)
    fig.suptitle('Rigtorp rispetto a Vyukov (rapporto delle mediane), immagini piccole, runtime standard',
                 color=INK, fontsize=11, x=0.01, ha='left')
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    for ext in ('png', 'pdf'):
        fig.savefig(folder / f'sweep_N_small_ratio.{ext}', dpi=200)
    print('salvati sweep_N_small_tp e sweep_N_small_ratio in', folder)


if __name__ == '__main__':
    main()
