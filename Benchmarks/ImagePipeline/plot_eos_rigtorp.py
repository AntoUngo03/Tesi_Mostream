#!/usr/bin/env python3
"""Grafici del confronto EOS espliciti / impliciti con Rigtorp (run_eos_rigtorp.sh).

Stampa la tabella delle mediane e salva nella cartella della campagna, in PNG e PDF:
  eos_rigtorp   riga 1: throughput in funzione di N per ogni lato, esplicito e implicito
                        (banda = min-max delle 5 ripetizioni);
                riga 2: esplicito rispetto a implicito, in % (sopra 0 conviene l'EOS esplicito).

Uso: python3 plot_eos_rigtorp.py <cartella_campagna>
"""
import csv
import statistics as st
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from plot_sweep_N import CORES, INK, INK2, style

MODES = ('esplicito', 'implicito')
LABEL = {'esplicito': 'EOS espliciti (pop bloccante)', 'implicito': 'EOS impliciti (flag closed, try_pop)'}
COLOR = {'esplicito': '#0b0b0b', 'implicito': '#f2a600'}
MARKER = {'esplicito': 'o', 'implicito': 's'}


def main():
    folder = Path(sys.argv[1])
    d = defaultdict(list)
    with open(folder / 'results_eos.csv') as f:
        for r in csv.DictReader(f):
            d[(int(r['size']), int(r['N']), r['protocol'])].append(float(r['throughput']))
    sizes = sorted({k[0] for k in d})
    Ns = sorted({k[1] for k in d})
    sp = lambda x: (max(x) - min(x)) / st.median(x) * 100
    wins = lambda a, b: sum(x > y for x, y in zip(a, b))   # ripetizioni (stesso indice) vinte da a

    print(f"{'lato':>4} {'N':>3} {'thr':>4} {'esplicito':>10} {'implicito':>10} {'E/I':>7} {'spE':>5} {'spI':>5} vinteE")
    for z in sizes:
        for n in Ns:
            e, i = d[(z, n, 'esplicito')], d[(z, n, 'implicito')]
            me, mi = st.median(e), st.median(i)
            print(f"{z:4d} {n:3d} {3 * n + 2:4d} {me:10.0f} {mi:10.0f} {100 * (me / mi - 1):+6.1f}% "
                  f"{sp(e):4.1f}% {sp(i):4.1f}%  {wins(e, i)}/{len(e)}")

    xc = (CORES - 2) / 3
    fig, axes = plt.subplots(2, len(sizes), figsize=(16, 6.2), sharex=True, gridspec_kw={'height_ratios': [2, 1]})
    for j, z in enumerate(sizes):
        top, bot = axes[0][j], axes[1][j]
        for m in MODES:
            vals = [d[(z, n, m)] for n in Ns]
            top.fill_between(Ns, [min(v) / 1e3 for v in vals], [max(v) / 1e3 for v in vals], color=COLOR[m], alpha=0.15, linewidth=0)
            top.plot(Ns, [st.median(v) / 1e3 for v in vals], color=COLOR[m], marker=MARKER[m], markersize=5, linewidth=2,
                     label=LABEL[m], markeredgecolor='white', markeredgewidth=1)
        ratio = [100 * (st.median(d[(z, n, 'esplicito')]) / st.median(d[(z, n, 'implicito')]) - 1) for n in Ns]
        bot.axhline(0, color=INK2, linewidth=1)
        bot.plot(Ns, ratio, color=INK, marker='D', markersize=4.5, linewidth=1.6)
        for ax in (top, bot):
            style(ax)
            ax.axvline(xc, color=INK2, linestyle='--', linewidth=1)
            ax.set_xticks(Ns)
        top.set_ylim(bottom=0)
        top.set_title(f'{z}×{z}', color=INK, fontsize=11, loc='left')
        bot.set_xticklabels([f"{n}\n{3 * n + 2}" for n in Ns])
        bot.set_xlabel('N  (sotto: thread)', color=INK2, fontsize=9)
    # Stessa scala per tutte le differenze, così i pannelli si confrontano a colpo d'occhio.
    lo = min(min(ax.get_ylim()[0] for ax in axes[1]), -5)
    hi = max(ax.get_ylim()[1] for ax in axes[1])
    for ax in axes[1]:
        ax.set_ylim(lo, hi)
    axes[0][0].set_ylabel('migliaia di img/s', color=INK2, fontsize=9.5)
    axes[1][0].set_ylabel('esplicito vs\nimplicito (%)', color=INK2, fontsize=9.5)
    axes[0][0].legend(frameon=False, fontsize=8.5, loc='upper left', labelcolor=INK)
    fig.suptitle('Rigtorp, runtime standard, configurazioni 1-N-N-N-1: EOS espliciti contro EOS impliciti '
                 '(mediana di 5 run, banda = min–max; tratteggio = 28 core fisici)', color=INK, fontsize=11.5, x=0.01, ha='left')
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    for ext in ('png', 'pdf'):
        fig.savefig(folder / f'eos_rigtorp.{ext}', dpi=200)
    print('salvato', folder / 'eos_rigtorp.png')


if __name__ == '__main__':
    main()
