#!/usr/bin/env python3
"""Grafici della campagna Spike Detection con il Communicator a EOS espliciti (run_campaign_eos.sh).

Produce nella cartella della campagna, in PNG e PDF:
  throughput      throughput mediano per configurazione, Vyukov e Rigtorp; un pannello per runtime;
                  barrette = minimo e massimo sulle ripetizioni
  rapporto        Rigtorp/Vyukov (rapporto delle mediane) con IC 95% bootstrap; 1 = parità
  vs_20261029     throughput di oggi / campagna del 29/10 (vecchio protocollo di chiusura),
                  a parità di runtime, configurazione e coda, con IC 95% bootstrap

Uso: python3 plot_campaign_eos.py <cartella_campagna> [campagna_20261029.csv]
"""
import argparse
import csv
import random
import statistics as st
from collections import defaultdict
from pathlib import Path

QUEUES = ('vyukov', 'rigtorp')
LABEL = {'vyukov': 'Vyukov', 'rigtorp': 'Rigtorp'}
COLOR = {'vyukov': '#2a78d6', 'rigtorp': '#eb6834'}  # slot 1 e 2 della palette categoriale
RUNTIME_TITLE = {'std': 'Runtime standard (EOS espliciti, pop bloccante)',
                 'coop': 'Runtime cooperativo (flag closed, try_pop)'}
INK, INK2, GRID = '#0b0b0b', '#52514e', '#e4e3df'


def load(path, lib=None):
    data = defaultdict(list)
    with open(path, newline='') as f:
        for r in csv.DictReader(f):
            if lib and r.get('lib') != lib:
                continue
            if r['throughput']:
                data[(r['runtime'], int(r['ma']), int(r['sd']), r['queue'])].append(float(r['throughput']) / 1e6)
    return data


def boot_ratio(a, b, rng, n=10000):
    rs = sorted(st.median(rng.choices(a, k=len(a))) / st.median(rng.choices(b, k=len(b))) for _ in range(n))
    return st.median(a) / st.median(b), rs[int(0.025 * n)], rs[int(0.975 * n)]


def style(ax, ylabel):
    for s in ('top', 'right'):
        ax.spines[s].set_visible(False)
    for s in ('left', 'bottom'):
        ax.spines[s].set_color(INK2)
    ax.tick_params(colors=INK2, labelsize=9)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_ylabel(ylabel, color=INK2, fontsize=9)


def save(fig, out, name):
    for ext in ('png', 'pdf'):
        fig.savefig(out / f'{name}.{ext}', dpi=200, bbox_inches='tight')


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('campagna', type=Path)
    p.add_argument('old_csv', type=Path, nargs='?')
    args = p.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt

    new = load(args.campagna / 'campagna.csv')
    runtimes = [rt for rt in ('std', 'coop') if any(k[0] == rt for k in new)]
    cfgs = sorted({(k[1], k[2]) for k in new})
    xt = [f'{ma}+{sd}' for ma, sd in cfgs]
    x = list(range(len(cfgs)))
    rng = random.Random(42)

    # 1. throughput: un pannello per runtime, ognuno con la propria scala
    fig, axes = plt.subplots(1, len(runtimes), figsize=(5.2 * len(runtimes), 3.8), squeeze=False)
    w = 0.38
    for ax, rt in zip(axes[0], runtimes):
        for i, q in enumerate(QUEUES):
            vals = [new[(rt, ma, sd, q)] for ma, sd in cfgs]
            med = [st.median(v) for v in vals]
            lo = [m - min(v) for m, v in zip(med, vals)]
            hi = [max(v) - m for m, v in zip(med, vals)]
            pos = [xi + (i - 0.5) * (w + 0.02) for xi in x]
            ax.bar(pos, med, width=w, color=COLOR[q], label=LABEL[q], zorder=2)
            ax.errorbar(pos, med, yerr=[lo, hi], fmt='none', ecolor=INK2, elinewidth=1, capsize=2.5, zorder=3)
        ax.set_xticks(x, xt)
        ax.set_xlabel('repliche MovingAverage + SpikeDetector', color=INK2, fontsize=9)
        ax.set_title(RUNTIME_TITLE[rt], color=INK, fontsize=10, loc='left')
        style(ax, 'throughput (M tuple/s)')
    axes[0][0].legend(frameon=False, fontsize=9, loc='upper left')
    fig.suptitle('Spike Detection in MoStream: throughput per coda (mediana, min–max su 10 ripetizioni)',
                 color=INK, fontsize=11, x=0.01, ha='left')
    fig.tight_layout()
    save(fig, args.campagna, 'throughput')
    plt.close(fig)

    # 2. rapporto Rigtorp/Vyukov con IC 95%
    fig, axes = plt.subplots(1, len(runtimes), figsize=(5.2 * len(runtimes), 3.4), squeeze=False, sharey=True)
    for ax, rt in zip(axes[0], runtimes):
        r = [boot_ratio(new[(rt, ma, sd, 'rigtorp')], new[(rt, ma, sd, 'vyukov')], rng) for ma, sd in cfgs]
        ax.axhline(1.0, color=INK2, linewidth=1, linestyle='--', zorder=1)
        ax.errorbar(x, [m for m, _, _ in r], yerr=[[m - l for m, l, _ in r], [h - m for m, _, h in r]],
                    fmt='o', color=INK, markersize=7, elinewidth=1.5, capsize=3, zorder=3)
        for xi, (m, _, h) in zip(x, r):
            ax.annotate(f'{m:.2f}', (xi, h), textcoords='offset points', xytext=(0, 5),
                        ha='center', fontsize=9, color=INK)
        ax.set_xticks(x, xt)
        ax.set_xlim(-0.5, len(x) - 0.5)
        ax.set_xlabel('repliche MovingAverage + SpikeDetector', color=INK2, fontsize=9)
        ax.set_title(RUNTIME_TITLE[rt], color=INK, fontsize=10, loc='left')
        style(ax, 'Rigtorp / Vyukov')
    axes[0][0].set_ylim(0.8, None)
    fig.suptitle('Rapporto dei throughput mediani Rigtorp / Vyukov (IC 95% bootstrap; >1 favorisce Rigtorp)',
                 color=INK, fontsize=11, x=0.01, ha='left')
    fig.tight_layout()
    save(fig, args.campagna, 'rapporto')
    plt.close(fig)

    # 3. oggi / 29 ottobre, per coda
    if args.old_csv:
        old = load(args.old_csv, lib='main')
        fig, axes = plt.subplots(1, len(runtimes), figsize=(5.2 * len(runtimes), 3.4), squeeze=False, sharey=True)
        for ax, rt in zip(axes[0], runtimes):
            ax.axhline(1.0, color=INK2, linewidth=1, linestyle='--', zorder=1)
            for i, q in enumerate(QUEUES):
                keys = [(rt, ma, sd, q) for ma, sd in cfgs if (rt, ma, sd, q) in old]
                xs = [x[cfgs.index((k[1], k[2]))] + (i - 0.5) * 0.22 for k in keys]
                r = [boot_ratio(new[k], old[k], rng) for k in keys]
                ax.errorbar(xs, [m for m, _, _ in r], yerr=[[m - l for m, l, _ in r], [h - m for m, _, h in r]],
                            fmt='o', color=COLOR[q], markersize=7, elinewidth=1.5, capsize=3,
                            markeredgecolor='white', markeredgewidth=1.5, label=LABEL[q], zorder=3)
            ax.set_xticks(x, xt)
            ax.set_xlim(-0.5, len(x) - 0.5)
            ax.set_xlabel('repliche MovingAverage + SpikeDetector', color=INK2, fontsize=9)
            ax.set_title(RUNTIME_TITLE[rt], color=INK, fontsize=10, loc='left')
            style(ax, 'throughput oggi / 29 ottobre')
        axes[0][0].legend(frameon=False, fontsize=9, loc='upper right')
        axes[0][0].set_ylim(0.85, None)
        fig.suptitle('Effetto del nuovo Communicator: throughput mediano rispetto alla campagna del 29/10\n'
                     '(IC 95% bootstrap; il runtime cooperativo non è cambiato e fa da controllo)',
                     color=INK, fontsize=11, x=0.01, ha='left')
        fig.tight_layout()
        save(fig, args.campagna, 'vs_20261029')
        plt.close(fig)


if __name__ == '__main__':
    main()
