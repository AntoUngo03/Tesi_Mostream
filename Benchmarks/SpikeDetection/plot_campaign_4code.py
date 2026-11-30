#!/usr/bin/env python3
"""Tabelle e grafici della campagna Spike Detection con quattro code (run_campaign_4code.sh).

Stampa le mediane per coda, i rapporti rispetto a Vyukov con IC 95% bootstrap, il coefficiente
di variazione e, se si passa la cartella della campagna del 24/11, Vyukov e Rigtorp di oggi
rispetto ad allora. Produce nella cartella della campagna, in PNG e PDF:
  throughput   throughput mediano per configurazione e coda, un pannello per runtime;
               barrette = minimo e massimo sulle ripetizioni
  rapporto     throughput mediano di ogni coda / Vyukov, con IC 95% bootstrap; 1 = parità

Uso: python3 plot_campaign_4code.py <cartella_campagna> [<campagna_eos_20261124>]
"""
import argparse
import csv
import random
import statistics as st
from collections import defaultdict
from pathlib import Path

QUEUES = ('vyukov', 'rigtorp', 'tsigas', 'wcq')
LABEL = {'vyukov': 'Vyukov', 'rigtorp': 'Rigtorp', 'tsigas': 'Tsigas–Zhang', 'wcq': 'wCQ'}
# slot 1-4 della palette categoriale, gli stessi dei grafici ImagePipeline
COLOR = {'vyukov': '#257de0', 'rigtorp': '#f47230', 'tsigas': '#00b894', 'wcq': '#f2a600'}
MARKER = {'vyukov': 'o', 'rigtorp': 's', 'tsigas': '^', 'wcq': 'D'}
HATCH = {'vyukov': '', 'rigtorp': '///', 'tsigas': '...', 'wcq': '\\\\\\'}
RUNTIME_TITLE = {'std': 'Runtime standard (EOS espliciti, pop bloccante)',
                 'coop': 'Runtime cooperativo (flag closed, try_pop)'}
INK, INK2, GRID = '#0b0b0b', '#52514e', '#e4e3df'


def load(path):
    data, lost = defaultdict(list), []
    with open(path, newline='') as f:
        for r in csv.DictReader(f):
            if not r['throughput']:
                lost.append(f"esecuzione senza risultato: {r['runtime']} {r['ma']}+{r['sd']} rep{r['rep']} {r['queue']}")
                continue
            if not (r['tuples'] == r['averaged'] == r['detected']):
                lost.append(f"tuple perse: {r['runtime']} {r['ma']}+{r['sd']} rep{r['rep']} {r['queue']}")
            data[(r['runtime'], int(r['ma']), int(r['sd']), r['queue'])].append(float(r['throughput']) / 1e6)
    return data, lost


def boot_ratio(a, b, rng, n=10000):
    rs = sorted(st.median(rng.choices(a, k=len(a))) / st.median(rng.choices(b, k=len(b))) for _ in range(n))
    return st.median(a) / st.median(b), rs[int(0.025 * n)], rs[int(0.975 * n)]


def cv(v):
    return 100 * st.stdev(v) / st.mean(v) if len(v) > 1 else 0.0


def style(ax, ylabel):
    for s in ('top', 'right'):
        ax.spines[s].set_visible(False)
    for s in ('left', 'bottom'):
        ax.spines[s].set_color(INK2)
    ax.tick_params(colors=INK2, labelsize=9)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_ylabel(ylabel, color=INK2, fontsize=9)


def save(fig, out, name, top):
    fig.tight_layout(rect=(0, 0, 1, top))
    for ext in ('png', 'pdf'):
        fig.savefig(out / f'{name}.{ext}', dpi=200, bbox_inches='tight')


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('campagna', type=Path)
    p.add_argument('precedente', type=Path, nargs='?')
    args = p.parse_args()

    new, problems = load(args.campagna / 'campagna.csv')
    old = load(args.precedente / 'campagna.csv')[0] if args.precedente else {}
    runtimes = [rt for rt in ('std', 'coop') if any(k[0] == rt for k in new)]
    cfgs = sorted({(k[1], k[2]) for k in new})
    rng = random.Random(42)

    print('\n'.join(problems) if problems else 'nessuna tupla persa, nessuna esecuzione fallita')
    head = (f"{'condizione':<14}{'n':>3}" + ''.join(f'{LABEL[q]:>14}' for q in QUEUES)
            + ''.join(f"{q[0].upper() + '/V [IC 95%]':>24}" for q in QUEUES[1:]) + '  CV% V/R/T/W')
    print('\nThroughput mediano (M tuple/s)\n' + head)
    ratios = {}
    for rt in runtimes:
        for ma, sd in cfgs:
            v = {q: new[(rt, ma, sd, q)] for q in QUEUES}
            line = f'{rt} {ma}+{sd}'.ljust(14) + f'{len(v["vyukov"]):>3}'
            line += ''.join(f'{st.median(v[q]):>14.3f}' for q in QUEUES)
            for q in QUEUES[1:]:
                r = ratios[(rt, ma, sd, q)] = boot_ratio(v[q], v['vyukov'], rng)
                line += f'{r[0]:>8.3f} [{r[1]:.3f},{r[2]:.3f}]'
            line += '  ' + '/'.join(f'{cv(v[q]):.1f}' for q in QUEUES)
            if old:
                line += '  | oggi/24-11 ' + ' '.join(
                    f'{q[0].upper()} {st.median(v[q]) / st.median(old[(rt, ma, sd, q)]):.3f}'
                    for q in ('vyukov', 'rigtorp') if (rt, ma, sd, q) in old)
            print(line)

    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    xt = [f'{ma}+{sd}' for ma, sd in cfgs]
    x = list(range(len(cfgs)))

    # 1. throughput: un pannello per runtime, ognuno con la propria scala
    fig, axes = plt.subplots(1, len(runtimes), figsize=(5.8 * len(runtimes), 4.0), squeeze=False)
    w = 0.2
    for ax, rt in zip(axes[0], runtimes):
        for i, q in enumerate(QUEUES):
            vals = [new[(rt, ma, sd, q)] for ma, sd in cfgs]
            med = [st.median(v) for v in vals]
            pos = [xi + (i - 1.5) * w for xi in x]
            ax.bar(pos, med, width=w, color=COLOR[q], hatch=HATCH[q], edgecolor='white', linewidth=0.8,
                   label=LABEL[q], zorder=2)
            ax.errorbar(pos, med, yerr=[[m - min(v) for m, v in zip(med, vals)],
                                        [max(v) - m for m, v in zip(med, vals)]],
                        fmt='none', ecolor=INK2, elinewidth=1, capsize=2.5, zorder=3)
        # le barre troppo basse per essere viste portano il proprio valore
        top = ax.get_ylim()[1]
        for i, q in enumerate(QUEUES):
            for xi, (ma, sd) in zip(x, cfgs):
                m = st.median(new[(rt, ma, sd, q)])
                if m < 0.04 * top:
                    ax.annotate(f'{m * 1000:.0f}k' if m < 0.1 else f'{m:.2f}', (xi + (i - 1.5) * w, m),
                                textcoords='offset points', xytext=(0, 9), ha='center', fontsize=7.5, color=INK)
        ax.set_xticks(x, xt)
        ax.set_xlabel('repliche MovingAverage + SpikeDetector', color=INK2, fontsize=9)
        ax.set_title(RUNTIME_TITLE[rt], color=INK, fontsize=10, loc='left')
        style(ax, 'throughput (M tuple/s)')
    h, l = axes[0][0].get_legend_handles_labels()
    fig.legend(h, l, frameon=False, fontsize=9, loc='upper left', ncol=4, bbox_to_anchor=(0.01, 0.955))
    fig.suptitle('Spike Detection in MoStream: throughput per coda (mediana, min–max su 10 ripetizioni da 10 s)',
                 color=INK, fontsize=11, x=0.01, ha='left')
    save(fig, args.campagna, 'throughput', 0.92)
    plt.close(fig)

    # 2. rapporto rispetto a Vyukov con IC 95%
    fig, axes = plt.subplots(1, len(runtimes), figsize=(5.8 * len(runtimes), 3.8), squeeze=False, sharey=True)
    for ax, rt in zip(axes[0], runtimes):
        ax.axhline(1.0, color=INK2, linewidth=1, linestyle='--', zorder=1)
        for i, q in enumerate(QUEUES[1:]):
            r = [ratios[(rt, ma, sd, q)] for ma, sd in cfgs]
            xs = [xi + (i - 1) * 0.2 for xi in x]
            ax.errorbar(xs, [m for m, _, _ in r], yerr=[[m - lo for m, lo, _ in r], [hi - m for m, _, hi in r]],
                        fmt=MARKER[q], color=COLOR[q], markersize=7, elinewidth=1.5, capsize=3,
                        markeredgecolor='white', markeredgewidth=1.2, label=f'{LABEL[q]} / Vyukov', zorder=3)
        ax.set_xticks(x, xt)
        ax.set_xlim(-0.5, len(x) - 0.5)
        ax.set_xlabel('repliche MovingAverage + SpikeDetector', color=INK2, fontsize=9)
        ax.set_title(RUNTIME_TITLE[rt], color=INK, fontsize=10, loc='left')
        style(ax, 'throughput / Vyukov')
    axes[0][0].set_ylim(0, None)
    h, l = axes[0][0].get_legend_handles_labels()
    fig.legend(h, l, frameon=False, fontsize=9, loc='upper left', ncol=3, bbox_to_anchor=(0.01, 0.955))
    fig.suptitle('Rapporto dei throughput mediani rispetto a Vyukov (IC 95% bootstrap; >1 batte Vyukov)',
                 color=INK, fontsize=11, x=0.01, ha='left')
    save(fig, args.campagna, 'rapporto', 0.91)
    plt.close(fig)


if __name__ == '__main__':
    main()
