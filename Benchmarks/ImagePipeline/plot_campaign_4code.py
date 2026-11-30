#!/usr/bin/env python3
"""Analisi e grafici della campagna ImagePipeline con quattro code (run_campaign_4code.sh).

Stampa le tabelle: throughput mediano di Vyukov, Rigtorp, Tsigas-Zhang e wCQ, rapporto di ogni coda
rispetto a Vyukov con IC 95% bootstrap e coefficiente di variazione. Con una seconda cartella
(campagna Rigtorp/Vyukov del 24/11, stesso protocollo) confronta anche Vyukov e Rigtorp fra le due
campagne, come controllo di ripetibilita della macchina.

Salva nella cartella della campagna, in PNG e PDF:
  throughput_512   parte A: throughput per condizione e coda, un pannello per runtime
  rapporto_small   parte B: coda / Vyukov al variare del lato, un pannello per runtime e configurazione
  throughput_small parte B: throughput al variare del lato, un pannello per runtime e configurazione

Uso: python3 plot_campaign_4code.py <cartella_campagna> [<cartella campagna_eos_20261124>]
"""
import argparse
import csv
import random
import statistics as st
from collections import defaultdict
from pathlib import Path

QUEUES = ('vyukov', 'rigtorp', 'tsigas', 'wcq')
OTHERS = QUEUES[1:]
LABEL = {'vyukov': 'Vyukov', 'rigtorp': 'Rigtorp', 'tsigas': 'Tsigas–Zhang', 'wcq': 'wCQ'}
SHORT = {'vyukov': 'V', 'rigtorp': 'R', 'tsigas': 'T', 'wcq': 'W'}
# Slot categorici 1-4 della palette di riferimento, in ordine fisso (blu, arancio, acqua, giallo).
COLOR = {'vyukov': '#257de0', 'rigtorp': '#f47230', 'tsigas': '#00b894', 'wcq': '#f2a600'}
# Marcatori distinti: l'identita non e affidata al solo colore.
MARKER = {'vyukov': 'o', 'rigtorp': 's', 'tsigas': '^', 'wcq': 'D'}
HATCH = {'vyukov': '', 'rigtorp': '////', 'tsigas': '....', 'wcq': '\\\\\\\\'}
RT_TITLE = {'std': 'Runtime standard (EOS espliciti, pop bloccante)', 'coop': 'Runtime cooperativo (flag closed, try_pop)'}
RT_SHORT = {'std': 'standard', 'coop': 'cooperativo'}
INK, INK2, GRID = '#0b0b0b', '#52514e', '#e4e3df'
RNG = random.Random(42)


def boot_ratio(a, b, n=10000):
    rs = sorted(st.median(RNG.choices(a, k=len(a))) / st.median(RNG.choices(b, k=len(b))) for _ in range(n))
    return st.median(a) / st.median(b), rs[int(0.025 * n)], rs[int(0.975 * n)]


def read(path, key):
    """{chiave: {rep: {coda: throughput}}}"""
    d = defaultdict(lambda: defaultdict(dict))
    if not path.exists():
        return d
    for r in csv.DictReader(open(path)):
        if r.get('throughput'):
            d[key(r)][r['rep']][r['queue']] = float(r['throughput'])
    return d


def vals(d, k, q):
    return [v[q] for v in d[k].values() if q in v]


def cv(x):
    return st.pstdev(x) / st.mean(x) * 100 if len(x) > 1 else 0.0


def style(ax, ylabel, xlabel):
    for s in ('top', 'right'):
        ax.spines[s].set_visible(False)
    for s in ('left', 'bottom'):
        ax.spines[s].set_color(INK2)
    ax.tick_params(colors=INK2, labelsize=9)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_ylabel(ylabel, color=INK2, fontsize=9)
    ax.set_xlabel(xlabel, color=INK2, fontsize=9)


def top_legend(fig, ax):
    # Legenda in una riga fra il titolo e i pannelli: non copre mai i dati.
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc='upper left', bbox_to_anchor=(0.01, 0.955), ncol=len(labels),
               frameon=False, fontsize=9)


def save(fig, out, name, top=None):
    if top is None:
        fig.tight_layout()
    else:
        fig.tight_layout(rect=(0, 0, 1, top))
    for ext in ('png', 'pdf'):
        fig.savefig(out / f'{name}.{ext}', dpi=200, bbox_inches='tight')


def table(title, d, keys, fmt, old):
    print(f'\n== {title} ==')
    print(f'{"condizione":30} {"n":>2}  ' + '  '.join(f'{LABEL[q]:>12}' for q in QUEUES)
          + '  ' + '  '.join(f'{SHORT[q] + "/V [IC 95%]":>21}' for q in OTHERS) + '  CV% V/R/T/W')
    for k in keys:
        v = vals(d, k, 'vyukov')
        if not v:
            continue
        meds = '  '.join(f'{st.median(vals(d, k, q)):>12,.0f}' if vals(d, k, q) else f'{"-":>12}' for q in QUEUES)
        ratios = []
        for q in OTHERS:
            x = vals(d, k, q)
            if x:
                m, lo, hi = boot_ratio(x, v)
                ratios.append(f'{m:.3f} [{lo:.3f},{hi:.3f}]')
            else:
                ratios.append('-')
        cvs = '/'.join(f'{cv(vals(d, k, q)):.1f}' if vals(d, k, q) else '-' for q in QUEUES)
        line = f'{fmt(k):30} {len(v):>2}  {meds}  ' + '  '.join(f'{r:>21}' for r in ratios) + f'  {cvs}'
        if old is not None and old.get(k):
            parts = []
            for q in ('vyukov', 'rigtorp'):
                o, x = vals(old, k, q), vals(d, k, q)
                if o and x:
                    parts.append(f'{SHORT[q]} {st.median(x) / st.median(o):.3f}')
            if parts:
                line += '  | oggi/24-11 ' + ' '.join(parts)
        print(line)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('campagna', type=Path)
    p.add_argument('precedente', type=Path, nargs='?')
    args = p.parse_args()
    out = args.campagna

    keyA = lambda r: (r['runtime'], r['config'], int(r['workers']))
    keyB = lambda r: (int(r['size']), r['runtime'], r['config'])
    A = read(out / 'results_512.csv', keyA)
    Bd = read(out / 'results_small.csv', keyB)
    oldA = oldB = None
    if args.precedente:
        oldA = read(args.precedente / 'results_512.csv', keyA)
        oldB = read(args.precedente / 'results_small.csv', keyB)

    keysA = sorted(A, key=lambda k: (k[0] != 'std', k[1], -k[2]))
    keysB = sorted(Bd, key=lambda k: (k[1] != 'std', k[2] != '1-4-4-4-1', k[0]))
    table('Parte A, 512x512, 60 s (img/s)', A, keysA, lambda k: f'{k[0]} {k[1]} w={k[2]}', oldA)
    table('Parte B, lato variabile, 20 s (img/s)', Bd, keysB, lambda k: f'{k[1]} {k[2]} {k[0]}x{k[0]}', oldB)

    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams['hatch.color'] = 'white'
    plt.rcParams['hatch.linewidth'] = 0.8

    # 1. parte A: barre raggruppate, una per coda, separate da 2 px di fondo.
    if A:
        rts = [rt for rt in ('std', 'coop') if any(k[0] == rt for k in A)]
        fig, axes = plt.subplots(1, len(rts), figsize=(5.8 * len(rts), 4.0), squeeze=False,
                                 gridspec_kw={'width_ratios': [sum(1 for k in keysA if k[0] == rt) for rt in rts]})
        width = 0.8 / len(QUEUES)
        for ax, rt in zip(axes[0], rts):
            ks = [k for k in keysA if k[0] == rt]
            x = list(range(len(ks)))
            for i, q in enumerate(QUEUES):
                vs = [[t / 1000 for t in vals(A, k, q)] for k in ks]
                if not all(vs):
                    continue
                med = [st.median(v) for v in vs]
                pos = [xi + (i - (len(QUEUES) - 1) / 2) * width for xi in x]
                ax.bar(pos, med, width=width, color=COLOR[q], hatch=HATCH[q], edgecolor='white', linewidth=1,
                       label=LABEL[q], zorder=2)
                ax.errorbar(pos, med, yerr=[[m - min(v) for m, v in zip(med, vs)], [max(v) - m for m, v in zip(med, vs)]],
                            fmt='none', ecolor=INK2, elinewidth=1, capsize=2, zorder=3)
            ax.set_xticks(x, [f'{k[1]}\n{k[2]} {"thread" if rt == "std" else "worker"}' for k in ks])
            ax.set_title(RT_TITLE[rt], color=INK, fontsize=10, loc='left')
            style(ax, 'throughput (migliaia di img/s)', 'Source-Gray-Blur-Sharpen-Sink')
        axes[0][0].legend(frameon=False, fontsize=9, loc='upper left')
        fig.suptitle('ImagePipeline 512×512: throughput per coda (mediana, min–max su 5 ripetizioni da 60 s)',
                     color=INK, fontsize=11, x=0.01, ha='left')
        save(fig, out, 'throughput_512')
        plt.close(fig)

    # 2. e 3. parte B: piccoli multipli runtime x configurazione.
    if Bd:
        sizes = sorted({k[0] for k in Bd})
        cfgs = [c for c in ('1-4-4-4-1', '1-16-16-16-1') if any(k[2] == c for k in Bd)]
        rts = [rt for rt in ('std', 'coop') if any(k[1] == rt for k in Bd)]
        xs = list(range(len(sizes)))

        fig, axes = plt.subplots(len(rts), len(cfgs), figsize=(5.2 * len(cfgs), 3.4 * len(rts)), squeeze=False, sharey=True)
        for a, rt in enumerate(rts):
            for b, c in enumerate(cfgs):
                ax = axes[a][b]
                ax.axhline(1.0, color=INK2, linewidth=1, linestyle='--', zorder=1)
                for j, q in enumerate(OTHERS):
                    r = [boot_ratio(vals(Bd, (s, rt, c), q), vals(Bd, (s, rt, c), 'vyukov')) for s in sizes]
                    px = [x + (j - 1) * 0.12 for x in xs]
                    ax.errorbar(px, [m for m, _, _ in r], yerr=[[m - l for m, l, _ in r], [h - m for m, _, h in r]],
                                fmt=MARKER[q] + '-', color=COLOR[q], linewidth=2, markersize=7, elinewidth=1.4, capsize=3,
                                markeredgecolor='white', markeredgewidth=1.5, label=f'{LABEL[q]} / Vyukov', zorder=3)
                ax.set_xticks(xs, [f'{s}×{s}' for s in sizes])
                ax.set_title(f'{RT_SHORT[rt]}, {c}', color=INK, fontsize=10, loc='left')
                style(ax, 'throughput / Vyukov', 'lato dell\'immagine')
        top_legend(fig, axes[0][0])
        fig.suptitle('ImagePipeline: rapporto dei throughput mediani rispetto a Vyukov (IC 95% bootstrap; >1 batte Vyukov)',
                     color=INK, fontsize=11, x=0.01, ha='left')
        save(fig, out, 'rapporto_small', top=0.93)
        plt.close(fig)

        fig, axes = plt.subplots(len(rts), len(cfgs), figsize=(5.2 * len(cfgs), 3.4 * len(rts)), squeeze=False)
        for a, rt in enumerate(rts):
            for b, c in enumerate(cfgs):
                ax = axes[a][b]
                for q in QUEUES:
                    vs = [[t / 1000 for t in vals(Bd, (s, rt, c), q)] for s in sizes]
                    if not all(vs):
                        continue
                    med = [st.median(v) for v in vs]
                    ax.plot(xs, med, MARKER[q] + '-', color=COLOR[q], linewidth=2, markersize=6,
                            markeredgecolor='white', markeredgewidth=1.2, label=LABEL[q], zorder=3)
                    ax.fill_between(xs, [min(v) for v in vs], [max(v) for v in vs], color=COLOR[q], alpha=0.15, linewidth=0)
                ax.set_yscale('log')
                ax.set_xticks(xs, [f'{s}×{s}' for s in sizes])
                ax.set_title(f'{RT_SHORT[rt]}, {c}', color=INK, fontsize=10, loc='left')
                style(ax, 'migliaia di img/s (scala log)', 'lato dell\'immagine')
        top_legend(fig, axes[0][0])
        fig.suptitle('ImagePipeline: throughput al variare del lato (mediana; fascia = min–max su 5 ripetizioni da 20 s)',
                     color=INK, fontsize=11, x=0.01, ha='left')
        save(fig, out, 'throughput_small', top=0.93)
        plt.close(fig)


if __name__ == '__main__':
    main()
