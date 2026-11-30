#!/usr/bin/env python3
"""Analisi e grafici della campagna ImagePipeline con il Communicator a EOS espliciti (run_campaign_eos.sh).

Stampa le tabelle (mediane, rapporto Rigtorp/Vyukov con IC 95% bootstrap, vittorie per coppia,
confronto con la campagna del 27-28/10) e salva nella cartella della campagna, in PNG e PDF:
  throughput_512   parte A: throughput per condizione, Vyukov e Rigtorp, un pannello per runtime
  rapporto_small   parte B: Rigtorp/Vyukov al variare del lato dell'immagine, un pannello per runtime
  throughput_small parte B: throughput al variare del lato, un pannello per runtime e configurazione
  vs_ottobre       throughput di oggi / campagna del 27-28/10, a parità di coda e condizione

Uso: python3 plot_campaign_eos.py <cartella_campagna> [<cartella con i CSV del 27-28/10>]
"""
import argparse
import csv
import random
import statistics as st
from collections import defaultdict
from pathlib import Path

QUEUES = ('vyukov', 'rigtorp')
LABEL = {'vyukov': 'Vyukov', 'rigtorp': 'Rigtorp'}
COLOR = {'vyukov': '#2a78d6', 'rigtorp': '#eb6834'}
CFG_COLOR = {'1-4-4-4-1': '#1baf7a', '1-16-16-16-1': '#6250d6'}
RT_TITLE = {'std': 'Runtime standard (EOS espliciti, pop bloccante)', 'coop': 'Runtime cooperativo (flag closed, try_pop)'}
INK, INK2, GRID = '#0b0b0b', '#52514e', '#e4e3df'
RNG = random.Random(42)


def boot_ratio(a, b, n=10000):
    rs = sorted(st.median(RNG.choices(a, k=len(a))) / st.median(RNG.choices(b, k=len(b))) for _ in range(n))
    return st.median(a) / st.median(b), rs[int(0.025 * n)], rs[int(0.975 * n)]


def read(path, key, qcol):
    """{chiave: {rep: {coda: throughput}}}"""
    d = defaultdict(lambda: defaultdict(dict))
    if not path.exists():
        return d
    for r in csv.DictReader(open(path)):
        if r.get('throughput'):
            d[key(r)][r['rep']][r[qcol]] = float(r['throughput'])
    return d


def vals(d, k, q):
    return [v[q] for v in d[k].values() if q in v]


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


def save(fig, out, name):
    fig.tight_layout()
    for ext in ('png', 'pdf'):
        fig.savefig(out / f'{name}.{ext}', dpi=200, bbox_inches='tight')


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('campagna', type=Path)
    p.add_argument('ottobre', type=Path, nargs='?')
    args = p.parse_args()
    out = args.campagna

    # parte A: chiave (runtime, config, worker)
    A = read(out / 'results_512.csv', lambda r: (r['runtime'], r['config'], int(r['workers'])), 'queue')
    # parte B: chiave (lato, runtime, config)
    Bd = read(out / 'results_small.csv', lambda r: (int(r['size']), r['runtime'], r['config']), 'queue')
    oldA = oldB = None
    if args.ottobre:
        oldA = read(args.ottobre / 'results.csv', lambda r: ('std', r['config'], 10 if r['config'] == '1-2-4-2-1' else 34), 'backend')
        for k, v in read(args.ottobre / 'results_coop.csv', lambda r: ('coop', r['config'], int(r['workers'])), 'backend').items():
            oldA[k] = v
        oldB = read(args.ottobre / 'results_small.csv', lambda r: (int(r['size']), r['runtime'], r['config']), 'backend')

    def table(title, d, keys, fmt, old):
        print(f'\n== {title} ==')
        for k in keys:
            v, g = vals(d, k, 'vyukov'), vals(d, k, 'rigtorp')
            if not v or not g:
                continue
            m, lo, hi = boot_ratio(g, v)
            wins = sum(1 for x in d[k].values() if len(x) == 2 and x['rigtorp'] > x['vyukov'])
            cv = lambda x: st.pstdev(x) / st.mean(x) * 100
            line = (f'{fmt(k):30} n={len(v)}  V {st.median(v):>11,.0f}  R {st.median(g):>11,.0f}  R/V {m:.3f} [{lo:.3f},{hi:.3f}]'
                    f'  vinte R {wins}/{len(d[k])}  CV V {cv(v):.1f}% R {cv(g):.1f}%')
            if old is not None and old.get(k):
                ov, og = vals(old, k, 'vyukov'), vals(old, k, 'rigtorp')
                line += f'  | oggi/ottobre V {st.median(v)/st.median(ov):.3f} R {st.median(g)/st.median(og):.3f}'
            print(line)

    keysA = sorted(A, key=lambda k: (k[0] != 'std', k[1], -k[2]))
    keysB = sorted(Bd, key=lambda k: (k[1] != 'std', k[2] != '1-4-4-4-1', k[0]))
    table('Parte A, 512x512, 60 s (img/s)', A, keysA, lambda k: f'{k[0]} {k[1]} w={k[2]}', oldA)
    table('Parte B, lato variabile, 20 s (img/s)', Bd, keysB, lambda k: f'{k[1]} {k[2]} {k[0]}x{k[0]}', oldB)

    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt

    # 1. parte A
    if A:
        rts = [rt for rt in ('std', 'coop') if any(k[0] == rt for k in A)]
        fig, axes = plt.subplots(1, len(rts), figsize=(5.2 * len(rts), 3.8), squeeze=False,
                                 gridspec_kw={'width_ratios': [sum(1 for k in keysA if k[0] == rt) for rt in rts]})
        for ax, rt in zip(axes[0], rts):
            ks = [k for k in keysA if k[0] == rt]
            x = list(range(len(ks)))
            for i, q in enumerate(QUEUES):
                vs = [[t / 1000 for t in vals(A, k, q)] for k in ks]
                med = [st.median(v) for v in vs]
                pos = [xi + (i - 0.5) * 0.4 for xi in x]
                ax.bar(pos, med, width=0.38, color=COLOR[q], label=LABEL[q], zorder=2)
                ax.errorbar(pos, med, yerr=[[m - min(v) for m, v in zip(med, vs)], [max(v) - m for m, v in zip(med, vs)]],
                            fmt='none', ecolor=INK2, elinewidth=1, capsize=2.5, zorder=3)
            ax.set_xticks(x, [f'{k[1]}\n{k[2]} thread' if rt == 'std' else f'{k[1]}\n{k[2]} worker' for k in ks])
            ax.set_title(RT_TITLE[rt], color=INK, fontsize=10, loc='left')
            style(ax, 'throughput (migliaia di img/s)', 'Source-Gray-Blur-Sharpen-Sink')
        axes[0][0].legend(frameon=False, fontsize=9, loc='upper left')
        fig.suptitle('ImagePipeline 512×512: throughput per coda (mediana, min–max su 5 ripetizioni da 60 s)',
                     color=INK, fontsize=11, x=0.01, ha='left')
        save(fig, out, 'throughput_512')
        plt.close(fig)

    # 2. e 3. parte B
    if Bd:
        sizes = sorted({k[0] for k in Bd})
        cfgs = [c for c in ('1-4-4-4-1', '1-16-16-16-1') if any(k[2] == c for k in Bd)]
        rts = [rt for rt in ('std', 'coop') if any(k[1] == rt for k in Bd)]
        fig, axes = plt.subplots(1, len(rts), figsize=(5.2 * len(rts), 3.6), squeeze=False, sharey=True)
        for ax, rt in zip(axes[0], rts):
            ax.axhline(1.0, color=INK2, linewidth=1, linestyle='--', zorder=1)
            for j, c in enumerate(cfgs):
                r = [boot_ratio(vals(Bd, (s, rt, c), 'rigtorp'), vals(Bd, (s, rt, c), 'vyukov')) for s in sizes]
                xs = [i + (j - 0.5) * 0.18 for i in range(len(sizes))]
                ax.errorbar(xs, [m for m, _, _ in r], yerr=[[m - l for m, l, _ in r], [h - m for m, _, h in r]],
                            fmt='o-', color=CFG_COLOR[c], linewidth=2, markersize=7, elinewidth=1.5, capsize=3,
                            markeredgecolor='white', markeredgewidth=1.5, label=c, zorder=3)
            ax.set_xticks(range(len(sizes)), [f'{s}×{s}' for s in sizes])
            ax.set_title(RT_TITLE[rt], color=INK, fontsize=10, loc='left')
            style(ax, 'Rigtorp / Vyukov', 'lato dell\'immagine')
        axes[0][0].legend(frameon=False, fontsize=9, loc='upper right', title='configurazione', title_fontsize=9)
        fig.suptitle('ImagePipeline: rapporto dei throughput mediani Rigtorp / Vyukov (IC 95% bootstrap; >1 favorisce Rigtorp)',
                     color=INK, fontsize=11, x=0.01, ha='left')
        save(fig, out, 'rapporto_small')
        plt.close(fig)

        fig, axes = plt.subplots(len(rts), len(cfgs), figsize=(5.0 * len(cfgs), 3.2 * len(rts)), squeeze=False)
        for a, rt in enumerate(rts):
            for b, c in enumerate(cfgs):
                ax = axes[a][b]
                for q in QUEUES:
                    vs = [[t / 1000 for t in vals(Bd, (s, rt, c), q)] for s in sizes]
                    med = [st.median(v) for v in vs]
                    ax.plot(range(len(sizes)), med, 'o-', color=COLOR[q], linewidth=2, markersize=6,
                            markeredgecolor='white', markeredgewidth=1.2, label=LABEL[q], zorder=3)
                    ax.fill_between(range(len(sizes)), [min(v) for v in vs], [max(v) for v in vs], color=COLOR[q], alpha=0.15, linewidth=0)
                ax.set_yscale('log')
                ax.set_xticks(range(len(sizes)), [f'{s}×{s}' for s in sizes])
                ax.set_title(f'{"standard" if rt == "std" else "cooperativo"}, {c}', color=INK, fontsize=10, loc='left')
                style(ax, 'migliaia di img/s (scala log)', 'lato dell\'immagine')
        axes[0][0].legend(frameon=False, fontsize=9, loc='upper right')
        fig.suptitle('ImagePipeline: throughput al variare del lato (mediana; fascia = min–max su 5 ripetizioni da 20 s)',
                     color=INK, fontsize=11, x=0.01, ha='left')
        save(fig, out, 'throughput_small')
        plt.close(fig)

    # 4. confronto con ottobre
    if oldA is not None:
        rt_name = {'std': 'standard', 'coop': 'cooperativo'}
        rows = [(f'512×512, {rt_name[k[0]]}, {k[1]}, {k[2]} {"thread" if k[0] == "std" else "worker"}', k, A, oldA)
                for k in keysA if oldA.get(k)]
        rows += [(f'{k[0]}×{k[0]}, {rt_name[k[1]]}, {k[2]}', k, Bd, oldB) for k in keysB if oldB.get(k)]
        fig, ax = plt.subplots(figsize=(8, 0.32 * len(rows) + 1.4))
        ax.axvline(1.0, color=INK2, linewidth=1, linestyle='--', zorder=1)
        for i, q in enumerate(QUEUES):
            r = [boot_ratio(vals(d, k, q), vals(o, k, q)) for _, k, d, o in rows]
            ys = [j + (i - 0.5) * 0.3 for j in range(len(rows))]
            ax.errorbar([m for m, _, _ in r], ys, xerr=[[m - l for m, l, _ in r], [h - m for m, _, h in r]], fmt='o',
                        color=COLOR[q], markersize=5.5, elinewidth=1.4, capsize=2.5, markeredgecolor='white',
                        markeredgewidth=1.2, label=LABEL[q], zorder=3)
        ax.set_yticks(range(len(rows)), [lab for lab, *_ in rows], fontsize=8)
        ax.invert_yaxis()
        style(ax, '', 'throughput oggi / ottobre')
        ax.yaxis.grid(False)
        ax.xaxis.grid(True, color=GRID, linewidth=0.8)
        ax.legend(frameon=False, fontsize=9, loc='lower right')
        fig.suptitle('ImagePipeline: throughput mediano rispetto alla campagna del 27–28/10 (IC 95% bootstrap)',
                     color=INK, fontsize=11, x=0.01, ha='left')
        save(fig, out, 'vs_ottobre')
        plt.close(fig)


if __name__ == '__main__':
    main()
