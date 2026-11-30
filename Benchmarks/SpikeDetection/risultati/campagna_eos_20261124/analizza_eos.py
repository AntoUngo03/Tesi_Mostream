import csv, sys, random, statistics as st
from collections import defaultdict

new_csv, old_csv = sys.argv[1], sys.argv[2]
random.seed(42)

def load(path, lib_filter=None):
    d = defaultdict(list)
    for r in csv.DictReader(open(path)):
        if lib_filter and r.get('lib') != lib_filter:
            continue
        if not r['throughput']:
            d[(r['runtime'], int(r['ma']), int(r['sd']), r['queue'], 'fail')].append(1)
            continue
        d[(r['runtime'], int(r['ma']), int(r['sd']), r['queue'])].append(float(r['throughput']))
    return d

def boot_ratio(a, b, n=10000):
    rs = sorted(st.median(random.choices(a, k=len(a))) / st.median(random.choices(b, k=len(b))) for _ in range(n))
    return rs[int(0.025 * n)], rs[int(0.975 * n)]

new = load(new_csv)
old = load(old_csv, 'main')
fails = {k: len(v) for k, v in new.items() if k[-1] == 'fail'}
print('esecuzioni fallite:', fails or 'nessuna')
cfgs = sorted({(k[0], k[1], k[2]) for k in new if k[-1] != 'fail'}, key=lambda c: (c[0] != 'std', c[1], c[2]))
print('\n== Nuova campagna: Rigtorp vs Vyukov (mediana, M tuple/s, IC 95% bootstrap del rapporto) ==')
for rt, ma, sd in cfgs:
    v, g = new[(rt, ma, sd, 'vyukov')], new[(rt, ma, sd, 'rigtorp')]
    lo, hi = boot_ratio(g, v)
    print(f'{rt:4} {ma:2}+{sd:<2} n={len(v)}/{len(g)}  vyukov {st.median(v)/1e6:5.2f} [{min(v)/1e6:.2f}-{max(v)/1e6:.2f}]  '
          f'rigtorp {st.median(g)/1e6:5.2f} [{min(g)/1e6:.2f}-{max(g)/1e6:.2f}]  R/V {st.median(g)/st.median(v):.3f} [{lo:.3f}, {hi:.3f}]')
print('\n== Nuovo communicator (EOS espliciti) vs campagna 29/10 (stesso runtime, stessa coda) ==')
for rt, ma, sd in cfgs:
    for q in ('vyukov', 'rigtorp'):
        a, b = new[(rt, ma, sd, q)], old.get((rt, ma, sd, q))
        if not b:
            continue
        lo, hi = boot_ratio(a, b)
        print(f'{rt:4} {ma:2}+{sd:<2} {q:7}  29/10 {st.median(b)/1e6:5.2f}  oggi {st.median(a)/1e6:5.2f}  oggi/29-10 {st.median(a)/st.median(b):.3f} [{lo:.3f}, {hi:.3f}]')
