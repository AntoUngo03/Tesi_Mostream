#!/usr/bin/env python3
"""Genera Image_Processing_nuove_campagne.docx: le sezioni da aggiungere al documento
"Image Processing" (sesta campagna: scalabilità al variare del parallelismo; settima campagna:
EOS espliciti o impliciti con Rigtorp). I numeri delle tabelle sono calcolati dai CSV.

Uso (dalla radice del repository, con python-docx installato):
  python3 docs/Relazione_ImagePipeline_Rigtorp/genera_nuove_campagne.py
"""
import csv
import re
import statistics as st
from collections import defaultdict
from pathlib import Path

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor

ROOT = Path(__file__).resolve().parents[2]
RES = ROOT / 'Benchmarks/ImagePipeline/risultati'
OUT = Path(__file__).resolve().parent / 'Image_Processing_nuove_campagne.docx'
FAMILIES = ('1-N-N-N-1', '1-N-N-N-N', 'N-N-N-N-N')
THREADS = {'1-N-N-N-1': lambda n: 3 * n + 2, '1-N-N-N-N': lambda n: 4 * n + 1, 'N-N-N-N-N': lambda n: 5 * n}


# ---------------------------------------------------------------- dati

def load_sweep():
    d = defaultdict(list)
    for r in csv.DictReader(open(RES / 'sweepN_20261201/results_sweep.csv')):
        d[(512, r['family'], int(r['N']), r['queue'])].append(float(r['throughput']))
    for r in csv.DictReader(open(RES / 'sweepN_small_20261202/results_sweep_small.csv')):
        d[(int(r['size']), r['family'], int(r['N']), r['queue'])].append(float(r['throughput']))
    for z in (16, 32, 64, 128, 512):   # N=1 è 1-1-1-1-1 per tutte le famiglie
        for fam in FAMILIES[1:]:
            for q in ('vyukov', 'rigtorp'):
                d[(z, fam, 1, q)] = d[(z, '1-N-N-N-1', 1, q)]
    return d


def load_eos():
    d = defaultdict(list)
    for r in csv.DictReader(open(RES / 'eos_rigtorp_20261203/results_eos.csv')):
        d[(int(r['size']), int(r['N']), r['protocol'])].append(float(r['throughput']))
    return d


med = st.median
spread = lambda x: (max(x) - min(x)) / med(x) * 100
pct = lambda a, b: 100 * (med(a) / med(b) - 1)


def it(x, dec=0):
    """Numero in formato italiano (punto per le migliaia, virgola per i decimali)."""
    s = f'{x:,.{dec}f}'
    return s.replace(',', 'X').replace('.', ',').replace('X', '.')


def sgn(x, dec=1):
    return ('+' if x >= 0 else '−') + it(abs(x), dec) + '%'


def rate(x):
    if x >= 1e6:
        return it(x / 1e6, 2) + ' milioni'
    if x >= 1e5:
        return it(x / 1e3, 0) + ' mila'
    return it(x, 0)


# ---------------------------------------------------------------- documento

doc = Document()
for s in doc.sections:
    s.left_margin = s.right_margin = Inches(1)
    s.top_margin = s.bottom_margin = Inches(1)
normal = doc.styles['Normal']
normal.font.name = 'Arial'
normal.font.size = Pt(11)
normal.element.rPr.rFonts.set(qn('w:eastAsia'), 'Arial')
normal.paragraph_format.space_after = Pt(6)
for name, size in (('Heading 1', 17), ('Heading 2', 13)):
    h = doc.styles[name]
    h.font.name = 'Arial'
    h.font.size = Pt(size)
    h.font.bold = True
    h.font.color.rgb = RGBColor(0x1F, 0x38, 0x64)
    h.paragraph_format.space_before = Pt(16 if name == 'Heading 1' else 12)
    h.paragraph_format.space_after = Pt(6)
    h.paragraph_format.keep_with_next = True


def H1(t):
    doc.add_heading(t, level=1)


def H2(t):
    doc.add_heading(t, level=2)


def P(*parts):
    """Paragrafo; il testo tra ** ** va in grassetto."""
    p = doc.add_paragraph()
    for k, piece in enumerate(re.split(r'\*\*', ''.join(parts))):
        if piece:
            p.add_run(piece).bold = (k % 2 == 1)
    return p


def B(*parts):
    p = P(*parts)
    p.style = doc.styles['List Bullet']
    return p


def caption(t):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = p.add_run(t)
    r.italic = True
    r.font.size = Pt(9.5)
    r.font.color.rgb = RGBColor(0x52, 0x51, 0x4E)


def figure(path, cap):
    doc.add_picture(str(path), width=Inches(6.3))
    doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
    caption(cap)


def shade(cell, hex_fill):
    tcPr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement('w:shd')
    shd.set(qn('w:val'), 'clear')
    shd.set(qn('w:color'), 'auto')
    shd.set(qn('w:fill'), hex_fill)
    tcPr.append(shd)


def table(header, rows, widths, bold_first_col=True, highlight=None):
    t = doc.add_table(rows=1, cols=len(header))
    t.style = 'Table Grid'
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    for i, h in enumerate(header):
        c = t.rows[0].cells[i]
        c.text = ''
        r = c.paragraphs[0].add_run(h)
        r.bold = True
        r.font.size = Pt(9.5)
        shade(c, 'D9E2F3')
    for ri, row in enumerate(rows):
        cells = t.add_row().cells
        for i, v in enumerate(row):
            cells[i].text = ''
            r = cells[i].paragraphs[0].add_run(str(v))
            r.font.size = Pt(9.5)
            r.bold = bold_first_col and i == 0
            if highlight and highlight(ri, i):
                shade(cells[i], 'FCE4D6')
    for row in t.rows:
        for i, w in enumerate(widths):
            row.cells[i].width = Inches(w)
    doc.add_paragraph()
    return t


S = load_sweep()
E = load_eos()

# ================================================================ sesta campagna

H1('Sesta campagna: scalabilità al variare del parallelismo')
P('Le campagne precedenti usavano solo due distribuzioni dei thread (1-2-4-2-1 e 1-8-16-8-1, oppure '
  '1-4-4-4-1 e 1-16-16-16-1): due punti non bastano per capire come scala la pipeline. Ho quindi misurato '
  'il throughput al variare di N per tre famiglie di configurazioni:')
B('**1-N-N-N-1**: Source e Sink sequenziali, i tre filtri replicati N volte (3N+2 thread);')
B('**1-N-N-N-N**: anche il Sink replicato (4N+1 thread);')
B('**N-N-N-N-N**: tutti gli stadi replicati, compresa la Source (5N thread).')
P('In MoStream anche Source e Sink si possono replicare: il vincolo è solo che siano il primo e l’ultimo '
  'stadio. Ogni replica della Source genera immagini per conto suo per tutta la durata della prova, '
  'quindi con N sorgenti entrano N volte più immagini; il Sink conta con un contatore atomico condiviso. '
  'Nel runtime standard ogni replica occupa un thread per tutta l’esecuzione, e la macchina ha 56 thread '
  'hardware (Xeon Gold 5512U, 28 core fisici con hyperthreading): il valore massimo di N è quindi 18 per '
  '1-N-N-N-1, 13 per 1-N-N-N-N e 11 per N-N-N-N-N.')

H2('Protocollo')
P('Runtime standard (EOS espliciti), code Vyukov e Rigtorp, 5 ripetizioni per coda con ordine alternato. '
  'Immagini 512×512 con prove da 60 secondi (230 esecuzioni) e immagini 16×16, 32×32, 64×64 e 128×128 '
  'con prove da 20 secondi (920 esecuzioni). Il codice di MoStream è lo stesso della quinta campagna. '
  'Prima delle misure la verifica di correttezza (numero esatto di immagini e confronto di ogni immagine '
  'con il risultato atteso) è passata anche con la Source replicata, fino a 1-18-18-18-1, 13-13-13-13-1 '
  'e 11-11-11-11-1.')

H2('Immagini 512×512')
rows = []
for fam in FAMILIES:
    Ns = sorted({k[2] for k in S if k[0] == 512 and k[1] == fam})
    for q in ('vyukov', 'rigtorp'):
        best = max(Ns, key=lambda n: med(S[(512, fam, n, q)]))
        last = Ns[-1]
        rows.append([fam if q == 'vyukov' else '', 'Vyukov' if q == 'vyukov' else 'Rigtorp',
                     f'{it(med(S[(512, fam, best, q)]))} (N={best}, {THREADS[fam](best)} thread)',
                     f'{it(med(S[(512, fam, last, q)]))} (N={last}, {THREADS[fam](last)} thread)'])
table(['Famiglia', 'Coda', 'Massimo throughput (img/s)', 'Con il massimo di thread'], rows, [1.2, 0.9, 2.2, 2.0])
caption('Mediane su 5 ripetizioni da 60 s.')
figure(RES / 'sweepN_20261201/sweep_N.png',
       'Sopra: throughput al variare di N (mediana, fascia dal minimo al massimo). Sotto: differenza '
       'Rigtorp rispetto a Vyukov. Sotto ogni N il numero di thread; la linea tratteggiata segna i 28 core fisici.')
b1 = med(S[(512, '1-N-N-N-1', 1, 'vyukov')])
P('Dal grafico:')
B(f'Fino a N=4 la pipeline scala quasi linearmente: con 1-N-N-N-1 si passa da {it(b1)} img/s (1-1-1-1-1) '
  f'a {it(med(S[(512, "1-N-N-N-1", 4, "vyukov")]))} img/s, cioè 3,95 volte.')
B('Poi la crescita rallenta e tutte e tre le famiglie si fermano intorno alle 20.000 img/s, che si raggiungono '
  'con 26-40 thread, cioè intorno al numero di core fisici. Lo speedup massimo è circa 6,5.')
B(f'Oltre la saturazione aggiungere thread peggiora: con N-N-N-N-N a N=11 (55 thread) Vyukov scende a '
  f'{it(med(S[(512, "N-N-N-N-N", 11, "vyukov")]))} img/s e Rigtorp a {it(med(S[(512, "N-N-N-N-N", 11, "rigtorp")]))}.')
B('Le due code si separano quando i thread superano i core fisici: fino a 28 thread Rigtorp è fra −1,4% e '
  '−0,2% rispetto a Vyukov, da 32 thread in su è avanti in tutte e tre le famiglie, fra +2% e +11,5%. '
  'Vyukov degrada di più quando più thread condividono lo stesso core fisico.')
B('Le configurazioni delle prime campagne si collocano su queste curve: 1-2-4-2-1 sta nella zona lineare, '
  '1-8-16-8-1 (34 thread) è già sulla saturazione.')

H2('Immagini piccole')
figure(RES / 'sweepN_small_20261202/sweep_N_small_tp.png',
       'Throughput al variare di N, una riga per dimensione e una colonna per famiglia (mediana, fascia dal minimo '
       'al massimo). Ogni riga ha la propria scala.')
figure(RES / 'sweepN_small_20261202/sweep_N_small_ratio.png',
       'Differenza Rigtorp rispetto a Vyukov al variare di N, una linea per dimensione.')
rows = []
for z in (16, 32, 64, 128):
    row = [f'{z}×{z}']
    for fam in FAMILIES:
        last = max(k[2] for k in S if k[0] == z and k[1] == fam)
        row.append(sgn(pct(S[(z, fam, last, 'rigtorp')], S[(z, fam, last, 'vyukov')])))
    below = [pct(S[(z, f, n, 'rigtorp')], S[(z, f, n, 'vyukov')]) for f in FAMILIES
             for n in sorted({k[2] for k in S if k[0] == z and k[1] == f}) if THREADS[f](n) <= 28]
    row.append(f'da {sgn(min(below))} a {sgn(max(below))}')
    rows.append(row)
table(['Immagine', '1-18-18-18-1 (56)', '1-13-13-13-13 (53)', '11-11-11-11-11 (55)', 'Fino a 28 thread'],
      rows, [0.9, 1.35, 1.45, 1.5, 1.3])
caption('Rigtorp rispetto a Vyukov: con il massimo numero di thread di ogni famiglia e, nell’ultima colonna, '
        'in tutte le configurazioni con al massimo 28 thread. Mediane su 5 ripetizioni da 20 s.')
P('Dai grafici:')
v64 = med(S[(64, '1-N-N-N-1', 14, 'vyukov')]) / med(S[(64, '1-N-N-N-1', 1, 'vyukov')])
v128 = med(S[(128, '1-N-N-N-1', 14, 'vyukov')]) / med(S[(128, '1-N-N-N-1', 1, 'vyukov')])
B(f'Con immagini piccole la pipeline scala più che a 512×512: con 1-N-N-N-1 il throughput cresce fino a N=14 '
  f'(44 thread) e lo speedup arriva a {it(v64, 1)} a 64×64 e {it(v128, 1)} a 128×128, contro circa 6,5 a 512×512. '
  'Qui anche i thread oltre i core fisici portano un guadagno. È compatibile con l’ipotesi che a 512×512 il '
  'limite sia la banda di memoria (ogni immagine occupa circa 0,8 MB), ma non l’ho misurato.')
B('Fino a 28 thread le due code sono quasi equivalenti: a 64×64 e 128×128 la differenza resta entro ±0,6%, '
  'a 32×32 fra −2,3% e +0,5%. Fa eccezione 16×16, dove Rigtorp perde fino al 4,7% con pochi thread ma è già '
  'avanti del 10,8% con 26 thread.')
B('Con il massimo dei thread Rigtorp è più veloce in tutte le famiglie e a tutte le dimensioni (tabella), e il '
  'vantaggio cresce quando l’immagine diventa più piccola: con più messaggi al secondo la coda pesa di più sul '
  'tempo totale. Appena sopra i 28 thread invece il quadro è ancora misto (per esempio −3,9% a 128×128 con '
  '1-10-10-10-1, 32 thread).')
v16 = S[(16, '1-N-N-N-1', 14, 'vyukov')]
B(f'A 16×16, con 1-N-N-N-1 oltre i 28 thread, Vyukov diventa instabile: tra la ripetizione migliore e la '
  f'peggiore c’è fino all’{it(spread(v16), 0)}% di differenza, e a N=14-16 la mediana scende a circa 1 milione di '
  'img/s contro i 2,3-2,4 milioni di Rigtorp, che resta stabile. Il +130% e il +160% del grafico vanno letti '
  'come instabilità di Vyukov più che come un vantaggio preciso.')

H2('Confronto fra le tre famiglie')
figure(RES / 'sweepN_small_20261202/famiglie.png',
       'Throughput mediano con Rigtorp in funzione del numero totale di thread, una linea per famiglia.')
pk = {f: max(med(S[(64, f, n, 'rigtorp')]) for n in {k[2] for k in S if k[0] == 64 and k[1] == f}) for f in FAMILIES}
P('Da 32×32 a 128×128, a parità di thread 1-N-N-N-1 è sempre la famiglia più veloce. Replicare Source e Sink '
  'non serve: la Source sequenziale non è il collo di bottiglia, e ogni thread dato a Source e Sink viene tolto '
  f'ai filtri. La differenza è ampia: a 64×64 il massimo è {rate(pk["1-N-N-N-1"])} img/s con 1-N-N-N-1, '
  f'{rate(pk["1-N-N-N-N"])} con 1-N-N-N-N e {rate(pk["N-N-N-N-N"])} con N-N-N-N-N. A 512×512 le tre famiglie '
  'arrivano allo stesso massimo, perché lì il limite è la saturazione; a 16×16, dove il collo di bottiglia è la '
  'coda, con 50 thread N-N-N-N-N supera di poco 1-N-N-N-1 (2,46 contro 2,35 milioni di img/s).')

H2('Conclusione')
P('La pipeline scala quasi linearmente finché i thread non superano i core fisici; il punto di saturazione '
  'dipende dalla dimensione delle immagini (circa 26 thread a 512×512, circa 44 con immagini piccole). '
  'Conviene replicare solo i filtri (1-N-N-N-1). Fino a 28 thread la scelta della coda conta poco (salvo con '
  'le immagini più piccole); con molti più thread che core Rigtorp è più veloce di Vyukov, tanto più quanto '
  'più piccole sono le immagini.')

# ================================================================ settima campagna

H1('Settima campagna: conviene usare gli EOS espliciti?')
P('Nella quarta campagna ho introdotto gli EOS espliciti nel runtime standard, e da allora Rigtorp è più '
  'veloce di Vyukov con molti thread. Quel confronto però era fatto con la campagna di ottobre, cioè in giorni '
  'diversi. Qui misuro direttamente, nella stessa campagna e solo con Rigtorp, i due protocolli di fine stream:')
B('**EOS impliciti** (il protocollo di ottobre): l’ultimo produttore alza un flag closed; un consumatore che '
  'trova la coda vuota ripete try_pop finché arriva un messaggio, e se la coda è vuota e il flag è alzato '
  'si costruisce da solo l’EOS.')
B('**EOS espliciti** (il protocollo attuale): l’ultimo produttore inserisce nella coda un messaggio EOS per '
  'ogni consumatore, e i consumatori usano il pop bloccante di Rigtorp: un solo fetch_add per prendere il '
  '"biglietto" della propria cella, poi attesa su quella cella finché il dato è pronto.')
P('La differenza pratica è come aspetta un consumatore quando non c’è lavoro. Con try_pop ripete il tentativo '
  'sull’indice condiviso della coda; con il pop bloccante prende il biglietto una volta sola e poi legge '
  'soltanto la propria cella.')

H2('Come l’ho misurato')
P('Ho aggiunto al runtime standard un’opzione di compilazione, -D MOSTREAM_IMPLICIT_EOS=1, che usa il '
  'protocollo implicito. Senza l’opzione il runtime non cambia. I due binari differiscono solo per questo; '
  'la coda è sempre Rigtorp (-D MOSTREAM_RIGTORP=1). Configurazioni 1-N-N-N-1 con N = 1, 2, 4, 8, 12, 16 e 18 '
  '(da 5 a 56 thread), immagini 16×16, 32×32, 64×64 e 128×128 da 20 secondi e 512×512 da 60 secondi, 5 '
  'ripetizioni per protocollo con l’ordine alternato a ogni ripetizione: 350 esecuzioni, tutte terminate '
  'correttamente. Prima delle misure la verifica di correttezza è passata con entrambi i protocolli '
  '(16×16 e 512×512, fino a 1-18-18-18-1 e 8-8-8-8-1).')

H2('Risultati')
Ns = sorted({k[1] for k in E})
rows, flags = [], {}
for ri, z in enumerate((16, 32, 64, 128, 512)):
    row = [f'{z}×{z}']
    for ci, n in enumerate(Ns, start=1):
        e, i = E[(z, n, 'esplicito')], E[(z, n, 'implicito')]
        noisy = max(spread(e), spread(i)) > 10
        row.append(sgn(pct(e, i)) + (' *' if noisy else ''))
        flags[(ri, ci)] = pct(e, i) >= 5 and not noisy
    rows.append(row)
table(['Immagine'] + [f'N={n} ({3 * n + 2})' for n in Ns], rows, [0.8] + [0.78] * len(Ns),
      highlight=lambda r, c: flags.get((r, c), False))
caption('Throughput con EOS espliciti rispetto a EOS impliciti, (mediana esplicito / mediana implicito − 1) × 100: '
        'sopra 0 conviene l’EOS esplicito. Tra parentesi il numero di thread. In evidenza i vantaggi dal 5% in su; '
        '* = misure poco stabili (oltre il 10% di differenza fra le ripetizioni).')
figure(RES / 'eos_rigtorp_20261203/eos_rigtorp.png',
       'Sopra: throughput con i due protocolli al variare di N (mediana, fascia dal minimo al massimo). '
       'Sotto: differenza in percentuale. La linea tratteggiata segna i 28 core fisici.')
e512, i512 = E[(512, 18, 'esplicito')], E[(512, 18, 'implicito')]
e128, i128 = E[(128, 16, 'esplicito')], E[(128, 16, 'implicito')]
P('Dalla tabella e dal grafico:')
B('Fino a 26 thread i due protocolli sono quasi equivalenti: le differenze stanno fra −0,7% e +3,9%. A 512×512 '
  'l’EOS implicito è avanti di circa lo 0,5% e vince tutte le ripetizioni, ma la differenza è minima.')
B(f'Oltre i 28 core fisici l’EOS esplicito diventa nettamente più veloce con le immagini più grandi: a 128×128 '
  f'+8% con 38 thread e +31% con 50 e 56 thread ({rate(med(e128))} contro {rate(med(i128))} img/s a N=16); '
  f'a 512×512 +9%, +19% e +22% ({it(med(e512))} contro {it(med(i512))} img/s a N=18). In tutti questi casi '
  'l’EOS esplicito vince tutte e 5 le ripetizioni e le misure sono stabili.')
B('Con l’EOS implicito il throughput cala appena i thread superano i core; con quello esplicito resta quasi '
  'fermo al massimo. A 512×512 l’esplicito resta sopra le 19.000 img/s fino a 56 thread, l’implicito scende '
  'sotto le 16.000.')
B('Con immagini da 16×16 a 64×64 il quadro oltre i 28 core è meno netto: c’è un vantaggio a N=12 (+6% a '
  '32×32, +12% a 64×64), ma a N=16 e 18 le differenze tornano piccole e diverse misure sono instabili.')

H2('Perché')
P('La spiegazione che ritengo più probabile, ma che non ho misurato direttamente, è il modo di aspettare. Con '
  'molti thread e immagini grandi i filtri sono spesso in attesa di un’immagine. Con l’EOS implicito ogni '
  'consumatore in attesa ripete try_pop sull’indice condiviso della coda, che tutti leggono e modificano: '
  'la linea di cache di quell’indice passa continuamente da un core all’altro. Con il pop bloccante il '
  'consumatore prende il biglietto una volta e poi legge solo la propria cella, senza disturbare gli altri. '
  'Finché ogni thread ha un core fisico l’attesa costa poco; quando due thread condividono lo stesso core '
  '(oltre i 28 thread), un thread che ripete try_pop rallenta il filtro che gira sull’altro thread dello '
  'stesso core. Con immagini piccole invece i filtri raramente aspettano, perché il collo di bottiglia è la '
  'coda stessa, e l’effetto si vede meno.')

H2('Conclusione')
P('Conviene usare gli EOS espliciti, che sono già il default del runtime standard. Con pochi thread non costano '
  'quasi nulla (al massimo lo 0,7% a 512×512); quando i thread superano i core fisici, che è proprio il caso '
  'in cui Rigtorp batte Vyukov, valgono fino al 31% di throughput in più. Rispetto alla quarta campagna va '
  'precisato un punto: lì, con 1-8-16-8-1 (34 thread), Rigtorp era rimasto ai livelli di ottobre ed era '
  'Vyukov a essere sceso, quindi quel confronto non mostrava un guadagno di Rigtorp dovuto agli EOS espliciti. '
  'Il confronto diretto lo mostra da 38 thread in su; la configurazione da 34 thread non l’ho rimisurata.')

doc.save(OUT)
print('salvato', OUT)
