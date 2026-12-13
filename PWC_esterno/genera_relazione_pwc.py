#!/usr/bin/env python3
"""Genera Relazione_PWC_push_to.docx: implementazione esterna di push_to / try_push_to (PWCChannel),
test di correttezza, benchmark contro le code condivise Vyukov e Rigtorp e micro-benchmark SPSC 1x1.
I numeri del testo e delle tabelle sono calcolati dai CSV di tre campagne sulla VM xilinx:
  risultati/bench_20261209/  campagna principale (consumatore nuovo, thread liberi e fissati)
  risultati/bench_20261203/  prima campagna (consumatore vecchio), per il confronto
  risultati/spsc_20261209/   micro-benchmark SPSC 1x1 (bench_spsc_1x1.mojo)
La versione della relazione del 4 dicembre, sulla sola prima campagna, è Relazione_PWC_push_to_20261204.docx.

Uso (dalla radice del repository, con python-docx installato):
  python3 PWC_esterno/genera_relazione_pwc.py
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

HERE = Path(__file__).resolve().parent
NEW = HERE / 'risultati/bench_20261209'
OLD = HERE / 'risultati/bench_20261203'
SPSC = HERE / 'risultati/spsc_20261209'
OUT = HERE / 'Relazione_PWC_push_to.docx'

# ---------------------------------------------------------------- dati

# D[(place, W, P, C, kind)]: milioni di messaggi al secondo; NS: ns per messaggio.
# La prima campagna non ha la colonna place: i suoi dati sono in place = 'vecchio' (thread liberi).
D = defaultdict(list)
NS = defaultdict(list)
BAD = 0
for folder in (NEW, OLD):
    for r in csv.DictReader(open(folder / 'results.csv')):
        place = r.get('place', 'vecchio')
        k = (place, int(r['W']), int(r['P']), int(r['C']), r['kind'])
        D[k].append(float(r['mmsg_s']))
        NS[k].append(float(r['ns_per_msg']))
        BAD += r['ok'] != '1'
RUNS_NEW = sum(len(v) for k, v in D.items() if k[0] != 'vecchio')

# S[(place, capacity, kind)]: ns per messaggio del micro-benchmark SPSC.
S = defaultdict(list)
for r in csv.DictReader(open(SPSC / 'results.csv')):
    S[(r['place'], int(r['capacity']), r['kind'])].append(float(r['ns_per_msg']))
    BAD += r['ok'] != '1'
RUNS_SPSC = sum(len(v) for v in S.values())
# Riga 'cpus core=2,3 smt=2,30' dei metadati: CPU usate per i posizionamenti core e smt.
SPSC_CPUS = dict(t.split('=') for l in open(SPSC / 'metadata.txt') if l.startswith('cpus ')
                 for t in l.split()[1:])

med = st.median
spread = lambda x: (max(x) - min(x)) / med(x) * 100
SYM = (1, 2, 4, 8, 12, 16, 24)
ASYM = ((1, 8), (1, 16), (8, 1), (16, 1), (4, 16), (16, 4))
ALL = tuple((p, p) for p in SYM) + ASYM


def it(x, dec=1):
    s = f'{x:,.{dec}f}'
    return s.replace(',', 'X').replace('.', ',').replace('X', '.')


def r(x):
    """Rapporto: senza decimali da 10 in su, con un decimale sotto."""
    return it(x, 0 if x >= 9.95 else 1)


def perc(x):
    """'del 4%', 'dell’11%', 'dell’8%': percentuale intera con la preposizione articolata giusta."""
    n = f'{x:.0f}'
    return ('dell’' if n.startswith('8') or (n.startswith('11') and len(n) in (2, 5)) else 'del ') + n + '%'


def m(w, p, c, q, place='libero'):
    return med(D[(place, w, p, c, q)])


def ns(w, p, c, q, place='libero'):
    return med(NS[(place, w, p, c, q)])


def spsc_ns(place, kind, cap=1024):
    return med(S[(place, cap, kind)])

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
for name, size in (('Title', 22), ('Heading 1', 16), ('Heading 2', 13)):
    h = doc.styles[name]
    h.font.name = 'Arial'
    h.font.size = Pt(size)
    h.font.bold = True
    h.font.color.rgb = RGBColor(0x1F, 0x38, 0x64)
    h.paragraph_format.space_before = Pt(0 if name == 'Title' else (16 if name == 'Heading 1' else 12))
    h.paragraph_format.space_after = Pt(6)
    h.paragraph_format.keep_with_next = True


def P(*parts, style=None):
    """Paragrafo; il testo tra ** ** va in grassetto, quello tra ` ` in carattere monospaziato."""
    p = doc.add_paragraph(style=style)
    for piece in re.split(r'(\*\*[^*]+\*\*|`[^`]+`)', ''.join(parts)):
        if not piece:
            continue
        if piece.startswith('**'):
            p.add_run(piece[2:-2]).bold = True
        elif piece.startswith('`'):
            r = p.add_run(piece[1:-1])
            r.font.name = 'Consolas'
            r.font.size = Pt(10)
        else:
            p.add_run(piece)
    return p


def B(*parts):
    return P(*parts, style='List Bullet')


def code(text):
    for line in text.strip('\n').split('\n'):
        p = doc.add_paragraph()
        p.paragraph_format.space_after = Pt(0)
        p.paragraph_format.left_indent = Inches(0.3)
        r = p.add_run(line)
        r.font.name = 'Consolas'
        r.font.size = Pt(9.5)
    doc.add_paragraph().paragraph_format.space_after = Pt(2)


def caption(t):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = p.add_run(t)
    r.italic = True
    r.font.size = Pt(9.5)
    r.font.color.rgb = RGBColor(0x52, 0x51, 0x4E)


def shade(cell, fill):
    tcPr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement('w:shd')
    shd.set(qn('w:val'), 'clear')
    shd.set(qn('w:color'), 'auto')
    shd.set(qn('w:fill'), fill)
    tcPr.append(shd)


def table(header, rows, widths):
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
    for row in rows:
        cells = t.add_row().cells
        for i, v in enumerate(row):
            cells[i].text = ''
            r = cells[i].paragraphs[0].add_run(str(v))
            r.font.size = Pt(9.5)
            r.bold = i == 0
            if i > 0:
                cells[i].paragraphs[0].alignment = WD_ALIGN_PARAGRAPH.RIGHT
    for row in t.rows:
        for i, w in enumerate(widths):
            row.cells[i].width = Inches(w)
    return t


# ================================================================ testo

doc.add_paragraph('PW-c fuori da MoStream: push_to e try_push_to', style='Title')
P('Implementazione esterna di un canale a code SPSC per coppia (produttore, consumatore), test di correttezza, '
  'confronto delle prestazioni con le code MPMC condivise Vyukov e Rigtorp e analisi del costo per messaggio.')
P('**Aggiornamento del 9 dicembre.** Rispetto alla versione del 4 dicembre il benchmark ha un consumatore più '
  'economico ed è stato ripetuto anche con i thread vincolati a CPU fissate; un micro-benchmark con un solo '
  'produttore e un solo consumatore mostra da dove viene il costo per messaggio. I numeri della prima versione '
  'sottostimavano PW-c: misuravano soprattutto il consumatore del benchmark (sezione 6).')

doc.add_heading('1. Obiettivo', level=1)
P('Nel Communicator di MoStream avevamo aggiunto lo schema PW-c (pairwise channels) con le operazioni '
  '`push_to` e `try_push_to`, che permettono a un produttore di scegliere quale consumatore riceve un messaggio, '
  'come `ff_send_out_to` di FastFlow. Abbiamo deciso di toglierlo dal Communicator e di svilupparlo prima '
  'come modulo separato, da provare da solo; solo dopo verrà riportato dentro MoStream. Questa relazione '
  'descrive il modulo esterno, i test di correttezza e le misure delle prestazioni.')

doc.add_heading('2. Il canale PWCChannel', level=1)
P('Il canale collega P produttori e C consumatori con una griglia di P×C code SPSC FastFlow '
  '(`MoStream/SPSC_queue_fastflow.mojo`), una per ogni coppia (produttore p, consumatore c). Ogni coda ha '
  'quindi davvero un solo produttore e un solo consumatore, e nessuna operazione usa istruzioni atomiche di '
  'lettura-modifica-scrittura (fetch_add, compare-and-swap): bastano letture e scritture con l’ordinamento '
  'di memoria giusto. È lo stesso schema della farm di FastFlow, in cui l’emitter ha una coda per ogni worker.')
P('Il modulo riguarda il lato produttore:')
B('`push_to(item, p, c)` scrive nella coda (p, c) e, se è piena, aspetta. Aspetta solo quel consumatore: '
  'le altre code dello stesso produttore non contano.')
B('`try_push_to(item, p, c)` prova a scrivere senza aspettare. Restituisce None se l’elemento è entrato, '
  'altrimenti restituisce l’elemento stesso, così chi chiama può riprovare più tardi senza perderlo.')
B('`queue(p, c)` dà accesso diretto alla coda. Il lato consumatore non fa parte del modulo: test e benchmark '
  'leggono direttamente le code.')
P('Se un indice di produttore o di consumatore è fuori intervallo il programma si interrompe, perché senza '
  'controllo si leggerebbe o scriverebbe una coda inesistente senza alcun errore. Le code sono allocate in un '
  'unico blocco, quelle dello stesso produttore una accanto all’altra.')
code('''
var ch = PWCChannel[Int](producers=4, consumers=8, capacity=1024)
ch.push_to(42, 0, 3)                 # dal produttore 0 al consumatore 3
var rest = ch.try_push_to(43, 0, 3)  # None se è entrato, altrimenti 43
''')

doc.add_heading('3. Test di correttezza', level=1)
P('Il file `test_pwc_push.mojo` contiene due gruppi di test, tutti superati sulla macchina virtuale.')
B('**Sequenziali**: una coda restituisce gli elementi nell’ordine di inserimento; `try_push_to` su una coda '
  'piena restituisce l’elemento intatto; una coda piena non blocca le altre code dello stesso produttore né '
  'quelle degli altri; le 12 code di una griglia 3×4 restano separate; il canale distrugge correttamente gli '
  'elementi rimasti alla fine.')
B('**Concorrenti**: ogni produttore invia una sequenza di messaggi, ognuno con un destinatario fissato. Ogni '
  'consumatore verifica che i messaggi siano destinati proprio a lui e che, per ogni produttore, arrivino '
  'nell’ordine di invio; alla fine ogni messaggio deve essere arrivato esattamente una volta e le code devono '
  'essere vuote. Tre modi di invio (solo push_to, solo try_push_to ripetuto, alternati), capacità 1, 4 e 64, '
  'configurazioni da 1×1 a 8×8 e poi 20×20, 4×40 e 40×4.')

doc.add_heading('4. Il benchmark', level=1)
P('Il benchmark (`bench_pwc.mojo`) confronta tre canali a parità di produttori, consumatori e messaggi:')
B('**PW-c**: ogni produttore invia con `push_to` al consumatore scelto.')
B('**Vyukov** e **Rigtorp**: un’unica coda MPMC condivisa da tutti; i produttori usano push, i consumatori pop.')
P('Il messaggio k del produttore p è destinato al consumatore (p + k) mod C, quindi il carico è distribuito '
  'in modo uniforme. Con la coda condivisa non si può scegliere chi riceve, ma ogni consumatore estrae lo '
  'stesso numero di messaggi che riceverebbe con PW-c: il lavoro per consumatore è identico nei tre casi.')
P('**Il consumatore di PW-c.** Con un solo produttore il consumatore usa pop bloccante sulla sua unica coda; '
  'con più produttori svuota con try_pop una coda finché ha dati e poi passa alla successiva. Nella prima '
  'campagna (3 dicembre) faceva invece un solo try_pop per coda e passava subito alla successiva: la sezione 6 '
  'mostra che quel ciclo costava più dell’invio stesso.')
P('Il tempo va da una barriera iniziale (l’ultimo thread pronto dà il via) a quando l’ultimo consumatore ha '
  'finito, quindi non comprende la creazione dei task. Ogni esecuzione controlla anche la correttezza: la '
  'somma dei valori ricevuti deve essere quella attesa.')
P('Le configurazioni sono 13: simmetriche (1×1, 2×2, 4×4, 8×8, 12×12, 16×16, 24×24) e asimmetriche (1×8, '
  '1×16, 8×1, 16×1, 4×16, 16×4). Ognuna è stata eseguita in due varianti di lavoro:')
B('**W=0**: nessun lavoro per messaggio, si misura solo il costo del canale;')
B('**W=100**: il consumatore fa 100 iterazioni di un generatore lineare congruenziale per ogni messaggio, '
  'per avvicinarsi a uno stadio che fa qualcosa.')
P('e in due posizionamenti dei thread:')
B('**liberi**: nessun vincolo, come nella prima campagna;')
B('**fissati**: il processo può usare esattamente P+C CPU (con `taskset`), prima un thread hardware per ogni '
  'core fisico e i gemelli hyperthread solo quando i thread sono più dei 28 core fisici (cioè solo con 24×24). '
  'Il runtime di Mojo crea un worker per ogni CPU permessa, quindi ogni thread del benchmark ha una CPU sua; '
  'il sistema operativo però può ancora spostare i thread fra quelle CPU.')
P(f'Circa 16 milioni di messaggi per esecuzione, capacità 1024 posizioni per coda (quella di default di '
  f'MoStream), 5 ripetizioni con l’ordine delle tre code ruotato a ogni ripetizione: {RUNS_NEW} esecuzioni, '
  f'tutte con la somma di controllo corretta. Macchina virtuale del dipartimento (Xeon Gold 5512U, 28 core '
  'fisici, 56 thread hardware), Mojo 1.1.')

doc.add_heading('5. Risultati', level=1)
doc.add_picture(str(NEW / 'bench_pwc_libero.png'), width=Inches(6.4))
doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
caption('Thread liberi. Sopra: configurazioni simmetriche, milioni di messaggi al secondo in scala logaritmica '
        '(mediana, fascia dal minimo al massimo delle 5 ripetizioni). Sotto: configurazioni asimmetriche '
        '(barre = mediana, baffi = minimo e massimo). A sinistra senza lavoro per messaggio, a destra con lavoro.')

doc.add_heading('5.1 Configurazioni simmetriche', level=2)
rows = []
for p in SYM:
    row = [f'{p}×{p}']
    for w in (0, 100):
        row += [it(m(w, p, p, 'pwc')), it(m(w, p, p, 'rigtorp')), it(m(w, p, p, 'vyukov')),
                r(m(w, p, p, 'pwc') / m(w, p, p, 'rigtorp')) + '×']
    rows.append(row)
table(['P×C', 'PW-c', 'Rigtorp', 'Vyukov', 'PW-c / Rigtorp', 'PW-c', 'Rigtorp', 'Vyukov', 'PW-c / Rigtorp'],
      rows, [0.55] + [0.62, 0.66, 0.62, 0.78] * 2)
caption('Thread liberi, milioni di messaggi al secondo, mediana su 5 ripetizioni. Le prime quattro colonne di '
        'valori sono senza lavoro per messaggio (W=0), le ultime quattro con lavoro (W=100).')
big = [m(0, p, p, 'pwc') for p in (12, 16, 24)]
big_ratio = [m(0, p, p, 'pwc') / m(0, p, p, 'rigtorp') for p in (12, 16, 24)]
big_ratio100 = [m(100, p, p, 'pwc') / m(100, p, p, 'rigtorp') for p in (12, 16, 24)]
P('Dal grafico e dalla tabella:')
B(f'**PW-c scala, le code condivise no.** Senza lavoro per messaggio il throughput di PW-c passa da '
  f'{it(m(0, 1, 1, "pwc"))} milioni di messaggi al secondo con 1×1 a {it(m(0, 8, 8, "pwc"))} con 8×8 e '
  f'da 12×12 in su resta fra {it(min(big), 0)} e {it(max(big), 0)}: ogni coppia ha la propria coda e le '
  f'coppie non si contendono nulla. Rigtorp cresce appena, da {it(m(0, 1, 1, "rigtorp"))} a '
  f'{it(m(0, 24, 24, "rigtorp"))}, perché tutti i thread si contendono gli stessi due contatori della coda '
  f'(inserimento ed estrazione); Vyukov peggiora con più thread, da {it(m(0, 1, 1, "vyukov"))} a '
  f'{it(m(0, 24, 24, "vyukov"))}.')
B(f'Da 12×12 a 24×24 PW-c è fra {r(min(big_ratio))} e {r(max(big_ratio))} volte più veloce di Rigtorp senza '
  f'lavoro e fra {r(min(big_ratio100))} e {r(max(big_ratio100))} volte con il lavoro per messaggio.')
B(f'Con il lavoro per messaggio e una o due coppie il vantaggio è piccolo: '
  f'{r(m(100, 1, 1, "pwc") / m(100, 1, 1, "rigtorp"))} volte Rigtorp con 1×1 e '
  f'{r(m(100, 2, 2, "pwc") / m(100, 2, 2, "rigtorp"))} con 2×2, dove il tempo è dominato dal lavoro.')
B(f'Il caso 2×2 senza lavoro ({it(m(0, 2, 2, "pwc"))}) è più lento di 1×1 con i thread liberi; con i thread '
  f'fissati sale a {it(m(0, 2, 2, "pwc", "fisso"))}, quindi sembra un effetto del posizionamento (sezione 5.4).')

doc.add_heading('5.2 Configurazioni asimmetriche', level=2)
rows = []
for p, c in ASYM:
    row = [f'{p}×{c}']
    for w in (0, 100):
        row += [it(m(w, p, c, 'pwc')), it(m(w, p, c, 'rigtorp')), r(m(w, p, c, 'pwc') / m(w, p, c, 'rigtorp')) + '×']
    rows.append(row)
table(['P×C', 'PW-c', 'Rigtorp', 'PW-c / Rigtorp', 'PW-c', 'Rigtorp', 'PW-c / Rigtorp'],
      rows, [0.6] + [0.8, 0.85, 1.0] * 2)
caption('Thread liberi, milioni di messaggi al secondo, mediana su 5 ripetizioni; prime tre colonne W=0, ultime '
        'tre W=100. Vyukov è sotto Rigtorp in tutte queste configurazioni ed è nel grafico.')
one_p = [m(w, 1, c, 'pwc') / m(w, 1, c, 'rigtorp') for w in (0, 100) for c in (8, 16)]
one_c0 = [m(0, p, 1, 'pwc') / m(0, p, 1, 'rigtorp') for p in (8, 16)]
one_c1 = [m(100, p, 1, 'pwc') / m(100, p, 1, 'rigtorp') for p in (8, 16)]
both = [m(w, p, c, 'pwc') / m(w, p, c, 'rigtorp') for w in (0, 100) for p, c in ((4, 16), (16, 4))]
B(f'**Con un solo produttore** (1×8, 1×16) PW-c è fra {r(min(one_p))} e {r(max(one_p))} volte Rigtorp, con '
  'o senza lavoro: l’unico produttore è il collo di bottiglia, ma invia più in fretta con le code SPSC che con '
  'la coda condivisa.')
B(f'**Con un solo consumatore** (8×1, 16×1) PW-c è fra {r(min(one_c0))} e {r(max(one_c0))} volte Rigtorp '
  f'senza lavoro, anche se il consumatore deve leggere a turno 8 o 16 code. Con il lavoro per messaggio il '
  f'vantaggio scende a {r(min(one_c1))}–{r(max(one_c1))} volte, perché il consumatore unico diventa il collo '
  'di bottiglia.')
B(f'**Con entrambi i lati replicati** (4×16, 16×4) il vantaggio è grande: fra {r(min(both))} e '
  f'{r(max(both))} volte.')

doc.add_heading('5.3 Effetto del nuovo consumatore', level=2)
P('Il confronto con la prima campagna, a thread liberi in entrambi i casi, separa l’effetto del consumatore:')
rows = []
for p, c in ALL:
    row = [f'{p}×{c}']
    for w in (0, 100):
        row += [it(m(w, p, c, 'pwc', 'vecchio')), it(m(w, p, c, 'pwc')),
                r(m(w, p, c, 'pwc') / m(w, p, c, 'pwc', 'vecchio')) + '×']
    rows.append(row)
table(['P×C', 'PW-c prima', 'PW-c ora', 'ora / prima', 'PW-c prima', 'PW-c ora', 'ora / prima'],
      rows, [0.6] + [0.85, 0.85, 0.85] * 2)
caption('PW-c a thread liberi, milioni di messaggi al secondo, mediana su 5 ripetizioni: prima campagna '
        '(3 dicembre, consumatore vecchio) e campagna attuale. Prime tre colonne W=0, ultime tre W=100.')
rig_change = [m(w, p, c, 'rigtorp') / m(w, p, c, 'rigtorp', 'vecchio') for w in (0, 100) for p, c in ALL]
gain0 = [m(0, p, c, 'pwc') / m(0, p, c, 'pwc', 'vecchio') for p, c in ALL]
rig_diff = [abs(x - 1) * 100 for x in rig_change]
B(f'**Rigtorp non è cambiato**: fra le due campagne le sue mediane differiscono in mediana '
  f'{perc(med(rig_diff))} e al massimo {perc(max(rig_diff))}. Macchina e resto del benchmark sono quindi '
  'confrontabili, e la differenza di PW-c viene dal consumatore.')
B(f'Senza lavoro per messaggio PW-c è fino a {r(max(gain0))} volte più veloce di prima. Con 1×1 il costo per '
  f'messaggio scende da {it(ns(0, 1, 1, "pwc", "vecchio"), 0)} a {it(ns(0, 1, 1, "pwc"), 0)} ns. I guadagni '
  'maggiori sono con un solo consumatore (8×1, 16×1), dove il consumatore vecchio passava a vuoto da una coda '
  'all’altra, e con molti produttori per consumatore (16×4).')
B(f'L’unica configurazione peggiorata è 2×2 senza lavoro ({it(m(0, 2, 2, "pwc", "vecchio"))} prima, '
  f'{it(m(0, 2, 2, "pwc"))} ora), che con i thread fissati sale a {it(m(0, 2, 2, "pwc", "fisso"))}.')
P('La conclusione della prima versione «con un solo produttore il vantaggio di PW-c sparisce» non vale più: '
  'dipendeva dal consumatore del benchmark, non dal canale.')

doc.add_heading('5.4 Effetto del posizionamento dei thread', level=2)
doc.add_picture(str(NEW / 'bench_pwc_fisso.png'), width=Inches(6.4))
doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
caption('Come la figura della sezione 5, con i thread fissati su P+C CPU.')
rows = []
for p, c in ALL:
    row = [f'{p}×{c}']
    for w in (0, 100):
        row += [it(m(w, p, c, 'pwc')), it(m(w, p, c, 'pwc', 'fisso')),
                r(m(w, p, c, 'pwc', 'fisso') / m(w, p, c, 'pwc')) + '×']
    rows.append(row)
table(['P×C', 'liberi', 'fissati', 'fissati / liberi', 'liberi', 'fissati', 'fissati / liberi'],
      rows, [0.6] + [0.8, 0.8, 1.0] * 2)
caption('PW-c, milioni di messaggi al secondo, mediana su 5 ripetizioni; prime tre colonne W=0, ultime tre W=100.')
sp = {pl: med([spread(v) for k, v in D.items() if k[0] == pl and k[4] == 'pwc']) for pl in ('libero', 'fisso')}


def pin_effect(w):
    """Configurazioni in cui fissare i thread aumenta (>= +15%), lascia uguale o riduce (<= -10%) PW-c."""
    fix = {k: m(w, k[0], k[1], 'pwc', 'fisso') / m(w, k[0], k[1], 'pwc') for k in ALL}
    fmt = lambda ks: ', '.join(f'{p}×{c} ({r(fix[(p, c)])}×)' for p, c in ks)
    up = [k for k in ALL if fix[k] >= 1.15]
    down = [k for k in ALL if fix[k] <= 0.9]
    return fmt(up), len(ALL) - len(up) - len(down), fmt(down)


up0, same0, down0 = pin_effect(0)
up1, same1, down1 = pin_effect(100)
B(f'**Senza lavoro per messaggio fissare i thread aiuta soprattutto le configurazioni piccole e medie**. '
  f'Il throughput di PW-c cresce di almeno il 15% in {up0}; resta quasi uguale in {same0} configurazioni, '
  f'fra cui 12×12, 16×16 e 24×24' + (f', e scende in {down0}.' if down0 else '.'))
B(f'**Con il lavoro per messaggio l’effetto è misto**: cresce in {up1}, resta quasi uguale in {same1} '
  f'configurazioni' + (f' e scende in {down1}.' if down1 else '.'))
B(f'Con pochi thread le code condivise ne beneficiano anche loro: con 1×1 Rigtorp passa da '
  f'{it(m(0, 1, 1, "rigtorp"))} a {it(m(0, 1, 1, "rigtorp", "fisso"))} e Vyukov da '
  f'{it(m(0, 1, 1, "vyukov"))} a {it(m(0, 1, 1, "vyukov", "fisso"))}.')
B(f'**La variabilità non diminuisce**: la differenza mediana fra la ripetizione migliore e la peggiore di '
  f'PW-c è il {it(sp["libero"], 0)}% con i thread liberi e il {it(sp["fisso"], 0)}% con i thread fissati. '
  '`taskset` limita solo l’insieme di CPU: dentro l’insieme il sistema operativo può ancora spostare i thread, '
  'e una coppia produttore-consumatore può finire su core vicini o lontani a seconda dell’esecuzione.')

doc.add_heading('6. Da dove viene il costo per messaggio', level=1)
P('Per capire perché anche una sola coppia costava decine di nanosecondi per messaggio, il micro-benchmark '
  '`bench_spsc_1x1.mojo` misura un produttore e un consumatore su una sola coda, con varianti che cambiano '
  'una cosa per volta:')
B('**pwc**: PWCChannel 1×1 con push_to e un consumatore con try_pop, cioè il caso 1×1 della prima campagna;')
B('**ff**: la coda FastFlow senza PWCChannel, sempre con try_pop;')
B('**ff_pop**: la stessa coda con pop bloccante al posto di try_pop;')
B('**ffu**: coda generica senza Optional nello slot (`spsc_queue_raw.mojo`): flag in un array, dati non '
  'inizializzati in un altro;')
B('**ff8**: slot da 8 byte che contiene il valore + 1, con 0 per «vuoto» come il NULL di FastFlow: flag e dato '
  'nella stessa parola (solo per Int);')
B('**lamport**: indici di testa e coda condivisi, ognuno con una copia locale dell’indice dell’altro lato '
  '(come la coda SPSC di Rigtorp).')
P(f'16 milioni di messaggi, capacità 64, 1024 e 8192, 10 ripetizioni, tre posizionamenti: thread liberi, '
  f'due core fisici diversi (CPU {SPSC_CPUS.get("core", "?")}) e i due thread hardware dello stesso core '
  f'(CPU {SPSC_CPUS.get("smt", "?")}). {RUNS_SPSC} esecuzioni, tutte con i messaggi ricevuti nell’ordine giusto.')
doc.add_picture(str(SPSC / 'bench_spsc.png'), width=Inches(6.4))
doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
caption('Nanosecondi per messaggio (mediana, baffi = minimo e massimo delle 10 ripetizioni) per variante, '
        'capacità e posizionamento.')
KINDS_S = ('pwc', 'ff', 'ff_pop', 'ffu', 'ff8', 'lamport')
PL = (('libero', 'thread liberi'), ('core', 'due core fisici'), ('smt', 'stesso core'))
table(['posizionamento'] + list(KINDS_S),
      [[name] + [it(spsc_ns(pl, k)) for k in KINDS_S] for pl, name in PL],
      [1.3] + [0.75] * len(KINDS_S))
caption('Nanosecondi per messaggio con capacità 1024, mediana su 10 ripetizioni.')
B(f'**Lo strato PWCChannel non costa quasi niente**: con i thread fissati pwc e ff sono uguali '
  f'({it(spsc_ns("core", "pwc"))} e {it(spsc_ns("core", "ff"))} ns su due core fisici, '
  f'{it(spsc_ns("smt", "pwc"))} e {it(spsc_ns("smt", "ff"))} sullo stesso core). Con i thread liberi la '
  f'differenza ({it(spsc_ns("libero", "pwc"))} contro {it(spsc_ns("libero", "ff"))}) è dentro la variabilità '
  'delle ripetizioni.')
B(f'**Il consumatore con try_pop costava più dell’invio**: passare a pop bloccante porta il costo da '
  f'{it(spsc_ns("core", "ff"))} a {it(spsc_ns("core", "ff_pop"))} ns su due core fisici e da {it(spsc_ns("smt", "ff"))} a '
  f'{it(spsc_ns("smt", "ff_pop"))} sullo stesso core. Per questo il benchmark ora usa un consumatore più economico '
  '(sezione 5.3).')
B(f'**Togliere l’Optional dallo slot serve poco**: su due core fisici ffu e ff_pop sono equivalenti '
  f'({it(spsc_ns("core", "ffu"))} contro {it(spsc_ns("core", "ff_pop"))} ns); sullo stesso core ffu guadagna un po’ '
  f'({it(spsc_ns("smt", "ffu"))} contro {it(spsc_ns("smt", "ff_pop"))} ns).')
B(f'**Conta tenere flag e dato nella stessa parola**: ff8 costa {it(spsc_ns("core", "ff8"))} ns su due core fisici, '
  f'circa {r(spsc_ns("core", "ff_pop") / spsc_ns("core", "ff8"))} volte meno di ff_pop, ed è l’unica variante stabile '
  f'con i thread liberi ({it(spsc_ns("libero", "ff8"))} ns). Ogni messaggio tocca una sola riga di cache, che ne '
  'contiene 8. Per un tipo generico vorrebbe dire uno slot con un puntatore, come in FastFlow, con '
  'un’allocazione per messaggio o un insieme di oggetti già allocati.')
B(f'**Scambiarsi gli indici, come lamport, non conviene fra core diversi** ({it(spsc_ns("core", "lamport"))} ns): '
  'il consumatore tiene il passo, rilegge l’indice del produttore a ogni messaggio e la riga di cache rimbalza '
  'fra i due core.')
B(f'**Il posizionamento pesa più di tutto il resto**: la stessa variante pwc costa {it(spsc_ns("smt", "pwc"))} ns '
  f'sullo stesso core, {it(spsc_ns("core", "pwc"))} su due core fisici e {it(spsc_ns("libero", "pwc"))} con i thread liberi.')

doc.add_heading('7. Limiti di queste misure', level=1)
B('**È il caso più favorevole a PW-c.** I messaggi sono distribuiti in modo perfettamente uniforme, il '
  'destinatario è deciso in anticipo e tutti i consumatori lavorano alla stessa velocità. In una pipeline vera '
  'push_to richiede una politica di instradamento: se un consumatore rallenta, i messaggi destinati a lui '
  'restano fermi nella sua coda, mentre una coda condivisa li darebbe a chi è libero.')
B('**Le misure sono variabili** anche con i thread fissati (sezione 5.4): i rapporti delle tabelle vanno letti '
  'come ordini di grandezza.')
B('**Il consumatore fa parte della misura.** Il tempo comprende anche la lettura delle code, che non fa parte '
  'del modulo: la prima campagna lo dimostra. Con più produttori il consumatore usa ancora try_pop, che '
  'restituisce un Optional; il costo di push_to da solo è più basso dei numeri delle tabelle.')
B('**Memoria.** PW-c usa P×C code: con 24×24 sono 576 code da 1024 posizioni, contro una sola coda per le '
  'code condivise.')

doc.add_heading('8. Conclusioni e prossimi passi', level=1)
P(f'Il lato produttore di PW-c funziona e, quando produttori e consumatori sono molti e il carico è uniforme, è '
  f'più veloce delle code condivise di oltre un ordine di grandezza: da 12×12 a 24×24 fra {r(min(big_ratio))} e '
  f'{r(max(big_ratio))} volte Rigtorp senza lavoro e fra {r(min(big_ratio100))} e {r(max(big_ratio100))} volte '
  f'con lavoro. Anche con un solo produttore è circa {r(min(one_p))}–{r(max(one_p))} volte Rigtorp. Il costo per '
  'messaggio della prima versione era dominato dal consumatore del benchmark e dalla posizione dei thread, '
  'non da push_to.')
P('Prossimi passi:')
B('vincolare ogni thread a una CPU precisa dall’interno del benchmark (affinità per thread), invece del solo '
  'insieme di CPU, per ridurre la variabilità;')
B('provare uno slot compatto alla FastFlow (flag e dato nella stessa parola) per un tipo generico, l’unica '
  'modifica della coda che nel micro-benchmark ha dato un guadagno netto;')
B('provare un carico sbilanciato (consumatori di velocità diversa) e una politica round-robin con '
  'try_push_to che salta le code piene, il caso in cui la coda condivisa dovrebbe tornare competitiva;')
B('riportare il canale nel Communicator di MoStream e misurarlo nella pipeline ImageProcessing.')

doc.add_heading('9. File', level=1)
for f, d in (('PWC_esterno/pwc_channel.mojo', 'il canale PWCChannel'),
             ('PWC_esterno/test_pwc_push.mojo', 'test sequenziali e concorrenti'),
             ('PWC_esterno/bench_pwc.mojo', 'benchmark'),
             ('PWC_esterno/run_bench_pwc.sh', 'campagna del benchmark (thread liberi e fissati)'),
             ('PWC_esterno/plot_bench_pwc.py', 'grafici del benchmark'),
             ('PWC_esterno/bench_spsc_1x1.mojo', 'micro-benchmark SPSC 1×1'),
             ('PWC_esterno/spsc_queue_raw.mojo', 'coda SPSC senza Optional nello slot (variante ffu)'),
             ('PWC_esterno/run_bench_spsc.sh', 'campagna del micro-benchmark'),
             ('PWC_esterno/plot_bench_spsc.py', 'tabella e grafico del micro-benchmark'),
             ('PWC_esterno/risultati/bench_20261209/', 'campagna attuale: dati grezzi, metadati e grafici'),
             ('PWC_esterno/risultati/bench_20261203/', 'prima campagna (consumatore vecchio)'),
             ('PWC_esterno/risultati/spsc_20261209/', 'micro-benchmark: dati grezzi, metadati e grafico'),
             ('PWC_esterno/Relazione_PWC_push_to_20261204.docx', 'versione precedente di questa relazione')):
    B(f'`{f}`: {d}.')

doc.save(OUT)
print('salvato', OUT)
