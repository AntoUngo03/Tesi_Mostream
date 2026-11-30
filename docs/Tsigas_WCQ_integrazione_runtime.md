# Tsigas–Zhang e wCQ nei communicator MoStream

Oltre a Vyukov (predefinito) e Rigtorp, i communicator fra gli stadi possono
usare le code Tsigas–Zhang e wCQ. La selezione avviene in compilazione, come
per Rigtorp: nessun dispatch a runtime e nessuna coda inutilizzata allocata.

```sh
make -C MoStream/lib            # libpinning, come sempre
make -C MoStream/lib wcq        # solo per wCQ: primitive atomiche C

mojo build -I . -D MOSTREAM_TSIGAS=1 Tests/test_pipe_1.mojo -o /tmp/pipe-tsigas
mojo build -I . -D MOSTREAM_WCQ=1 -Xlinker MoStream/lib/wcq_atomics.o \
     Tests/test_pipe_1.mojo -o /tmp/pipe-wcq
```

Come per Rigtorp conta solo la presenza della definizione, non il valore.
Va definito al più uno fra `MOSTREAM_RIGTORP`, `MOSTREAM_TSIGAS`, `MOSTREAM_WCQ`
e `MOSTREAM_SPSC`, altrimenti la compilazione fallisce. Il runtime stampa il
backend scelto all'avvio (`Inter-stage queue: tsigas` / `wcq`). Con wCQ, senza
`wcq_atomics.o` il collegamento fallisce per simboli `mostream_wcq_*` mancanti.
Vyukov e Rigtorp non richiedono il modulo C.

L'ambito è lo stesso di Rigtorp: `Pipeline.run()` e `Pipeline.run_cooperative()`.
Le ready/wait queue dello scheduler cooperativo restano Vyukov.
`BlockingPipeline` (`pipeline_blocking.mojo`) ha una propria coda che conosce solo
Vyukov e Rigtorp: con `MOSTREAM_TSIGAS` o `MOSTREAM_WCQ` la compilazione viene
rifiutata, invece di usare Vyukov stampando il nome dell'altro backend.

## Messaggi generici su code di UInt64

Entrambe le code trasportano soltanto `UInt64`, mentre il Communicator trasporta
`MessageWrapper[T]`. Si usa lo schema a indici di wCQ:

- un array di `capacity` celle `Optional[T]`;
- un ring con gli indici delle celle libere, inizialmente tutti;
- un ring con gli indici delle celle piene, in ordine FIFO.

`try_push` estrae un indice libero, scrive la cella e pubblica l'indice nel ring
delle piene; `try_pop` fa il percorso inverso. Chi possiede un indice è l'unico
che accede alla sua cella. Nessuna allocazione per messaggio.

- **wCQ** (`MPMC_queue_wcq_indexed.mojo`): è lo schema del paper e di
  `WCQMPMCQueue`, con le stesse impostazioni (patience 16/64, `help_delay=16`).
  Cambia solo il contenuto dell'array dati, da `UInt64` a `Optional[T]`; i ring
  `_WCQRing` sono quelli del porting, non modificati.
- **Tsigas–Zhang** (`MPMC_queue_tsigas_zhang_indexed.mojo`): due istanze della
  coda di base, non modificata. Ogni push e ogni pop eseguono **due** operazioni
  Tsigas–Zhang invece di una: il confronto con Vyukov va letto tenendone conto.

La capacità utile coincide con `setQueueSize` per tutti i backend: al massimo
`queue_size` messaggi in coda. La memoria occupata invece è diversa (vedi sotto).

## Identità dei partecipanti (wCQ)

wCQ richiede un `tid` esclusivo per ogni partecipante concorrente. Il runtime
passa al Communicator l'indice di replica di chi chiama:

- task del runtime standard ed `Emitter`: indice del task nel proprio nodo;
- actor del runtime cooperativo: indice dell'actor nel proprio nodo.

Il Communicator lo converte: `tid = replica` per i produttori,
`tid = prodNum + replica` per i consumatori, quindi la coda ha `pN + cN` tid.
Uno stesso task è consumatore del communicator in ingresso e produttore di
quello in uscita, che sono code diverse. Nel runtime cooperativo un actor non
viene mai eseguito da due worker insieme: lo scheduler attende
`spin_until_not_busy` prima di avviarlo, anche durante il parcheggio, quindi le
operazioni con lo stesso tid non si sovrappongono. Con wCQ un indice fuori
intervallo interrompe il programma (`abort`), come fa il controllo del tid in
`WCQMPMCQueue`.

API: `push(msg, producer)`, `try_push(msg, producer)`,
`producer_finished(producer)`, `pop(consumer)`, `try_pop(consumer)`. Gli
overload senza indice restano per il codice esterno al runtime (benchmark che
usano il Communicator direttamente) e si comportano come prima con Vyukov,
Rigtorp, Tsigas e SPSC; con wCQ sono rifiutati **in compilazione**.

## Dimensionamento dei ring

- **wCQ**: il porting richiede `num_threads <= capacità` e capacità potenza di
  due `>= 4`. I ring usano quindi `ring_capacity = potenza di due >= max(4,
  queue_size, pN + cN)`, ma ricevono solo `queue_size` indici: la capacità utile
  resta quella richiesta anche con coda da 2 e farm a 4 repliche. Per
  `queue_size = 1024` i ring sono quelli dei benchmark wCQ vs Vyukov.
- **Tsigas–Zhang**: ogni ring ha `L = potenza di due >= max(queue_size + 2, 1024)`
  celle fisiche. Il minimo di 1024 è una scelta di sicurezza, motivata qui sotto.

### Limite della coda Tsigas–Zhang di base con ring piccoli

La validazione del porting (`docs/Tsigas_Zhang_validazione.json`) mantiene di
proposito il totale delle operazioni riuscite sotto L: **non** prova giri
completi concorrenti del ring, che invece in un communicator sono la norma.
`Tests/test_tsigas_zhang_stress.mojo` li prova sulla coda di base, senza wrapper
(4 produttori + 4 consumatori, 800.000 valori, Mojo 1.1.0, 12 thread, 25/11/2026):

| L (celle fisiche) | Locale (4+4, 3 prove) | `xilinx` (4+4 e 8+8, 5 prove ciascuna) |
| --- | --- | --- |
| 4 | 3 bloccate | 4+4: 1 bloccata, 1 con 1 perso e 1 fuori intervallo; 8+8: 5 bloccate |
| 8 | 2 bloccate, 1 con 3 persi, 1 duplicato, 2 fuori intervallo | 8+8: 1 con 1 perso e 1 duplicato |
| 16 | 2 bloccate | nessun errore |
| 64, 1024 | nessun errore (anche 8+8, 5 prove) | nessun errore |

Su `xilinx` (56 thread logici) ogni prova ha 300.000 valori per produttore.

È l'ABA previsto dal paper: `head` e `tail` sono indici modulo L e le celle
hanno due soli colori, quindi il Teorema 1 vale solo se nessuna operazione resta
sospesa mentre se ne completano più di l, con l legato a L. Con L = 4 basta
una minima interruzione. I valori fuori intervallo sono compatibili con un
marcatore di vuoto (0 o 1) decodificato come dato dopo che una guida ha fatto un
giro tornando al valore salvato. L'algoritmo di base non è stato modificato.
Con il minimo di 1024 celle il wrapper ha superato 80 prove da 200.000 messaggi
anche con `queue_size = 2`, ma il minimo **riduce** il rischio, non lo elimina:
in forte oversubscription o con pause lunghe (preemption, swap) l'ipotesi del
Teorema 1 può ancora essere violata.

## Test di integrazione

```sh
python3 Tests/run_runtime_queue_tests.py --mojo /percorso/mojo-1.1
python3 Tests/run_runtime_queue_tests.py --mojo /percorso/mojo-1.1 --backends tsigas,wcq
```

Stesse 72 configurazioni per backend del test Rigtorp (farm e collegamento MPMC,
runtime standard/cooperativo, 1/2/4 repliche, 0/1/2003 input, capacità 2/16,
payload `String`, ogni ID esattamente una volta). Il runner compila `wcq_atomics.o`
quando serve.

Esiti locali del 25/11/2026 (Mojo 1.1.0 `8189361e`, 12 thread logici; **non**
sulla VM `xilinx`):

- **288 configurazioni su 288 passate** con i quattro backend;
- stress aggiuntivo: Tsigas e wCQ, 200.000 messaggi, 4 repliche, capacità 2 e
  16, standard e cooperativo, farm e MPMC, 5 ripetizioni: **80 su 80 passate**;
- in un'esecuzione precedente della matrice, Rigtorp è andato una volta in
  timeout (cooperativo, farm, 2 repliche, 2003 input, capacità 2); ripetuta 30
  volte la stessa configurazione è passata sempre, come Vyukov. Per Rigtorp
  questa integrazione aggiunge solo un argomento ignorato; non c'è una copia dei
  sorgenti precedenti per provare che l'intermittenza esistesse già.

Sulla VM `xilinx` (ungolo@131.114.2.95, Mojo 1.1.0 `8189361e`, 56 thread
logici), 25/11/2026, copia `~/mostream-tsigas-wcq`:

- **288 configurazioni su 288 passate** con i quattro backend, Rigtorp compreso;
- stesso stress aggiuntivo di Tsigas e wCQ: **80 su 80 passate**.

Log: `Tests/risultati_runtime_queue/20261125-xilinx-tsigas-wcq.log` (campagna
completa) e `20261125-xilinx-matrice-4-backend.log` (dettaglio della matrice).

## Confronto prestazionale

Valgono le indicazioni di `Rigtorp_integrazione_runtime.md`: stesso programma
compilato cambiando solo la definizione, stessi input, capacità, parallelismo,
pinning e runtime; ordine alternato e ripetizioni. In più:

- Tsigas esegue due operazioni di coda per messaggio;
- wCQ chiama primitive atomiche C non inline e controlla l'indice di replica;
- le celle `Optional[T]` sono le stesse di Vyukov, ma la memoria dei ring è
  diversa per ogni backend: non si impone uguale occupazione.

## Campagna ImagePipeline con le quattro code (`xilinx`, 25/11/2026)

Script `Benchmarks/ImagePipeline/run_campaign_4code.sh`, analisi
`plot_campaign_4code.py`; risultati, tabelle (`analisi.txt`) e grafici in
`Benchmarks/ImagePipeline/risultati/campagna_4code_20261125`. Stesso protocollo
della campagna EOS del 24/11: 5 ripetizioni per coda con ordine ruotato, 60 s a
512×512 e 20 s a lato variabile, 500 esecuzioni misurate. Verifica di
correttezza: 32 casi su 32 superati per le quattro code.

Rapporto delle mediane rispetto a Vyukov:

| Caso | Coda | 16×16 | 32×32 | 64×64 | 128×128 | 512×512 |
| --- | --- | --- | --- | --- | --- | --- |
| standard 1-16-16-16-1 | Rigtorp | 1,26 | 1,22 | 1,06 | 1,11 | 1,07 |
| | Tsigas–Zhang | 0,30 | 0,40 | 0,65 | 0,97 | 1,00 |
| | wCQ | 0,56 | 0,26 | 0,07 | 0,16 | 0,61 |
| standard 1-4-4-4-1 | Rigtorp | 0,95 | 0,98 | 1,00 | 1,00 | 0,98 |
| | Tsigas–Zhang | 0,95 | 0,97 | 0,99 | 1,00 | 0,99 |
| | wCQ | 0,41 | 0,57 | 0,84 | 0,92 | 0,96 |

Nel runtime cooperativo le quattro code stanno entro pochi punti percentuali
da Vyukov in tutti i casi. A 512×512, standard 1-8-16-8-1: Rigtorp 1,06,
Tsigas–Zhang 1,00, wCQ 0,79. Il crollo di wCQ a 64×64 con 50 thread è stabile
(5 ripetizioni fra 51k e 61k img/s). L'ipotesi, non verificata, è il costo
delle estrazioni a vuoto ripetute dal pop bloccante (fetch_add sulla testa e
percorso lento); servirebbe una profilazione.
