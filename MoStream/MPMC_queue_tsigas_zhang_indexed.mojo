# Coda MPMC generica costruita sul porting Tsigas–Zhang (MPMC_queue_tsigas_zhang.mojo),
# usata dai communicator di MoStream con -D MOSTREAM_TSIGAS.
#
# La coda Tsigas–Zhang trasporta soltanto UInt64. Per trasportare messaggi T
# qualsiasi si usa uno schema a indici (lo stesso che wCQ usa internamente):
#
#   cells        : capacity celle Optional[T], ciascuna identificata da un indice;
#   free_indices : ring Tsigas–Zhang con gli indici delle celle libere;
#   full_indices : ring Tsigas–Zhang con gli indici delle celle piene, in ordine FIFO.
#
#   try_push(x): i = free_indices.try_pop(); cells[i] = x; full_indices.push(i)
#   try_pop()  : i = full_indices.try_pop(); x = cells[i]; free_indices.push(i)
#
# Chi estrae un indice da un ring ne è l'unico proprietario finché non lo
# reinserisce nell'altro: la cella non è mai accessibile a due task insieme.
# La CAS SEQUENTIAL con cui l'indice entra in full_indices pubblica il dato
# scritto nella cella; la CAS con cui il consumatore lo estrae lo rende visibile.
#
# Costo: ogni inserimento e ogni estrazione eseguono due operazioni Tsigas–Zhang
# (una per ring), non una. Nessuna allocazione per messaggio.
#
# Dimensionamento: un ring di L celle fisiche offre L-2 posti. Ogni ring deve poter
# contenere tutti i capacity indici, quindi L è la potenza di due >= capacity + 2;
# i reinserimenti di indici non trovano mai il ring pieno. In più L non scende sotto
# TSIGAS_MIN_RING_SIZE: la capacità utile resta `capacity` (circolano solo quegli
# indici), ma il ring fa un giro completo solo ogni L operazioni.
#
# Perché il minimo: head e tail sono indici modulo L e le celle hanno due soli
# colori, quindi il porting di base vale solo sotto l'ipotesi del Teorema 1 del
# paper (nessuna operazione sospesa mentre se ne completano più di l, con l legato
# a L). Uno stress di 4 produttori/4 consumatori con 800.000 valori sulla coda di
# base ha perso, duplicato o corrotto valori con L = 4 e 8 e si è bloccato con
# L = 16; con L = 64 e 1024 nessun errore, anche con 8+8 thread su 12 core.
# Il minimo riduce il rischio ABA, non lo elimina: non è una prova di correttezza.

from std.collections import Optional
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from std.os import abort
from MoStream.MPMC_queue_tsigas_zhang import TsigasZhangMPMCQueue


comptime TSIGAS_MIN_RING_SIZE = 1024

# Dimensione fisica del ring capace di contenere `capacity` indici.
def tsigas_ring_size_for(capacity: Int) -> Int:
    var ring_size = TSIGAS_MIN_RING_SIZE
    while ring_size - 2 < capacity:
        ring_size <<= 1
    return ring_size


# Inserimento bloccante di un indice. Gli indici sono sempre < capacity, quindi il
# controllo di intervallo della coda di base non può fallire: un errore qui
# indicherebbe una corruzione dello stato e il programma viene interrotto.
@always_inline
def _tsigas_push_index(mut ring: TsigasZhangMPMCQueue, index: Int):
    try:
        ring.push(UInt64(index))
    except e:
        abort("TsigasZhangIndexedQueue: " + String(e))


struct TsigasZhangIndexedQueue[T: Copyable & Deinitable](Movable):
    var capacity: Int
    var cells: Pointer[Optional[Self.T], MutUntrackedOrigin]
    var free_indices: TsigasZhangMPMCQueue
    var full_indices: TsigasZhangMPMCQueue

    # capacity è la capacità utile: il numero massimo di messaggi in coda.
    def __init__(out self, capacity: Int) raises:
        if capacity < 1:
            raise Error("TsigasZhangIndexedQueue: capacity must be >= 1")
        self.capacity = capacity
        var ring_size = tsigas_ring_size_for(capacity)
        self.free_indices = TsigasZhangMPMCQueue(ring_size)
        self.full_indices = TsigasZhangMPMCQueue(ring_size)
        self.cells = unsafe_alloc[Optional[Self.T]](capacity)
        for i in range(capacity):
            self.cells.unsafe_offset(i).unsafe_write(Optional[Self.T](None))
            # All'inizio tutte le celle sono libere.
            _tsigas_push_index(self.free_indices, i)

    # Spostamento: richiede che nessun task stia usando la coda.
    def __init__(out self, *, deinit move: Self):
        self.capacity = move.capacity
        self.cells = move.cells
        self.free_indices = move.free_indices^
        self.full_indices = move.full_indices^

    # Distruzione: richiede quiescenza. Le celle ancora piene distruggono il proprio T.
    def __deinit__(deinit self):
        for i in range(self.capacity):
            self.cells.unsafe_offset(i).unsafe_deinit_pointee()
        self.cells.unsafe_free()

    # None = inserito; Optional(item) = nessuna cella libera, il dato torna al chiamante.
    def try_push(mut self, var item: Self.T) -> Optional[Self.T]:
        var slot = self.free_indices.try_pop()
        if not slot:
            return Optional(item^)
        var index = Int(slot.take())
        self.cells.unsafe_offset(index)[] = Optional(item^)
        _tsigas_push_index(self.full_indices, index)
        return None

    # Attesa attiva di una cella libera, poi pubblicazione.
    def push(mut self, var item: Self.T):
        var index = Int(self.free_indices.pop())
        self.cells.unsafe_offset(index)[] = Optional(item^)
        _tsigas_push_index(self.full_indices, index)

    # Optional(dato) = estratto; None = osservata coda vuota.
    def try_pop(mut self) -> Optional[Self.T]:
        var slot = self.full_indices.try_pop()
        if not slot:
            return None
        var index = Int(slot.take())
        var item = self.cells.unsafe_offset(index)[].take()
        _tsigas_push_index(self.free_indices, index)
        return Optional(item^)

    # Attesa attiva di un dato.
    def pop(mut self) -> Self.T:
        var index = Int(self.full_indices.pop())
        var item = self.cells.unsafe_offset(index)[].take()
        _tsigas_push_index(self.free_indices, index)
        return item^
