# Coda MPMC generica costruita sui ring wCQ di MPMC_queue_wcq.mojo,
# usata dai communicator di MoStream con -D MOSTREAM_WCQ.
# Adattamento sotto licenza MIT come il porting di base; vedi docs/WCQ_LICENSE.txt.
#
# Lo schema è quello del paper e di WCQMPMCQueue: un array dati e due ring di
# indici (free_indices, allocated_indices). L'unica differenza è che l'array dati
# contiene celle Optional[T] invece di UInt64, così il Communicator può
# trasportare MessageWrapper[T] qualsiasi. L'algoritmo dei ring non cambia.
#
# Ogni partecipante concorrente deve usare un tid esclusivo in [0, num_threads).
# Il Communicator assegna tid = indice di replica ai produttori e
# tid = numero di produttori + indice di replica ai consumatori.
#
# Dimensionamento: i ring hanno ring_capacity = potenza di due >= max(4, capacity,
# num_threads), il minimo accettato dal porting di base, ma all'avvio free_indices
# riceve soltanto `capacity` indici. La capacità utile resta quindi quella
# richiesta anche quando i partecipanti sono più delle celle (es. capacità 2 e
# farm con 4 repliche): il vincolo num_threads <= capacità riguarda i ring.
#
# Le primitive atomiche sono funzioni C opache (wcq_atomics.c, SEQUENTIAL): i
# fence RELEASE/ACQUIRE esplicitano l'ordine fra la cella dati e la pubblicazione
# dell'indice; su x86-64 non generano istruzioni.
# I programmi devono essere collegati con MoStream/lib/wcq_atomics.o.

from std.atomic import Ordering, fence
from std.collections import Optional
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from MoStream.MPMC_queue_wcq import _WCQRing


def wcq_ring_capacity_for(capacity: Int, num_threads: Int) -> Int:
    var needed = max(4, max(capacity, num_threads))
    var ring_capacity = 4
    while ring_capacity < needed:
        ring_capacity <<= 1
    return ring_capacity


struct WCQIndexedQueue[T: Copyable & Deinitable](Movable):
    var capacity: Int
    var num_threads: Int
    var cells: Pointer[Optional[Self.T], MutUntrackedOrigin]
    var free_indices: _WCQRing
    var allocated_indices: _WCQRing

    # Stessi parametri predefiniti di WCQMPMCQueue e dei benchmark wCQ vs Vyukov.
    def __init__(out self, capacity: Int, num_threads: Int, *, patience_enq: Int = 16, patience_deq: Int = 64, help_delay: Int = 16) raises:
        if capacity < 1:
            raise Error("WCQIndexedQueue: capacity must be >= 1")
        if num_threads < 1 or num_threads > 65535:
            raise Error("WCQIndexedQueue: require 1 <= num_threads <= 65535")
        var ring_capacity = wcq_ring_capacity_for(capacity, num_threads)
        if UInt64(ring_capacity) > (UInt64(1) << 40):
            raise Error("WCQIndexedQueue: capacity exceeds the supported bound")
        self.capacity = capacity
        self.num_threads = num_threads
        self.free_indices = _WCQRing(ring_capacity, num_threads, False, patience_enq, patience_deq, help_delay)
        self.allocated_indices = _WCQRing(ring_capacity, num_threads, False, patience_enq, patience_deq, help_delay)
        self.cells = unsafe_alloc[Optional[Self.T]](capacity)
        for i in range(capacity):
            self.cells.unsafe_offset(i).unsafe_write(Optional[Self.T](None))
            # Costruzione quiescente: il tid 0 non è in uso da nessun altro.
            self.free_indices.enqueue(UInt64(i), 0)

    # Spostamento: richiede quiescenza.
    def __init__(out self, *, deinit move: Self):
        self.capacity = move.capacity
        self.num_threads = move.num_threads
        self.cells = move.cells
        self.free_indices = move.free_indices^
        self.allocated_indices = move.allocated_indices^

    # Distruzione: richiede quiescenza. Le celle ancora piene distruggono il proprio T.
    def __deinit__(deinit self):
        for i in range(self.capacity):
            self.cells.unsafe_offset(i).unsafe_deinit_pointee()
        self.cells.unsafe_free()

    @always_inline
    def _publish(self, index: UInt64, var item: Self.T, tid: Int):
        self.cells.unsafe_offset(Int(index))[] = Optional(item^)
        fence[ordering=Ordering.RELEASE]()
        self.allocated_indices.enqueue(index, tid)

    @always_inline
    def _take(self, index: UInt64, tid: Int) -> Self.T:
        fence[ordering=Ordering.ACQUIRE]()
        var item = self.cells.unsafe_offset(Int(index))[].take()
        fence[ordering=Ordering.RELEASE]()
        self.free_indices.enqueue(index, tid)
        return item^

    # None = inserito; Optional(item) = nessuna cella libera, il dato torna al chiamante.
    def try_push(self, var item: Self.T, tid: Int) -> Optional[Self.T]:
        var slot = self.free_indices.dequeue(tid)
        if not slot:
            return Optional(item^)
        fence[ordering=Ordering.ACQUIRE]()
        self._publish(slot.take(), item^, tid)
        return None

    # Attesa attiva di una cella libera (non wait-free), poi pubblicazione.
    def push(self, var item: Self.T, tid: Int):
        var slot = self.free_indices.dequeue(tid)
        while not slot:
            slot = self.free_indices.dequeue(tid)
        fence[ordering=Ordering.ACQUIRE]()
        self._publish(slot.take(), item^, tid)

    # Optional(dato) = estratto; None = osservata coda vuota.
    def try_pop(self, tid: Int) -> Optional[Self.T]:
        var slot = self.allocated_indices.dequeue(tid)
        if not slot:
            return None
        return Optional(self._take(slot.take(), tid))

    # Attesa attiva di un dato (non wait-free).
    def pop(self, tid: Int) -> Self.T:
        var slot = self.allocated_indices.dequeue(tid)
        while not slot:
            slot = self.allocated_indices.dequeue(tid)
        return self._take(slot.take(), tid)
