# ===------------------------------------------------------------------------=== #
#  This program is free software; you can redistribute it and/or modify it
#  under the terms of the GNU Lesser General Public License version 3 as
#  published by the Free Software Foundation.
#
#  This program is distributed in the hope that it will be useful, but WITHOUT
#  ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
#  FITNESS FOR A PARTICULAR PURPOSE.  See the GNU Lesser General Public
#  License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with this program; if not, write to the Free Software Foundation,
#  Inc., 59 Temple Place - Suite 330, Boston, MA 02111-1307, USA.
# ===------------------------------------------------------------------------=== #

# Matrice N x M di code SPSC FastFlow: lo schema PW-c (pairwise channels) del
# Communicator. Ogni coppia (produttore p, consumatore c) ha una coda propria,
# quindi ogni coda ha davvero un solo produttore e un solo consumatore e nessuna
# operazione richiede istruzioni atomiche read-modify-write.
#
# È lo stesso schema della farm di FastFlow:
#   - l'emitter (ff_loadbalancer, ff/lb.hpp) ha una coda SPSC per ogni worker;
#     ff_send_out_to(task, id) scrive direttamente nella coda del worker id,
#     mentre la politica di default (round-robin) prova il worker successivo e,
#     se la sua coda è piena, passa a quello dopo;
#   - il collector (ff_gatherer, ff/gt.hpp) legge a turno dalle code dei worker.
# Qui ogni produttore fa da "emitter" verso gli M consumatori e ogni consumatore
# fa da "collector" sulle N code d'ingresso.
#
# La matrice contiene solo le code e lo stato privato di ciascun lato (cursori
# round-robin e flag di EOS ricevuti). Il protocollo di fine stream sta nel
# Communicator, che conosce il MessageWrapper.
#
# Stato privato: ogni produttore e ogni consumatore ha un blocco da 128 byte
# allocato fuori dalla struttura (vedi il commento in SPSC_queue_fastflow.mojo
# sul perché lo stato modificato da thread diversi non deve stare in self) e
# scritto da un solo thread; il passo di 128 byte evita il false sharing.

from std.collections import Optional
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from std.sys.info import size_of
from MoStream.SPSC_queue_fastflow import FastFlowSPSCQueue

# Stato privato di un produttore o di un consumatore.
struct PWCursor(Movable):
    comptime PAD_BYTES = 128 - 2 * size_of[Int]()
    # Produttore: prossimo consumatore da provare (round-robin).
    # Consumatore: prossima coda d'ingresso da leggere (round-robin).
    var next: Int
    # Solo consumatore: numero di code d'ingresso da cui ha già ricevuto l'EOS.
    var eos_seen: Int
    var pad: Array[UInt8, Self.PAD_BYTES]

    def __init__(out self):
        self.next = 0
        self.eos_seen = 0
        self.pad = Array[UInt8, Self.PAD_BYTES](uninitialized=True)

    def __init__(out self, *, deinit move: Self):
        self.next = move.next
        self.eos_seen = move.eos_seen
        self.pad = Array[UInt8, Self.PAD_BYTES](uninitialized=True)

struct SPSCMatrix[T: Copyable & Deinitable](Movable):
    comptime Queue = FastFlowSPSCQueue[Self.T]
    comptime QueuePointer = Pointer[Self.Queue, MutUntrackedOrigin]
    comptime CursorPointer = Pointer[PWCursor, MutUntrackedOrigin]
    # N*M code, quella della coppia (p, c) in posizione p*M + c.
    var queues: Self.QueuePointer
    # N blocchi di stato, uno per produttore.
    var prod_state: Self.CursorPointer
    # M blocchi di stato, uno per consumatore.
    var cons_state: Self.CursorPointer
    # M*N flag (riga c = consumatore c): True se la coda (p, c) ha già consegnato l'EOS.
    var eos_flags: Pointer[Bool, MutUntrackedOrigin]
    var producers: Int
    var consumers: Int

    # producers x consumers code, ciascuna da capacity posizioni.
    def __init__(out self, producers: Int, consumers: Int, capacity: Int) raises:
        if producers < 0 or consumers < 1:
            raise Error("SPSCMatrix: servono almeno un consumatore e un numero di produttori non negativo")
        self.producers = producers
        self.consumers = consumers
        var count = producers * consumers
        # max(1, ...): con zero produttori non c'è nessuna coda, ma l'allocazione resta valida.
        self.queues = unsafe_alloc[Self.Queue](max(1, count))
        for i in range(count):
            self.queues.unsafe_offset(i).unsafe_write(Self.Queue(capacity))
        self.prod_state = unsafe_alloc[PWCursor](max(1, producers))
        for p in range(producers):
            var cursor = PWCursor()
            # Produttori sfasati: il primo messaggio del produttore p va al consumatore p mod M,
            # così all'avvio i produttori non riempiono tutti la stessa coda.
            cursor.next = p % consumers
            self.prod_state.unsafe_offset(p).unsafe_write(cursor^)
        self.cons_state = unsafe_alloc[PWCursor](consumers)
        for c in range(consumers):
            self.cons_state.unsafe_offset(c).unsafe_write(PWCursor())
        self.eos_flags = unsafe_alloc[Bool](max(1, count))
        for i in range(count):
            self.eos_flags.unsafe_offset(i).unsafe_write(False)

    def __init__(out self, *, deinit move: Self):
        self.queues = move.queues
        self.prod_state = move.prod_state
        self.cons_state = move.cons_state
        self.eos_flags = move.eos_flags
        self.producers = move.producers
        self.consumers = move.consumers

    # Distrugge le code (e i messaggi rimasti) e libera lo stato.
    def __deinit__(deinit self):
        var count = self.producers * self.consumers
        for i in range(count):
            self.queues.unsafe_offset(i).unsafe_deinit_pointee()
        self.queues.unsafe_free()
        for p in range(self.producers):
            self.prod_state.unsafe_offset(p).unsafe_deinit_pointee()
        self.prod_state.unsafe_free()
        for c in range(self.consumers):
            self.cons_state.unsafe_offset(c).unsafe_deinit_pointee()
        self.cons_state.unsafe_free()
        self.eos_flags.unsafe_free()

    # Coda della coppia (producer, consumer).
    @always_inline
    def queue(self, producer: Int, consumer: Int) -> Self.QueuePointer:
        return self.queues.unsafe_offset(producer * self.consumers + consumer)

    @always_inline
    def producer_state(self, producer: Int) -> Self.CursorPointer:
        return self.prod_state.unsafe_offset(producer)

    @always_inline
    def consumer_state(self, consumer: Int) -> Self.CursorPointer:
        return self.cons_state.unsafe_offset(consumer)

    # Flag "EOS già ricevuto" della coda (producer, consumer); lo legge e scrive solo il consumatore.
    @always_inline
    def eos_flag(self, producer: Int, consumer: Int) -> Pointer[Bool, MutUntrackedOrigin]:
        return self.eos_flags.unsafe_offset(consumer * self.producers + producer)

    # push_to bloccante: aspetta che la coda (producer, consumer) abbia posto.
    def push_to(self, var item: Self.T, producer: Int, consumer: Int):
        self.queue(producer, consumer)[].push(item^)

    # try_push_to: None se inserito, altrimenti restituisce l'elemento (coda piena).
    def try_push_to(self, var item: Self.T, producer: Int, consumer: Int) -> Optional[Self.T]:
        return self.queue(producer, consumer)[].try_push(item^)

    # try_push senza destinatario: round-robin dal cursore del produttore, saltando le
    # code piene (come la politica di default del load balancer di FastFlow). Un giro
    # completo su tutte le M code; restituisce l'elemento se sono tutte piene.
    def try_push(self, var item: Self.T, producer: Int) -> Optional[Self.T]:
        var state = self.producer_state(producer)
        var consumer = state[].next
        var pending = Optional(item^)
        for _ in range(self.consumers):
            var rejected = self.queue(producer, consumer)[].try_push(pending.take())
            consumer = 0 if consumer + 1 >= self.consumers else consumer + 1
            if not rejected:
                # Il prossimo messaggio parte dal consumatore successivo.
                state[].next = consumer
                return None
            pending = rejected^
        return pending^

    # push senza destinatario: ripete try_push finché una delle M code ha posto.
    def push(self, var item: Self.T, producer: Int):
        var pending = self.try_push(item^, producer)
        while pending:
            pending = self.try_push(pending.take(), producer)
