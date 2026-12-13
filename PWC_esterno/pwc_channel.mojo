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

# PWCChannel: canale fra N produttori e M consumatori secondo lo schema PW-c
# (pairwise channels), implementato FUORI da MoStream per essere provato da solo
# prima di portarlo nel Communicator.
#
# Ogni coppia (produttore p, consumatore c) ha una coda SPSC FastFlow propria,
# quindi ogni coda ha davvero un solo produttore e un solo consumatore e nessuna
# operazione usa istruzioni atomiche read-modify-write. È lo schema della farm di
# FastFlow, dove l'emitter ha una coda per ogni worker.
#
# Questo file contiene per ora solo il lato produttore:
#   push_to(item, p, c)      scrive nella coda (p, c), aspettando se è piena;
#                            equivale a ff_send_out_to(task, c) di FastFlow.
#   try_push_to(item, p, c)  come push_to ma senza aspettare: None se l'elemento
#                            è stato inserito, altrimenti restituisce l'elemento.
# Il lato consumatore (pop / try_pop sulle N code d'ingresso) e la fine dello
# stream verranno dopo; intanto queue(p, c) dà accesso diretto alla coda, che
# i test usano per leggere.
#
# Regole d'uso (come per ogni coda SPSC):
#   - la coda (p, c) è scritta solo dal produttore p e letta solo dal consumatore c;
#   - due operazioni contemporanee non devono usare lo stesso indice di produttore
#     (né lo stesso indice di consumatore).
# Gli indici fuori intervallo interrompono il programma: senza controllo si
# accederebbe a una coda inesistente senza alcun errore.

from std.collections import Optional
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from std.os import abort
from MoStream.SPSC_queue_fastflow import FastFlowSPSCQueue

struct PWCChannel[T: Copyable & Deinitable](Movable):
    comptime Queue = FastFlowSPSCQueue[Self.T]
    comptime QueuePointer = Pointer[Self.Queue, MutUntrackedOrigin]
    # N*M code allocate sullo heap; quella della coppia (p, c) è in posizione p*M + c,
    # quindi le M code di uno stesso produttore sono consecutive.
    var queues: Self.QueuePointer
    var producers: Int
    var consumers: Int

    # producers x consumers code, ciascuna da capacity posizioni.
    def __init__(out self, producers: Int, consumers: Int, capacity: Int) raises:
        if producers < 1 or consumers < 1:
            raise Error("PWCChannel: servono almeno un produttore e un consumatore")
        self.producers = producers
        self.consumers = consumers
        var count = producers * consumers
        self.queues = unsafe_alloc[Self.Queue](count)
        for i in range(count):
            # FastFlowSPSCQueue rifiuta capacity < 1 con un'eccezione.
            self.queues.unsafe_offset(i).unsafe_write(Self.Queue(capacity))

    def __init__(out self, *, deinit move: Self):
        self.queues = move.queues
        self.producers = move.producers
        self.consumers = move.consumers

    # Distrugge le code (e gli elementi rimasti) e libera la memoria.
    def __deinit__(deinit self):
        for i in range(self.producers * self.consumers):
            self.queues.unsafe_offset(i).unsafe_deinit_pointee()
        self.queues.unsafe_free()

    # Coda della coppia (producer, consumer), con controllo degli indici.
    @always_inline
    def queue(self, producer: Int, consumer: Int) -> Self.QueuePointer:
        if producer < 0 or producer >= self.producers:
            abort("PWCChannel: producer index out of range")
        if consumer < 0 or consumer >= self.consumers:
            abort("PWCChannel: consumer index out of range")
        return self.queues.unsafe_offset(producer * self.consumers + consumer)

    # push_to: inserisce item nella coda (producer, consumer), aspettando se è piena.
    # Aspetta solo il consumatore scelto: le altre code del produttore non contano.
    def push_to(self, var item: Self.T, producer: Int, consumer: Int):
        self.queue(producer, consumer)[].push(item^)

    # try_push_to: prova a inserire item nella coda (producer, consumer) senza aspettare.
    # Restituisce None se l'ha inserito, altrimenti l'elemento stesso (coda piena),
    # così il chiamante può riprovare più tardi senza perderlo.
    def try_push_to(self, var item: Self.T, producer: Int, consumer: Int) -> Optional[Self.T]:
        return self.queue(producer, consumer)[].try_push(item^)
