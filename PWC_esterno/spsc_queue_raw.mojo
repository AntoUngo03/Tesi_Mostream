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

# Coda SPSC alla FastFlow senza Optional nello slot: variante sperimentale di
# MoStream/SPSC_queue_fastflow.mojo, per misurare quanto costa l'Optional.
#
# In FastFlowSPSCQueue ogni slot è un flag `full` più un Optional[T]. L'Optional è
# ridondante (il flag dice già se c'è un dato), allunga lo slot (24 byte con T = Int
# invece di 8) e va costruito a ogni push. Qui:
#   - flags: un Atomic[UInt64] per posizione, 0 = vuota, 1 = piena (il NULL di FastFlow);
#   - data:  un array di T NON inizializzato; la posizione i contiene un T valido
#            solo quando flags[i] = 1.
# push scrive il dato con unsafe_write e poi alza il flag (release); pop legge il flag
# (acquire), sposta fuori il dato con unsafe_take_pointee e abbassa il flag.
# Flag e dato stanno in due array diversi, quindi ogni messaggio tocca due righe di
# cache (una sola in ff8 di bench_spsc_1x1, che però funziona solo con Int).
#
# Regole d'uso come per FastFlowSPSCQueue: un solo produttore e un solo consumatore.

from std.atomic import Atomic, Ordering
from std.collections import Optional
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc

# Passo fra lo stato del produttore e quello del consumatore: 128 byte = 16 Int.
comptime RAW_LINE = 16

struct RawSPSCQueue[T: Copyable & Deinitable](Movable):
    comptime Flags = Pointer[Atomic[UInt64], MutUntrackedOrigin]
    comptime Data = Pointer[Self.T, MutUntrackedOrigin]
    comptime Ints = Pointer[Int, MutUntrackedOrigin]
    var flags: Self.Flags
    var data: Self.Data
    # Indici privati: [0] del produttore, [RAW_LINE] del consumatore; ognuno scritto
    # da un solo thread, su righe di cache diverse.
    var index: Self.Ints
    var size: Int

    def __init__(out self, capacity: Int = 1024) raises:
        if capacity < 1:
            raise Error("RawSPSCQueue: capacity deve essere almeno 1")
        self.size = capacity
        self.flags = unsafe_alloc[Atomic[UInt64]](capacity)
        for i in range(capacity):
            self.flags.unsafe_offset(i).unsafe_write(Atomic[UInt64](0))
        self.data = unsafe_alloc[Self.T](capacity)  # non inizializzato
        self.index = unsafe_alloc[Int](2 * RAW_LINE)
        for i in range(2 * RAW_LINE):
            self.index.unsafe_offset(i).unsafe_write(0)

    def __init__(out self, *, deinit move: Self):
        self.flags = move.flags
        self.data = move.data
        self.index = move.index
        self.size = move.size

    # Distrugge solo gli elementi rimasti (posizioni con il flag alzato).
    def __deinit__(deinit self):
        for i in range(self.size):
            if self.flags.unsafe_offset(i)[].load() != 0:
                self.data.unsafe_offset(i).unsafe_deinit_pointee()
            self.flags.unsafe_offset(i).unsafe_deinit_pointee()
        self.flags.unsafe_free()
        self.data.unsafe_free()
        self.index.unsafe_free()

    @always_inline
    def _advance(self, p: Self.Ints):
        p[] = 0 if p[] + 1 >= self.size else p[] + 1

    def push(self, var item: Self.T):
        var i = self.index[]
        var flag = self.flags.unsafe_offset(i)
        while flag[].load[ordering=Ordering.ACQUIRE]() != 0:
            pass
        self.data.unsafe_offset(i).unsafe_write(item^)
        flag[].store[ordering=Ordering.RELEASE](1)
        self._advance(self.index)

    # None se l'elemento è entrato, altrimenti l'elemento stesso (coda piena).
    def try_push(self, var item: Self.T) -> Optional[Self.T]:
        var i = self.index[]
        var flag = self.flags.unsafe_offset(i)
        if flag[].load[ordering=Ordering.ACQUIRE]() != 0:
            return Optional(item^)
        self.data.unsafe_offset(i).unsafe_write(item^)
        flag[].store[ordering=Ordering.RELEASE](1)
        self._advance(self.index)
        return None

    def pop(self) -> Self.T:
        var p = self.index.unsafe_offset(RAW_LINE)
        var i = p[]
        var flag = self.flags.unsafe_offset(i)
        while flag[].load[ordering=Ordering.ACQUIRE]() == 0:
            pass
        var item = self.data.unsafe_offset(i).unsafe_take_pointee()
        flag[].store[ordering=Ordering.RELEASE](0)
        self._advance(p)
        return item^

    def try_pop(self) -> Optional[Self.T]:
        var p = self.index.unsafe_offset(RAW_LINE)
        var i = p[]
        var flag = self.flags.unsafe_offset(i)
        if flag[].load[ordering=Ordering.ACQUIRE]() == 0:
            return None
        var item = self.data.unsafe_offset(i).unsafe_take_pointee()
        flag[].store[ordering=Ordering.RELEASE](0)
        self._advance(p)
        return Optional(item^)

    def capacity(self) -> Int:
        return self.size
