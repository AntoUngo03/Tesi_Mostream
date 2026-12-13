# Queue selection applies only to inter-stage communication, not scheduler queues.
# The backend is chosen at compile time (Vyukov when nothing is defined):
#   -D MOSTREAM_RIGTORP  -> Rigtorp
#   -D MOSTREAM_TSIGAS   -> Tsigas–Zhang (generic payloads through index rings)
#   -D MOSTREAM_WCQ      -> wCQ (generic payloads; link MoStream/lib/wcq_atomics.o)
#   -D MOSTREAM_SPSC     -> FastFlow SPSC queue (experimental): it is correct only
#                           on channels with exactly one producer and one consumer,
#                           and the Communicator rejects any other channel.
#   -D MOSTREAM_PWC      -> PW-c scheme: N x M FastFlow SPSC queues, one per
#                           (producer, consumer) pair (MoStream/SPSC_matrix.mojo).
#                           The Communicator builds the matrix itself and does not
#                           use CommunicationQueue; it is the only backend that
#                           offers push_to/try_push_to (routing to a given consumer).
# Define at most one of them.
#
# Every operation takes the caller's tid: an exclusive index in [0, num_threads)
# for each concurrent participant. Only wCQ uses it; the other backends ignore it.
# The tid-less overloads are kept for callers outside the runtime and are
# rejected at compile time when wCQ is selected.
from std.sys import is_defined
from std.collections import Optional
from MoStream.MPMC_queue import MPMCQueue
from MoStream.MPMC_queue_rigtorp import RigtorpMPMCQueue
from MoStream.MPMC_queue_tsigas_zhang_indexed import TsigasZhangIndexedQueue
from MoStream.MPMC_queue_wcq_indexed import WCQIndexedQueue
from MoStream.SPSC_queue_fastflow import FastFlowSPSCQueue

comptime USE_RIGTORP = is_defined["MOSTREAM_RIGTORP"]()
comptime USE_TSIGAS = is_defined["MOSTREAM_TSIGAS"]()
comptime USE_WCQ = is_defined["MOSTREAM_WCQ"]()
comptime USE_SPSC = is_defined["MOSTREAM_SPSC"]()
comptime USE_PWC = is_defined["MOSTREAM_PWC"]()
comptime SELECTED_QUEUE_BACKENDS = Int(USE_RIGTORP) + Int(USE_TSIGAS) + Int(USE_WCQ) + Int(USE_SPSC) + Int(USE_PWC)
comptime COMMUNICATION_QUEUE_NAME = "pwc-spsc" if USE_PWC else "spsc" if USE_SPSC else ("rigtorp" if USE_RIGTORP else ("tsigas" if USE_TSIGAS else ("wcq" if USE_WCQ else "vyukov")))

from std.memory import Pointer
from std.memory.alloc import unsafe_alloc

struct CommunicationQueue[T: Copyable & Deinitable](Movable):
    var rigtorp: Pointer[RigtorpMPMCQueue[Self.T], MutUntrackedOrigin]
    var tsigas: Pointer[TsigasZhangIndexedQueue[Self.T], MutUntrackedOrigin]
    var wcq: Pointer[WCQIndexedQueue[Self.T], MutUntrackedOrigin]
    var vyukov: Pointer[MPMCQueue[Self.T], MutUntrackedOrigin]
    var spsc: Pointer[FastFlowSPSCQueue[Self.T], MutUntrackedOrigin]

    # size: useful capacity. num_threads: concurrent participants (producers +
    # consumers), each with its own tid; used only by wCQ.
    def __init__(out self, size: Int, num_threads: Int = 1) raises:
        comptime assert SELECTED_QUEUE_BACKENDS <= 1, "{MoStream} Assert: define only one of MOSTREAM_RIGTORP, MOSTREAM_TSIGAS, MOSTREAM_WCQ, MOSTREAM_SPSC and MOSTREAM_PWC!"
        self.rigtorp = Pointer[RigtorpMPMCQueue[Self.T], MutUntrackedOrigin].unsafe_dangling()
        self.tsigas = Pointer[TsigasZhangIndexedQueue[Self.T], MutUntrackedOrigin].unsafe_dangling()
        self.wcq = Pointer[WCQIndexedQueue[Self.T], MutUntrackedOrigin].unsafe_dangling()
        self.vyukov = Pointer[MPMCQueue[Self.T], MutUntrackedOrigin].unsafe_dangling()
        self.spsc = Pointer[FastFlowSPSCQueue[Self.T], MutUntrackedOrigin].unsafe_dangling()
        comptime if USE_SPSC:
            var queue = FastFlowSPSCQueue[Self.T](size)
            self.spsc = unsafe_alloc[FastFlowSPSCQueue[Self.T]](1)
            self.spsc.unsafe_write(queue^)
        elif USE_RIGTORP:
            var queue = RigtorpMPMCQueue[Self.T](size)
            self.rigtorp = unsafe_alloc[RigtorpMPMCQueue[Self.T]](1)
            self.rigtorp.unsafe_write(queue^)
        elif USE_TSIGAS:
            var queue = TsigasZhangIndexedQueue[Self.T](size)
            self.tsigas = unsafe_alloc[TsigasZhangIndexedQueue[Self.T]](1)
            self.tsigas.unsafe_write(queue^)
        elif USE_WCQ:
            var queue = WCQIndexedQueue[Self.T](size, num_threads)
            self.wcq = unsafe_alloc[WCQIndexedQueue[Self.T]](1)
            self.wcq.unsafe_write(queue^)
        else:
            var queue = MPMCQueue[Self.T](size)
            self.vyukov = unsafe_alloc[MPMCQueue[Self.T]](1)
            self.vyukov.unsafe_write(queue^)

    def __init__(out self, *, deinit move: Self):
        self.rigtorp = move.rigtorp
        self.tsigas = move.tsigas
        self.wcq = move.wcq
        self.vyukov = move.vyukov
        self.spsc = move.spsc

    def __deinit__(deinit self):
        comptime if USE_SPSC:
            self.spsc.unsafe_deinit_pointee()
            self.spsc.unsafe_free()
        elif USE_RIGTORP:
            self.rigtorp.unsafe_deinit_pointee()
            self.rigtorp.unsafe_free()
        elif USE_TSIGAS:
            self.tsigas.unsafe_deinit_pointee()
            self.tsigas.unsafe_free()
        elif USE_WCQ:
            self.wcq.unsafe_deinit_pointee()
            self.wcq.unsafe_free()
        else:
            self.vyukov.unsafe_deinit_pointee()
            self.vyukov.unsafe_free()

    def push(mut self, var item: Self.T, tid: Int):
        comptime if USE_SPSC:
            self.spsc[].push(item^)
        elif USE_RIGTORP:
            self.rigtorp[].push(item^)
        elif USE_TSIGAS:
            self.tsigas[].push(item^)
        elif USE_WCQ:
            self.wcq[].push(item^, tid)
        else:
            self.vyukov[].push(item^)

    def try_push(mut self, var item: Self.T, tid: Int) -> Optional[Self.T]:
        comptime if USE_SPSC:
            return self.spsc[].try_push(item^)
        elif USE_RIGTORP:
            return self.rigtorp[].try_push(item^)
        elif USE_TSIGAS:
            return self.tsigas[].try_push(item^)
        elif USE_WCQ:
            return self.wcq[].try_push(item^, tid)
        else:
            return self.vyukov[].try_push(item^)

    # pop bloccante del backend: Rigtorp prende un ticket con fetch_add e attende
    # il turno della propria cella; Vyukov ripete il proprio try_pop; la SPSC
    # attende che la propria cella sia piena; Tsigas–Zhang e wCQ attendono un
    # indice nel ring delle celle piene.
    # Usato dal Communicator con EOS espliciti (runtime standard).
    def pop(mut self, tid: Int) -> Self.T:
        comptime if USE_SPSC:
            return self.spsc[].pop()
        elif USE_RIGTORP:
            return self.rigtorp[].pop()
        elif USE_TSIGAS:
            return self.tsigas[].pop()
        elif USE_WCQ:
            return self.wcq[].pop(tid)
        else:
            return self.vyukov[].pop()

    def try_pop(mut self, tid: Int) -> Optional[Self.T]:
        comptime if USE_SPSC:
            return self.spsc[].try_pop()
        elif USE_RIGTORP:
            return self.rigtorp[].try_pop()
        elif USE_TSIGAS:
            return self.tsigas[].try_pop()
        elif USE_WCQ:
            return self.wcq[].try_pop(tid)
        else:
            return self.vyukov[].try_pop()

    # Overload senza tid, per il codice che non conosce l'identità del chiamante.
    def push(mut self, var item: Self.T):
        comptime assert not USE_WCQ, "{MoStream} Assert: with MOSTREAM_WCQ every queue operation needs the caller's tid!"
        self.push(item^, 0)

    def try_push(mut self, var item: Self.T) -> Optional[Self.T]:
        comptime assert not USE_WCQ, "{MoStream} Assert: with MOSTREAM_WCQ every queue operation needs the caller's tid!"
        return self.try_push(item^, 0)

    def pop(mut self) -> Self.T:
        comptime assert not USE_WCQ, "{MoStream} Assert: with MOSTREAM_WCQ every queue operation needs the caller's tid!"
        return self.pop(0)

    def try_pop(mut self) -> Optional[Self.T]:
        comptime assert not USE_WCQ, "{MoStream} Assert: with MOSTREAM_WCQ every queue operation needs the caller's tid!"
        return self.try_pop(0)
