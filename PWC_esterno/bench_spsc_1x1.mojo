# Micro-benchmark 1x1: costo per messaggio di una coda SPSC, per capire da dove vengono i ~60 ns
# per messaggio di PWCChannel con un produttore e un consumatore (bench_pwc, 1x1, W=0).
#
# Compilazione (dalla radice del repository):
#   mojo build -O3 -I . -I PWC_esterno PWC_esterno/bench_spsc_1x1.mojo -o /tmp/bench_spsc
# Uso:
#   /tmp/bench_spsc <variante> M capacita
#     M         messaggi (Int 0, 1, ..., M-1)
#     capacita  posizioni della coda
# Stampa una riga CSV:
#   kind,capacity,messages,elapsed_ms,mmsg_s,ns_per_msg,ok
#
# Varianti, ognuna cambia una cosa rispetto alla precedente:
#   pwc       PWCChannel 1x1: push_to (con controllo degli indici) + try_pop sulla coda (0, 0).
#             È esattamente il caso 1x1 di bench_pwc.
#   ff        FastFlowSPSCQueue senza PWCChannel: push + try_pop. Differenza con pwc = costo
#             dello strato PWCChannel (controllo degli indici, indirezione).
#   ff_pop    FastFlowSPSCQueue con pop bloccante al posto di try_pop. Differenza con ff = costo
#             dell'Optional restituito da try_pop e del ciclo di polling del consumatore.
#   ffu       RawSPSCQueue (spsc_queue_raw.mojo): come ff_pop ma senza Optional nello slot, ancora
#             generica su T (flag in un array, dati non inizializzati in un altro). Differenza con
#             ff_pop = costo dell'Optional nello slot.
#   ff8       coda alla FastFlow con slot da 8 byte: lo slot contiene valore+1 e 0 vuol dire
#             vuoto (come il NULL di FastFlow), senza flag separato né Optional. Differenza con
#             ffu = costo di tenere flag e dato in due righe di cache diverse (flag + Optional, circa 2-3 slot per riga di cache
#             invece di 8; in ffu flag e dato sono separati).
#   lamport   coda con indici di testa e coda su righe di cache separate e copie locali
#             dell'indice dell'altro lato (schema di Lamport con cache degli indici, come la coda
#             SPSC di Rigtorp). Gli slot sono Int semplici: produttore e consumatore si toccano solo
#             quando la copia locale dice che la coda è piena o vuota.
# ff8 e lamport sono solo per Int e servono a misurare, non a essere usate in MoStream.
#
# Il tempo va da una barriera iniziale (l'ultimo dei due thread pronti dà il via) a quando il
# consumatore ha ricevuto l'ultimo messaggio. ok = 1 se il consumatore ha ricevuto 0, 1, ..., M-1
# in quest'ordine.
from std.atomic import Atomic, Ordering
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from std.runtime._asyncrt import TaskGroup
from std.runtime import parallelism_level
from std.sys import argv
from std.time import perf_counter_ns
from MoStream.SPSC_queue_fastflow import FastFlowSPSCQueue
from pwc_channel import PWCChannel
from spsc_queue_raw import RawSPSCQueue

comptime KIND_PWC = 0
comptime KIND_FF = 1
comptime KIND_FF_POP = 2
comptime KIND_FF8 = 3
comptime KIND_LAMPORT = 4
comptime KIND_FFU = 5

# Passo fra dati scritti da thread diversi: 128 byte = 16 Int (due righe di cache, per
# evitare anche il prefetch della riga adiacente).
comptime LINE = 16

# Stato condiviso: [0] thread pronti, [1] via, [2] istante di partenza, [3] istante di fine,
# [4] errori di ordine (0 = ok). Ogni campo su una riga propria.
comptime Shared = Pointer[Atomic[Int64], MutUntrackedOrigin]

@always_inline
def now() -> Int64:
    return Int64(Int(perf_counter_ns()))

@always_inline
def field(sh: Shared, i: Int) -> Shared:
    return sh.unsafe_offset(i * LINE)

def barrier(sh: Shared):
    var arrived = field(sh, 0)[].fetch_add(1) + 1
    if arrived == 2:
        field(sh, 2)[].store(now())
        field(sh, 1)[].store[ordering=Ordering.RELEASE](1)
    while field(sh, 1)[].load[ordering=Ordering.ACQUIRE]() == 0:
        pass

def consumer_done(sh: Shared, errors: Int):
    field(sh, 3)[].store(now())
    field(sh, 4)[].store(Int64(errors))

# ---------------------------------------------------------------- ff8: slot da 8 byte

struct FF8Queue(Movable):
    comptime Slots = Pointer[Atomic[Int64], MutUntrackedOrigin]
    comptime Ints = Pointer[Int, MutUntrackedOrigin]
    var slots: Self.Slots
    # [0] indice del produttore, [LINE] indice del consumatore: ognuno scritto da un solo thread.
    var index: Self.Ints
    var capacity: Int

    def __init__(out self, capacity: Int) raises:
        if capacity < 1:
            raise Error("FF8Queue: capacity deve essere almeno 1")
        self.capacity = capacity
        self.slots = unsafe_alloc[Atomic[Int64]](capacity)
        for i in range(capacity):
            self.slots.unsafe_offset(i).unsafe_write(Atomic[Int64](0))
        self.index = unsafe_alloc[Int](2 * LINE)
        for i in range(2 * LINE):
            self.index.unsafe_offset(i).unsafe_write(0)

    def __init__(out self, *, deinit move: Self):
        self.slots = move.slots
        self.index = move.index
        self.capacity = move.capacity

    def __deinit__(deinit self):
        for i in range(self.capacity):
            self.slots.unsafe_offset(i).unsafe_deinit_pointee()
        self.slots.unsafe_free()
        self.index.unsafe_free()

    @always_inline
    def push(self, value: Int):
        var i = self.index[]
        var cell = self.slots.unsafe_offset(i)
        while cell[].load[ordering=Ordering.ACQUIRE]() != 0:
            pass
        cell[].store[ordering=Ordering.RELEASE](Int64(value + 1))
        self.index[] = 0 if i + 1 >= self.capacity else i + 1

    @always_inline
    def pop(self) -> Int:
        var p = self.index.unsafe_offset(LINE)
        var i = p[]
        var cell = self.slots.unsafe_offset(i)
        var v = cell[].load[ordering=Ordering.ACQUIRE]()
        while v == 0:
            v = cell[].load[ordering=Ordering.ACQUIRE]()
        cell[].store[ordering=Ordering.RELEASE](0)
        p[] = 0 if i + 1 >= self.capacity else i + 1
        return Int(v) - 1

# ---------------------------------------------------------------- lamport: indici con cache

struct LamportQueue(Movable):
    comptime Slots = Pointer[Int, MutUntrackedOrigin]
    comptime Indices = Pointer[Atomic[Int64], MutUntrackedOrigin]
    var slots: Self.Slots
    # [0] tail (scritto dal produttore), [LINE] head (scritto dal consumatore).
    var shared: Self.Indices
    # Stato privato: [0] tail locale e [1] copia di head del produttore;
    # [LINE] head locale e [LINE+1] copia di tail del consumatore.
    var local: Self.Slots
    var size: Int  # capacity + 1: una posizione resta sempre vuota

    def __init__(out self, capacity: Int) raises:
        if capacity < 1:
            raise Error("LamportQueue: capacity deve essere almeno 1")
        self.size = capacity + 1
        self.slots = unsafe_alloc[Int](self.size)
        for i in range(self.size):
            self.slots.unsafe_offset(i).unsafe_write(0)
        self.shared = unsafe_alloc[Atomic[Int64]](2 * LINE)
        for i in range(2 * LINE):
            self.shared.unsafe_offset(i).unsafe_write(Atomic[Int64](0))
        self.local = unsafe_alloc[Int](2 * LINE)
        for i in range(2 * LINE):
            self.local.unsafe_offset(i).unsafe_write(0)

    def __init__(out self, *, deinit move: Self):
        self.slots = move.slots
        self.shared = move.shared
        self.local = move.local
        self.size = move.size

    def __deinit__(deinit self):
        self.slots.unsafe_free()
        for i in range(2 * LINE):
            self.shared.unsafe_offset(i).unsafe_deinit_pointee()
        self.shared.unsafe_free()
        self.local.unsafe_free()

    @always_inline
    def push(self, value: Int):
        var tail = self.local[]
        var next = 0 if tail + 1 >= self.size else tail + 1
        var cached_head = self.local.unsafe_offset(1)
        if next == cached_head[]:
            var head = self.shared.unsafe_offset(LINE)
            cached_head[] = Int(head[].load[ordering=Ordering.ACQUIRE]())
            while next == cached_head[]:
                cached_head[] = Int(head[].load[ordering=Ordering.ACQUIRE]())
        self.slots.unsafe_offset(tail)[] = value
        self.shared[].store[ordering=Ordering.RELEASE](Int64(next))
        self.local[] = next

    @always_inline
    def pop(self) -> Int:
        var own = self.local.unsafe_offset(LINE)
        var head = own[]
        var cached_tail = self.local.unsafe_offset(LINE + 1)
        if head == cached_tail[]:
            cached_tail[] = Int(self.shared[].load[ordering=Ordering.ACQUIRE]())
            while head == cached_tail[]:
                cached_tail[] = Int(self.shared[].load[ordering=Ordering.ACQUIRE]())
        var value = self.slots.unsafe_offset(head)[]
        var next = 0 if head + 1 >= self.size else head + 1
        self.shared.unsafe_offset(LINE)[].store[ordering=Ordering.RELEASE](Int64(next))
        own[] = next
        return value

# ---------------------------------------------------------------- produttori e consumatori

async def pwc_producer(ch: Pointer[PWCChannel[Int], MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    for k in range(m):
        ch[].push_to(k, 0, 0)

async def pwc_consumer(ch: Pointer[PWCChannel[Int], MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    var errors = 0
    var k = 0
    while k < m:
        var maybe = ch[].queue(0, 0)[].try_pop()
        if maybe:
            if maybe.take() != k:
                errors += 1
            k += 1
    consumer_done(sh, errors)

async def ff_producer(q: Pointer[FastFlowSPSCQueue[Int], MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    for k in range(m):
        q[].push(k)

async def ff_consumer[BLOCKING: Bool](q: Pointer[FastFlowSPSCQueue[Int], MutUntrackedOrigin],
                                      sh: Shared, m: Int):
    barrier(sh)
    var errors = 0
    comptime if BLOCKING:
        for k in range(m):
            if q[].pop() != k:
                errors += 1
    else:
        var k = 0
        while k < m:
            var maybe = q[].try_pop()
            if maybe:
                if maybe.take() != k:
                    errors += 1
                k += 1
    consumer_done(sh, errors)

async def ffu_producer(q: Pointer[RawSPSCQueue[Int], MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    for k in range(m):
        q[].push(k)

async def ffu_consumer(q: Pointer[RawSPSCQueue[Int], MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    var errors = 0
    for k in range(m):
        if q[].pop() != k:
            errors += 1
    consumer_done(sh, errors)

async def ff8_producer(q: Pointer[FF8Queue, MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    for k in range(m):
        q[].push(k)

async def ff8_consumer(q: Pointer[FF8Queue, MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    var errors = 0
    for k in range(m):
        if q[].pop() != k:
            errors += 1
    consumer_done(sh, errors)

async def lamport_producer(q: Pointer[LamportQueue, MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    for k in range(m):
        q[].push(k)

async def lamport_consumer(q: Pointer[LamportQueue, MutUntrackedOrigin], sh: Shared, m: Int):
    barrier(sh)
    var errors = 0
    for k in range(m):
        if q[].pop() != k:
            errors += 1
    consumer_done(sh, errors)

# ----------------------------------------------------------------

def run[K: Int](m: Int, capacity: Int) raises -> Tuple[Int64, Int64]:
    var sh = unsafe_alloc[Atomic[Int64]](5 * LINE)
    for i in range(5 * LINE):
        sh.unsafe_offset(i).unsafe_write(Atomic[Int64](0))
    var tasks = TaskGroup()
    comptime if K == KIND_PWC:
        var ch = unsafe_alloc[PWCChannel[Int]](1)
        ch.unsafe_write(PWCChannel[Int](1, 1, capacity))
        tasks.create_task(pwc_consumer(ch, sh, m))
        tasks.create_task(pwc_producer(ch, sh, m))
        tasks.wait()
        ch.unsafe_deinit_pointee()
        ch.unsafe_free()
    elif K == KIND_FF or K == KIND_FF_POP:
        var q = unsafe_alloc[FastFlowSPSCQueue[Int]](1)
        q.unsafe_write(FastFlowSPSCQueue[Int](capacity))
        tasks.create_task(ff_consumer[K == KIND_FF_POP](q, sh, m))
        tasks.create_task(ff_producer(q, sh, m))
        tasks.wait()
        q.unsafe_deinit_pointee()
        q.unsafe_free()
    elif K == KIND_FFU:
        var q = unsafe_alloc[RawSPSCQueue[Int]](1)
        q.unsafe_write(RawSPSCQueue[Int](capacity))
        tasks.create_task(ffu_consumer(q, sh, m))
        tasks.create_task(ffu_producer(q, sh, m))
        tasks.wait()
        q.unsafe_deinit_pointee()
        q.unsafe_free()
    elif K == KIND_FF8:
        var q = unsafe_alloc[FF8Queue](1)
        q.unsafe_write(FF8Queue(capacity))
        tasks.create_task(ff8_consumer(q, sh, m))
        tasks.create_task(ff8_producer(q, sh, m))
        tasks.wait()
        q.unsafe_deinit_pointee()
        q.unsafe_free()
    else:
        var q = unsafe_alloc[LamportQueue](1)
        q.unsafe_write(LamportQueue(capacity))
        tasks.create_task(lamport_consumer(q, sh, m))
        tasks.create_task(lamport_producer(q, sh, m))
        tasks.wait()
        q.unsafe_deinit_pointee()
        q.unsafe_free()
    var elapsed = field(sh, 3)[].load() - field(sh, 2)[].load()
    var errors = field(sh, 4)[].load()
    for i in range(5 * LINE):
        sh.unsafe_offset(i).unsafe_deinit_pointee()
    sh.unsafe_free()
    return (elapsed, errors)

def main() raises:
    var args = argv()
    if len(args) != 4:
        print("Uso: bench_spsc <pwc|ff|ff_pop|ffu|ff8|lamport> M capacita")
        return
    var kind = String(args[1])
    var m = Int(args[2])
    var capacity = Int(args[3])
    if m < 1:
        raise Error("M deve essere almeno 1")
    if parallelism_level() < 2:
        raise Error("Servono almeno 2 worker Mojo, disponibili " + String(parallelism_level()))
    var result: Tuple[Int64, Int64]
    if kind == "pwc":
        result = run[KIND_PWC](m, capacity)
    elif kind == "ff":
        result = run[KIND_FF](m, capacity)
    elif kind == "ff_pop":
        result = run[KIND_FF_POP](m, capacity)
    elif kind == "ffu":
        result = run[KIND_FFU](m, capacity)
    elif kind == "ff8":
        result = run[KIND_FF8](m, capacity)
    elif kind == "lamport":
        result = run[KIND_LAMPORT](m, capacity)
    else:
        raise Error("variante sconosciuta: " + kind + " (pwc | ff | ff_pop | ffu | ff8 | lamport)")
    var ns = Float64(Int(result[0]))
    print(kind + "," + String(capacity) + "," + String(m) + "," + String(ns / 1e6) + ","
          + String(Float64(m) / ns * 1e3) + "," + String(ns / Float64(m)) + ","
          + ("1" if result[1] == 0 else "0"))
