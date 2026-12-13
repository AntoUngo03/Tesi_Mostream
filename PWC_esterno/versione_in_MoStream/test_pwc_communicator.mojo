# Test del Communicator PW-c (N x M code SPSC FastFlow) con push_to/try_push_to.
# Va compilato con -D MOSTREAM_PWC=1:
#
#   mojo build -I . -D MOSTREAM_PWC=1 Tests/test_pwc_communicator.mojo -o /tmp/pwc
#   /tmp/pwc seq
#   /tmp/pwc conc P C K capacita blocking|try explicit|implicit
#   /tmp/pwc pipe K grado capacita
#
# Test concorrente: P produttori inviano K messaggi ciascuno, metà instradati con
# push_to/try_push_to verso un consumatore scelto in modo deterministico e metà con
# push/try_push (round-robin). Ogni consumatore verifica che:
#   - ogni messaggio instradato arrivi proprio a lui;
#   - per ogni produttore i numeri di sequenza crescano (FIFO di ogni coda);
# alla fine ogni messaggio deve essere arrivato esattamente una volta e il
# Communicator viene distrutto dall'ultimo consumatore con check_isDestroyable(),
# come nel runtime.
from std.atomic import Atomic, Ordering
from std.collections import Optional
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from std.runtime._asyncrt import TaskGroup
from std.runtime import parallelism_level
from std.sys import argv
from std.testing import assert_equal, assert_true
from MoStream.communicator import Communicator, MessageWrapper
from MoStream.communication_queue import USE_PWC
from MoStream import Pipeline, StageKind, StageTrait, Emitter, seq, parallel

comptime CounterArray = Pointer[Atomic[Int64], MutUntrackedOrigin]

def new_counters(n: Int) -> CounterArray:
    var p = unsafe_alloc[Atomic[Int64]](max(1, n))
    for i in range(n):
        p.unsafe_offset(i).unsafe_write(Atomic[Int64](0))
    return p

def free_counters(p: CounterArray, n: Int):
    for i in range(n):
        p.unsafe_offset(i).unsafe_deinit_pointee()
    p.unsafe_free()

# Il messaggio k (0 <= k < K) del produttore p vale p*K + k. I messaggi con k
# dispari sono instradati al consumatore (p + k) mod C.
@always_inline
def routed(k: Int) -> Bool:
    return k % 2 == 1

@always_inline
def destination(p: Int, k: Int, consumers: Int) -> Int:
    return (p + k) % consumers

# ---------------------------------------------------------------- sequenziale

# Dato di un messaggio estratto (il messaggio deve esserci e non essere un EOS).
def payload(var m: Optional[MessageWrapper[Int]]) raises -> Int:
    assert_true(m.__bool__())
    var msg = m.take()
    assert_true(not msg.eos)
    return msg.data.take()

# Vero se il messaggio estratto c'è ed è un EOS.
def is_eos(var m: Optional[MessageWrapper[Int]]) -> Bool:
    if not m:
        return False
    return m.take().eos

def check_sequential() raises:
    # Tre produttori, due consumatori, code da 2 posizioni.
    var comm = Communicator[Int, True](pN=3, cN=2, queue_size=2)
    # try_push_to riempie esattamente la coda (0, 1) e poi rifiuta.
    assert_true(not comm.try_push_to(MessageWrapper[Int](10, False), 0, 1))
    assert_true(not comm.try_push_to(MessageWrapper[Int](11, False), 0, 1))
    var rejected = comm.try_push_to(MessageWrapper[Int](12, False), 0, 1)
    assert_equal(payload(rejected^), 12)
    # Il consumatore 0 non vede nulla; il consumatore 1 li riceve in ordine.
    assert_true(not comm.try_pop(0))
    assert_equal(payload(comm.try_pop(1)), 10)
    assert_equal(payload(comm.try_pop(1)), 11)
    assert_true(not comm.try_pop(1))
    # try_push del produttore 1 (round-robin): 2 consumatori x 2 posizioni = 4 messaggi
    # accettati, il quinto è rifiutato.
    for v in range(4):
        assert_true(not comm.try_push(MessageWrapper[Int](100 + v, False), 1))
    var full = comm.try_push(MessageWrapper[Int](104, False), 1)
    assert_true(full.__bool__())
    _ = full^
    # Il round-robin alterna i consumatori: ciascuno ne ha 2.
    var got0 = 0
    var got1 = 0
    while comm.try_pop(0):
        got0 += 1
    while comm.try_pop(1):
        got1 += 1
    assert_equal(got0, 2)
    assert_equal(got1, 2)
    # Fine stream: ogni produttore chiude le proprie code; l'EOS arriva solo dopo
    # quelli di tutti e tre, e i dati inviati prima dell'EOS arrivano prima.
    comm.push_to(MessageWrapper[Int](7, False), 2, 0)
    comm.producer_finished(0)
    comm.producer_finished(1)
    assert_true(not comm.is_closed())
    var first = comm.pop(0)
    assert_true(not first.eos)
    assert_equal(first.data.take(), 7)
    assert_true(not comm.try_pop(0))   # mancano ancora gli EOS del produttore 2
    comm.producer_finished(2)
    assert_true(comm.is_closed())
    assert_true(comm.pop(0).eos)
    assert_true(comm.pop(1).eos)
    # Dopo l'ultimo EOS il consumatore continua a ricevere EOS.
    assert_true(is_eos(comm.try_pop(0)))
    # Distruzione con messaggi ancora in coda (String): nessun errore.
    var leftover = Communicator[String, True](pN=2, cN=2, queue_size=4)
    leftover.push_to(MessageWrapper[String](String("a"), False), 0, 0)
    leftover.push_to(MessageWrapper[String](String("b"), False), 1, 1)
    _ = leftover^
    # Nessun produttore: entrambi i protocolli danno subito l'EOS.
    var none_explicit = Communicator[Int, True](pN=0, cN=3, queue_size=1)
    for c in range(3):
        assert_true(none_explicit.pop(c).eos)
    var none_implicit = Communicator[Int, False](pN=0, cN=2, queue_size=1)
    assert_true(is_eos(none_implicit.try_pop(1)))
    # Protocollo implicito: niente EOS in coda, closed + doppio controllo.
    var implicit = Communicator[Int, False](pN=2, cN=1, queue_size=4)
    implicit.push(MessageWrapper[Int](1, False), 0)
    implicit.push_to(MessageWrapper[Int](2, False), 1, 0)
    implicit.producer_finished(0)
    implicit.producer_finished(1)
    var total = 0
    var m = implicit.try_pop(0)
    while not m.value().eos:
        total += payload(m^)
        m = implicit.try_pop(0)
    assert_equal(total, 3)
    print("PASS sequenziale")

# ---------------------------------------------------------------- concorrente

async def producer[E: Bool](comm: Pointer[Communicator[Int, E], MutUntrackedOrigin],
                            p: Int, messages: Int, consumers: Int, nonblocking: Bool):
    for k in range(messages):
        var msg = MessageWrapper[Int](p * messages + k, False)
        if routed(k):
            var dest = destination(p, k, consumers)
            if nonblocking:
                var pending = comm[].try_push_to(msg^, p, dest)
                while pending:
                    pending = comm[].try_push_to(pending.take(), p, dest)
            else:
                comm[].push_to(msg^, p, dest)
        else:
            if nonblocking:
                var pending = comm[].try_push(msg^, p)
                while pending:
                    pending = comm[].try_push(pending.take(), p)
            else:
                comm[].push(msg^, p)
    comm[].producer_finished(p)

async def consumer[E: Bool](comm: Pointer[Communicator[Int, E], MutUntrackedOrigin],
                            c: Int, producers: Int, messages: Int, consumers: Int,
                            nonblocking: Bool, seen: CounterArray, errors: CounterArray):
    # Ultimo numero di sequenza ricevuto da ciascun produttore (-1 = nessuno).
    var last = List[Int](length=max(1, producers), fill=-1)
    while True:
        var msg: MessageWrapper[Int]
        comptime if E:
            if nonblocking:
                var maybe = comm[].try_pop(c)
                while not maybe:
                    maybe = comm[].try_pop(c)
                msg = maybe.take()
            else:
                msg = comm[].pop(c)
        else:
            var maybe = comm[].try_pop(c)
            while not maybe:
                maybe = comm[].try_pop(c)
            msg = maybe.take()
        if msg.eos:
            break
        var value = msg.data.take()
        var p = value // messages
        var k = value % messages
        if routed(k) and destination(p, k, consumers) != c:
            _ = errors[].fetch_add(1)           # instradato al consumatore sbagliato
        if k <= last[p]:
            _ = errors[].fetch_add(1)           # FIFO violata sulla coda (p, c)
        last[p] = k
        _ = seen.unsafe_offset(value)[].fetch_add(1)
    # Distruzione come nel runtime: l'ultimo consumatore libera il Communicator.
    if comm[].check_isDestroyable():
        comm.unsafe_deinit_pointee()
        comm.unsafe_free()

def run_concurrent[E: Bool](producers: Int, consumers: Int, messages: Int,
                            capacity: Int, nonblocking: Bool) raises:
    if parallelism_level() < producers + consumers:
        raise Error("Servono almeno " + String(producers + consumers) + " worker Mojo")
    var total = producers * messages
    var seen = new_counters(total)
    var errors = new_counters(1)
    var comm = unsafe_alloc[Communicator[Int, E]](1)
    comm.unsafe_write(Communicator[Int, E](pN=producers, cN=consumers, queue_size=capacity))
    var tasks = TaskGroup()
    for c in range(consumers):
        tasks.create_task(consumer[E](comm, c, producers, messages, consumers, nonblocking, seen, errors))
    for p in range(producers):
        tasks.create_task(producer[E](comm, p, messages, consumers, nonblocking))
    tasks.wait()
    var bad = errors[].load()
    var wrong_count = 0
    for i in range(total):
        if seen.unsafe_offset(i)[].load() != 1:
            wrong_count += 1
    free_counters(seen, total)
    free_counters(errors, 1)
    assert_equal(bad, Int64(0))
    assert_equal(wrong_count, 0)
    print("PASS concorrente", producers, "x", consumers, "K", messages, "capacità", capacity,
          "try_*" if nonblocking else "bloccante", "EOS espliciti" if E else "EOS impliciti")

# ---------------------------------------------------------------- pipeline

# Sorgente: interi 0..K-1.
struct KeySource(StageTrait):
    comptime kind = StageKind.SOURCE
    comptime InType = Int
    comptime OutType = Int
    comptime name = "KeySource"
    var next: Int
    var messages: Int

    def __init__(out self, messages: Int):
        self.next = 0
        self.messages = messages

    def next_element(mut self) -> Optional[Int]:
        if self.next == self.messages:
            return None
        var result = self.next
        self.next += 1
        return result

# Router (TRANSFORM_MANY): invia ogni valore alla replica successiva scelta dalla
# chiave value mod 7, più una copia con emit() (round-robin) marcata negativa.
@fieldwise_init
struct KeyRouter(StageTrait):
    comptime kind = StageKind.TRANSFORM_MANY
    comptime InType = Int
    comptime OutType = Int
    comptime name = "KeyRouter"

    def compute_many(mut self, var input: Int, mut e: Emitter[Int]):
        e.emit_to(input, (input % 7) % e.destinations())
        e.emit(-1 - input)

# Sink parallelo: verifica l'affinità chiave -> replica. Ogni copia dello stadio
# prende un identificativo al primo messaggio; owner[chiave] registra la prima
# replica che riceve la chiave, e ogni messaggio instradato deve arrivare lì.
struct KeySink(StageTrait):
    comptime kind = StageKind.SINK
    comptime InType = Int
    comptime OutType = Int
    comptime name = "KeySink"
    var owner: CounterArray      # 7 posizioni, 0 = nessuna replica ancora
    var ids: CounterArray        # contatore per assegnare gli identificativi
    var counts: CounterArray     # [0] instradati, [1] round-robin, [2] errori
    var me: Int

    def __init__(out self, owner: CounterArray, ids: CounterArray, counts: CounterArray):
        self.owner = owner
        self.ids = ids
        self.counts = counts
        self.me = 0

    def consume_element(mut self, var input: Int):
        if self.me == 0:
            self.me = Int(self.ids[].fetch_add(1)) + 1
        if input < 0:
            _ = self.counts.unsafe_offset(1)[].fetch_add(1)
            return
        _ = self.counts[].fetch_add(1)
        var key = input % 7
        var expected = Int64(0)
        if not self.owner.unsafe_offset(key)[].compare_exchange(expected, Int64(self.me)):
            if expected != Int64(self.me):
                _ = self.counts.unsafe_offset(2)[].fetch_add(1)

def run_pipeline(messages: Int, degree: Int, capacity: Int) raises:
    var owner = new_counters(7)
    var ids = new_counters(1)
    var counts = new_counters(3)
    var pipeline = Pipeline((seq(KeySource(messages)),
                             parallel(KeyRouter(), degree),
                             parallel(KeySink(owner, ids, counts), degree)))
    pipeline.setQueueSize(capacity)
    pipeline.run()
    var routed_count = counts[].load()
    var rr_count = counts.unsafe_offset(1)[].load()
    var bad = counts.unsafe_offset(2)[].load()
    # Le chiavi distinte devono essere ripartite su min(7, grado) repliche diverse.
    var owners = List[Int64]()
    for key in range(min(7, messages)):
        var o = owner.unsafe_offset(key)[].load()
        if not o in owners:
            owners.append(o)
    free_counters(owner, 7)
    free_counters(ids, 1)
    free_counters(counts, 3)
    assert_equal(routed_count, Int64(messages))
    assert_equal(rr_count, Int64(messages))
    assert_equal(bad, Int64(0))
    assert_equal(len(owners), min(min(7, messages), degree))
    print("PASS pipeline K", messages, "grado", degree, "capacità", capacity)

def main() raises:
    comptime assert USE_PWC, "compile with -D MOSTREAM_PWC=1"
    var args = argv()
    if len(args) < 2:
        raise Error("uso: seq | conc P C K capacita blocking|try explicit|implicit | pipe K grado capacita")
    var mode = String(args[1])
    if mode == "seq":
        check_sequential()
    elif mode == "conc":
        var producers = Int(String(args[2]))
        var consumers = Int(String(args[3]))
        var messages = Int(String(args[4]))
        var capacity = Int(String(args[5]))
        var nonblocking = String(args[6]) == "try"
        if String(args[7]) == "explicit":
            run_concurrent[True](producers, consumers, messages, capacity, nonblocking)
        else:
            run_concurrent[False](producers, consumers, messages, capacity, nonblocking)
    elif mode == "pipe":
        run_pipeline(Int(String(args[2])), Int(String(args[3])), Int(String(args[4])))
    else:
        raise Error("modalità sconosciuta: " + mode)
