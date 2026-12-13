# Test di push_to / try_push_to di PWCChannel (pwc_channel.mojo), fuori da MoStream.
#
# Compilazione ed esecuzione (dalla radice del repository):
#   mojo build -O3 -I . -I PWC_esterno PWC_esterno/test_pwc_push.mojo -o /tmp/pwc_push
#   /tmp/pwc_push                               tutti i test (sequenziali + una serie concorrente)
#   /tmp/pwc_push conc P C K capacita modo      un test concorrente; modo = blocking | try | mixed
#
# Test sequenziali: FIFO di una coda, try_push_to su coda piena (l'elemento torna
# indietro intatto), isolamento fra le code, coda piena che non blocca le altre.
#
# Test concorrente: P produttori inviano K messaggi ciascuno. Il messaggio k del
# produttore p vale p*K + k ed è destinato al consumatore (p + k) mod C, con push_to
# (blocking), try_push_to ripetuto finché entra (try) o alternando i due (mixed).
# Ogni consumatore sa quanti messaggi deve ricevere e legge a turno le sue P code;
# verifica che ogni messaggio sia destinato proprio a lui e che, per ogni produttore,
# i numeri di sequenza crescano (FIFO della coda). Alla fine ogni messaggio deve
# essere arrivato esattamente una volta.
from std.atomic import Atomic, Ordering
from std.collections import Optional
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from std.runtime._asyncrt import TaskGroup
from std.runtime import parallelism_level
from std.sys import argv
from std.testing import assert_equal, assert_true
from pwc_channel import PWCChannel

comptime CounterArray = Pointer[Atomic[Int64], MutUntrackedOrigin]
comptime ChannelPointer = Pointer[PWCChannel[Int], MutUntrackedOrigin]

def new_counters(n: Int) -> CounterArray:
    var p = unsafe_alloc[Atomic[Int64]](max(1, n))
    for i in range(n):
        p.unsafe_offset(i).unsafe_write(Atomic[Int64](0))
    return p

def free_counters(p: CounterArray, n: Int):
    for i in range(n):
        p.unsafe_offset(i).unsafe_deinit_pointee()
    p.unsafe_free()

@always_inline
def destination(p: Int, k: Int, consumers: Int) -> Int:
    return (p + k) % consumers

# Estrae dalla coda (p, c) un elemento che deve esserci.
def take(ch: PWCChannel[Int], p: Int, c: Int) raises -> Int:
    var m = ch.queue(p, c)[].try_pop()
    assert_true(m.__bool__())
    return m.take()

def is_empty(ch: PWCChannel[Int], p: Int, c: Int) -> Bool:
    return not ch.queue(p, c)[].try_pop()

# ---------------------------------------------------------------- sequenziali

def test_fifo() raises:
    var ch = PWCChannel[Int](1, 1, 8)
    for i in range(8):
        ch.push_to(i, 0, 0)
    for i in range(8):
        assert_equal(take(ch, 0, 0), i)
    assert_true(is_empty(ch, 0, 0))
    print("PASS fifo")

def test_try_push_to_full() raises:
    var ch = PWCChannel[Int](2, 3, 2)
    assert_true(not ch.try_push_to(10, 0, 1))
    assert_true(not ch.try_push_to(11, 0, 1))
    # Coda (0, 1) piena: l'elemento torna indietro intatto.
    var rejected = ch.try_push_to(12, 0, 1)
    assert_true(rejected.__bool__())
    assert_equal(rejected.take(), 12)
    # La coda piena non blocca le altre code dello stesso produttore né quelle degli altri.
    assert_true(not ch.try_push_to(20, 0, 2))
    assert_true(not ch.try_push_to(30, 1, 1))
    assert_equal(take(ch, 0, 1), 10)
    assert_equal(take(ch, 0, 1), 11)
    assert_true(is_empty(ch, 0, 1))
    assert_equal(take(ch, 0, 2), 20)
    assert_equal(take(ch, 1, 1), 30)
    # Liberata una posizione, try_push_to torna a riuscire.
    assert_true(not ch.try_push_to(13, 0, 1))
    assert_equal(take(ch, 0, 1), 13)
    print("PASS try_push_to su coda piena")

def test_isolation() raises:
    comptime P = 3
    comptime C = 4
    var ch = PWCChannel[Int](P, C, 4)
    for p in range(P):
        for c in range(C):
            ch.push_to(100 * p + c, p, c)
            ch.push_to(100 * p + c + 50, p, c)
    for p in range(P):
        for c in range(C):
            assert_equal(take(ch, p, c), 100 * p + c)
            assert_equal(take(ch, p, c), 100 * p + c + 50)
            assert_true(is_empty(ch, p, c))
    print("PASS isolamento fra le code", P, "x", C)

def test_leftover() raises:
    # Elementi non letti: li distrugge il distruttore del canale (con String si
    # vedrebbe un errore di memoria se non lo facesse).
    var ch = PWCChannel[String](2, 2, 4)
    ch.push_to(String("a"), 0, 0)
    ch.push_to(String("b"), 1, 1)
    _ = ch.try_push_to(String("c"), 1, 0)
    print("PASS distruzione con elementi rimasti")

# ---------------------------------------------------------------- concorrente

comptime BLOCKING = 0
comptime TRY = 1
comptime MIXED = 2

async def producer(ch: ChannelPointer, p: Int, messages: Int, consumers: Int, mode: Int):
    for k in range(messages):
        var dest = destination(p, k, consumers)
        var value = p * messages + k
        if mode == BLOCKING or (mode == MIXED and k % 2 == 0):
            ch[].push_to(value, p, dest)
        else:
            var pending = ch[].try_push_to(value, p, dest)
            while pending:
                pending = ch[].try_push_to(pending.take(), p, dest)

async def consumer(ch: ChannelPointer, c: Int, producers: Int, messages: Int, consumers: Int,
                   seen: CounterArray, errors: CounterArray):
    # Quanti messaggi sono destinati a questo consumatore.
    var expected = 0
    for p in range(producers):
        for k in range(messages):
            if destination(p, k, consumers) == c:
                expected += 1
    # Ultimo numero di sequenza ricevuto da ciascun produttore (-1 = nessuno).
    var last = List[Int](length=producers, fill=-1)
    var received = 0
    var p = 0
    while received < expected:
        var maybe = ch[].queue(p, c)[].try_pop()
        p = 0 if p + 1 >= producers else p + 1
        if not maybe:
            continue
        var value = maybe.take()
        var src = value // messages
        var k = value % messages
        if destination(src, k, consumers) != c:
            _ = errors[].fetch_add(1)      # arrivato al consumatore sbagliato
        if k <= last[src]:
            _ = errors[].fetch_add(1)      # FIFO violata sulla coda (src, c)
        last[src] = k
        _ = seen.unsafe_offset(value)[].fetch_add(1)
        received += 1

def run_concurrent(producers: Int, consumers: Int, messages: Int, capacity: Int, mode: Int) raises:
    if parallelism_level() < producers + consumers:
        raise Error("Servono almeno " + String(producers + consumers) + " worker Mojo, disponibili "
                    + String(parallelism_level()))
    var total = producers * messages
    var seen = new_counters(total)
    var errors = new_counters(1)
    var ch = unsafe_alloc[PWCChannel[Int]](1)
    ch.unsafe_write(PWCChannel[Int](producers, consumers, capacity))
    var tasks = TaskGroup()
    for c in range(consumers):
        tasks.create_task(consumer(ch, c, producers, messages, consumers, seen, errors))
    for p in range(producers):
        tasks.create_task(producer(ch, p, messages, consumers, mode))
    tasks.wait()
    # Tutti i messaggi sono stati letti: nessuna coda deve contenere altro.
    var leftovers = 0
    for p in range(producers):
        for c in range(consumers):
            if ch[].queue(p, c)[].try_pop():
                leftovers += 1
    ch.unsafe_deinit_pointee()
    ch.unsafe_free()
    var bad = errors[].load()
    var wrong_count = 0
    for i in range(total):
        if seen.unsafe_offset(i)[].load() != 1:
            wrong_count += 1
    free_counters(seen, total)
    free_counters(errors, 1)
    assert_equal(bad, Int64(0))
    assert_equal(wrong_count, 0)
    assert_equal(leftovers, 0)
    var name = "blocking" if mode == BLOCKING else ("try" if mode == TRY else "mixed")
    print("PASS concorrente", producers, "x", consumers, "K", messages, "capacità", capacity, name)

def parse_mode(s: String) raises -> Int:
    if s == "blocking":
        return BLOCKING
    if s == "try":
        return TRY
    if s == "mixed":
        return MIXED
    raise Error("modo sconosciuto: " + s + " (blocking | try | mixed)")

def main() raises:
    var args = argv()
    if len(args) == 7 and args[1] == "conc":
        run_concurrent(Int(args[2]), Int(args[3]), Int(args[4]), Int(args[5]), parse_mode(String(args[6])))
        return
    if len(args) != 1:
        print("Uso: test_pwc_push [conc P C K capacita blocking|try|mixed]")
        return
    test_fifo()
    test_try_push_to_full()
    test_isolation()
    test_leftover()
    var workers = parallelism_level()
    for mode in range(3):
        # capacità 1: ogni coda è quasi sempre piena, il caso più duro per try_push_to.
        for cap in [1, 4, 64]:
            run_concurrent(1, 1, 100000, cap, mode)
            run_concurrent(2, 3, 50000, cap, mode)
            run_concurrent(3, 2, 50000, cap, mode)
            if workers >= 16:
                run_concurrent(8, 8, 20000, cap, mode)
    print("TUTTI I TEST PASSATI")
