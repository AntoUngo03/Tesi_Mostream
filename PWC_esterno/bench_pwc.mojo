# Benchmark di PWCChannel (pwc_channel.mojo) contro una coda MPMC condivisa (Vyukov o Rigtorp).
#
# Compilazione (dalla radice del repository):
#   mojo build -O3 -I . -I PWC_esterno PWC_esterno/bench_pwc.mojo -o /tmp/bench_pwc
# Uso:
#   /tmp/bench_pwc <pwc|vyukov|rigtorp> P C M capacita W [cpu,cpu,...]
#     P, C      produttori e consumatori
#     M         messaggi per produttore
#     capacita  posizioni di ogni coda (con pwc: di ciascuna delle P*C code)
#     W         lavoro sintetico per messaggio, lato consumatore (iterazioni di un LCG; 0 = nessuno)
#     cpu,...   facoltativo: P+C CPU, una per thread. Il consumatore c va sulla CPU c-esima della
#               lista e il produttore p sulla (C+p)-esima. Ogni thread si fissa alla sua CPU con
#               sched_setaffinity prima della barriera e controlla con sched_getcpu di esserci;
#               se non riesce il programma si interrompe. Senza lista i thread sono liberi.
# Stampa una riga CSV:
#   kind,P,C,M,capacity,W,elapsed_ms,messages,mmsg_s,ns_per_msg,ok
#
# Carico: il messaggio k del produttore p vale p*M + k ed è destinato al consumatore (p + k) mod C.
#   pwc      push_to verso la coda (p, destinatario). Il consumatore, con un solo produttore, usa
#            pop bloccante; con più produttori svuota con try_pop una coda finché ha dati e poi
#            passa alla successiva. (Fino alla campagna bench_20261203 leggeva a turno le P code
#            con un solo try_pop per coda: circa 3 volte più costoso, vedi bench_spsc_1x1.)
#   vyukov,  tutti i produttori scrivono nella stessa coda con push; ogni consumatore estrae con
#   rigtorp  pop esattamente quanti messaggi riceverebbe con pwc (con la coda condivisa non si
#            sceglie chi riceve, ma il numero di messaggi per consumatore resta uguale).
# Il tempo va da quando tutti i thread sono pronti (barriera) a quando l'ultimo consumatore ha
# finito: esclude la creazione dei task. ok = 1 se la somma dei valori ricevuti è quella attesa.
from std.atomic import Atomic, Ordering
from std.ffi import external_call, c_int
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from std.os import abort
from std.runtime._asyncrt import TaskGroup
from std.runtime import parallelism_level
from std.sys import argv
from std.time import perf_counter_ns
from MoStream.MPMC_queue import MPMCQueue
from MoStream.MPMC_queue_rigtorp import RigtorpMPMCQueue
from pwc_channel import PWCChannel

comptime KIND_PWC = 0
comptime KIND_VYUKOV = 1
comptime KIND_RIGTORP = 2

# Stato condiviso del benchmark: [0] thread pronti, [1] via, [2] istante di partenza,
# [3] consumatori finiti, [4] istante di fine, [5] somma dei valori ricevuti.
comptime Shared = Pointer[Atomic[Int64], MutUntrackedOrigin]

@always_inline
def now() -> Int64:
    return Int64(Int(perf_counter_ns()))

@always_inline
def destination(p: Int, k: Int, consumers: Int) -> Int:
    return (p + k) % consumers

def expected_for(c: Int, producers: Int, messages: Int, consumers: Int) -> Int:
    var n = 0
    for p in range(producers):
        for k in range(messages):
            if destination(p, k, consumers) == c:
                n += 1
    return n

# Fissa il thread che la chiama alla CPU cpu (nessun effetto se cpu < 0). Il task resta sul suo
# worker fino alla fine (fa attesa attiva), quindi fissare il worker equivale a fissare il task.
def pin_to_cpu(cpu: Int):
    if cpu < 0:
        return
    var mask = unsafe_alloc[UInt64](16)  # cpu_set_t da 1024 bit
    for i in range(16):
        mask.unsafe_offset(i).unsafe_write(0)
    mask.unsafe_offset(cpu // 64)[] = UInt64(1) << UInt64(cpu % 64)
    var rc = external_call["sched_setaffinity", c_int](c_int(0), Int(128), mask)
    mask.unsafe_free()
    if rc != 0:
        abort("sched_setaffinity fallita per la CPU " + String(cpu))
    var now_on = Int(external_call["sched_getcpu", c_int]())
    if now_on != cpu:
        abort("thread sulla CPU " + String(now_on) + " invece della " + String(cpu))

# Barriera iniziale: prima ogni thread si fissa alla sua CPU, poi l'ultimo che arriva prende il
# tempo e dà il via.
def barrier(sh: Shared, threads: Int, cpu: Int):
    pin_to_cpu(cpu)
    var arrived = sh[].fetch_add(1) + 1
    if arrived == Int64(threads):
        sh.unsafe_offset(2)[].store(now())
        sh.unsafe_offset(1)[].store[ordering=Ordering.RELEASE](1)
    while sh.unsafe_offset(1)[].load[ordering=Ordering.ACQUIRE]() == 0:
        pass

# Lavoro sintetico sul valore ricevuto (non eliminabile dal compilatore: il risultato
# finisce nella somma di controllo solo se è diverso da un valore impossibile).
@always_inline
def work(value: Int, iterations: Int) -> Int:
    var x = UInt64(value)
    for _ in range(iterations):
        x = x * 6364136223846793005 + 1442695040888963407
    return value if x != 1 or iterations == 0 else value + 1

def consumer_done(sh: Shared, consumers: Int, sum: Int):
    _ = sh.unsafe_offset(5)[].fetch_add(Int64(sum))
    var finished = sh.unsafe_offset(3)[].fetch_add(1) + 1
    if finished == Int64(consumers):
        sh.unsafe_offset(4)[].store(now())

# ---------------------------------------------------------------- PW-c

async def pwc_producer(ch: Pointer[PWCChannel[Int], MutUntrackedOrigin], sh: Shared, threads: Int,
                       p: Int, messages: Int, consumers: Int, cpu: Int):
    barrier(sh, threads, cpu)
    for k in range(messages):
        ch[].push_to(p * messages + k, p, destination(p, k, consumers))

async def pwc_consumer(ch: Pointer[PWCChannel[Int], MutUntrackedOrigin], sh: Shared, threads: Int,
                       c: Int, producers: Int, consumers: Int, expected: Int, w: Int, cpu: Int):
    barrier(sh, threads, cpu)
    var sum = 0
    if producers == 1:
        # Una sola coda d'ingresso: pop bloccante, senza l'Optional di try_pop.
        var q = ch[].queue(0, c)
        for _ in range(expected):
            sum += work(q[].pop(), w)
    else:
        # Svuota la coda corrente finché ha dati, poi passa alla successiva.
        var received = 0
        var p = 0
        while received < expected:
            var q = ch[].queue(p, c)
            var maybe = q[].try_pop()
            while maybe:
                sum += work(maybe.take(), w)
                received += 1
                maybe = q[].try_pop()
            p = 0 if p + 1 >= producers else p + 1
    consumer_done(sh, consumers, sum)

# ---------------------------------------------------------------- coda condivisa

async def shared_producer[K: Int](vq: Pointer[MPMCQueue[Int], MutUntrackedOrigin],
                                  rq: Pointer[RigtorpMPMCQueue[Int], MutUntrackedOrigin],
                                  sh: Shared, threads: Int, p: Int, messages: Int, cpu: Int):
    barrier(sh, threads, cpu)
    for k in range(messages):
        comptime if K == KIND_VYUKOV:
            vq[].push(p * messages + k)
        else:
            rq[].push(p * messages + k)

async def shared_consumer[K: Int](vq: Pointer[MPMCQueue[Int], MutUntrackedOrigin],
                                  rq: Pointer[RigtorpMPMCQueue[Int], MutUntrackedOrigin],
                                  sh: Shared, threads: Int, consumers: Int, expected: Int, w: Int,
                                  cpu: Int):
    barrier(sh, threads, cpu)
    var sum = 0
    for _ in range(expected):
        comptime if K == KIND_VYUKOV:
            sum += work(vq[].pop(), w)
        else:
            sum += work(rq[].pop(), w)
    consumer_done(sh, consumers, sum)

# ----------------------------------------------------------------

# CPU del thread t (consumatori 0..C-1, poi produttori C..C+P-1); -1 = nessun vincolo.
def cpu_of(cpus: List[Int], t: Int) -> Int:
    return cpus[t] if len(cpus) > 0 else -1

def run[K: Int](producers: Int, consumers: Int, messages: Int, capacity: Int, w: Int,
                cpus: List[Int]) raises -> Tuple[Int64, Int64]:
    var threads = producers + consumers
    var sh = unsafe_alloc[Atomic[Int64]](6)
    for i in range(6):
        sh.unsafe_offset(i).unsafe_write(Atomic[Int64](0))
    var expected = List[Int]()
    for c in range(consumers):
        expected.append(expected_for(c, producers, messages, consumers))
    var tasks = TaskGroup()
    comptime if K == KIND_PWC:
        var ch = unsafe_alloc[PWCChannel[Int]](1)
        ch.unsafe_write(PWCChannel[Int](producers, consumers, capacity))
        for c in range(consumers):
            tasks.create_task(pwc_consumer(ch, sh, threads, c, producers, consumers, expected[c], w,
                                           cpu_of(cpus, c)))
        for p in range(producers):
            tasks.create_task(pwc_producer(ch, sh, threads, p, messages, consumers, cpu_of(cpus, consumers + p)))
        tasks.wait()
        ch.unsafe_deinit_pointee()
        ch.unsafe_free()
    else:
        var vq = Pointer[MPMCQueue[Int], MutUntrackedOrigin].unsafe_dangling()
        var rq = Pointer[RigtorpMPMCQueue[Int], MutUntrackedOrigin].unsafe_dangling()
        comptime if K == KIND_VYUKOV:
            vq = unsafe_alloc[MPMCQueue[Int]](1)
            vq.unsafe_write(MPMCQueue[Int](capacity))
        else:
            rq = unsafe_alloc[RigtorpMPMCQueue[Int]](1)
            rq.unsafe_write(RigtorpMPMCQueue[Int](capacity))
        for c in range(consumers):
            tasks.create_task(shared_consumer[K](vq, rq, sh, threads, consumers, expected[c], w,
                                                 cpu_of(cpus, c)))
        for p in range(producers):
            tasks.create_task(shared_producer[K](vq, rq, sh, threads, p, messages, cpu_of(cpus, consumers + p)))
        tasks.wait()
        comptime if K == KIND_VYUKOV:
            vq.unsafe_deinit_pointee()
            vq.unsafe_free()
        else:
            rq.unsafe_deinit_pointee()
            rq.unsafe_free()
    var elapsed = sh.unsafe_offset(4)[].load() - sh.unsafe_offset(2)[].load()
    var sum = sh.unsafe_offset(5)[].load()
    for i in range(6):
        sh.unsafe_offset(i).unsafe_deinit_pointee()
    sh.unsafe_free()
    return (elapsed, sum)

def main() raises:
    var args = argv()
    if len(args) != 7 and len(args) != 8:
        print("Uso: bench_pwc <pwc|vyukov|rigtorp> P C M capacita W [cpu,cpu,...]")
        return
    var kind = String(args[1])
    var producers = Int(args[2])
    var consumers = Int(args[3])
    var messages = Int(args[4])
    var capacity = Int(args[5])
    var w = Int(args[6])
    if producers < 1 or consumers < 1 or messages < 1:
        raise Error("P, C e M devono essere almeno 1")
    var cpus = List[Int]()
    if len(args) == 8:
        for part in String(args[7]).split(","):
            cpus.append(Int(part))
        if len(cpus) != producers + consumers:
            raise Error("servono " + String(producers + consumers) + " CPU, date " + String(len(cpus)))
    if parallelism_level() < producers + consumers:
        raise Error("Servono almeno " + String(producers + consumers) + " worker Mojo, disponibili "
                    + String(parallelism_level()))
    var result: Tuple[Int64, Int64]
    if kind == "pwc":
        result = run[KIND_PWC](producers, consumers, messages, capacity, w, cpus)
    elif kind == "vyukov":
        result = run[KIND_VYUKOV](producers, consumers, messages, capacity, w, cpus)
    elif kind == "rigtorp":
        result = run[KIND_RIGTORP](producers, consumers, messages, capacity, w, cpus)
    else:
        raise Error("coda sconosciuta: " + kind + " (pwc | vyukov | rigtorp)")
    var total = producers * messages
    # Somma attesa dei valori 0 .. total-1 (il lavoro sintetico non li cambia).
    var want = Int64(total) * Int64(total - 1) // 2
    var ns = Float64(Int(result[0]))
    var ms = ns / 1e6
    print(kind + "," + String(producers) + "," + String(consumers) + "," + String(messages) + ","
          + String(capacity) + "," + String(w) + "," + String(ms) + "," + String(total) + ","
          + String(Float64(total) / ns * 1e3) + "," + String(ns / Float64(total)) + ","
          + ("1" if result[1] == want else "0"))
