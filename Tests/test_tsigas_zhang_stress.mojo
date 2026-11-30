# Stress della coda Tsigas–Zhang di base CON giri completi concorrenti del ring
# (i test di validazione restano sotto L operazioni riuscite e non li coprono).
# Uso: mojo build -I . Tests/test_tsigas_zhang_stress.mojo -o /tmp/tz_stress
#      /tmp/tz_stress <ring L> <valori per produttore> <produttori = consumatori>
# Stampa valori persi, duplicati e fuori intervallo. Una perdita può anche
# bloccare un consumatore: usare sempre un timeout esterno.
# Risultati locali del 2026-11-25 (12 thread, Mojo 1.1.0, 4+4 thread, 800.000 valori):
# L = 4 e 8 perdono/duplicano/corrompono valori o si bloccano, L = 16 a volte si blocca,
# L = 64 e 1024 nessun errore (anche 8+8 thread, 2.400.000 valori).
from std.runtime._asyncrt import TaskGroup
from std.atomic import Atomic
from std.memory import Pointer
from std.memory.alloc import unsafe_alloc
from std.sys import argv
from MoStream.MPMC_queue_tsigas_zhang import TsigasZhangMPMCQueue

comptime QP = Pointer[TsigasZhangMPMCQueue, MutUntrackedOrigin]
comptime CP = Pointer[Atomic[UInt64], MutUntrackedOrigin]

async def producer(q: QP, start: CP, first: Int, count: Int):
    while start[].load() == 0:
        pass
    try:
        for i in range(count):
            q[].push(UInt64(first + i))
    except:
        pass

async def consumer(q: QP, start: CP, seen: CP, bad: CP, count: Int, total: Int):
    while start[].load() == 0:
        pass
    for _ in range(count):
        var v = q[].pop()
        if v >= UInt64(total):
            _ = bad[].fetch_add(1)
        else:
            _ = seen.unsafe_offset(Int(v))[].fetch_add(1)

def main() raises:
    var a = argv()
    var length = Int(a[1]); var count = Int(a[2]); var np = Int(a[3])
    var total = np * count
    var q = unsafe_alloc[TsigasZhangMPMCQueue](1)
    q.unsafe_write(TsigasZhangMPMCQueue(length))
    var ctl = unsafe_alloc[Atomic[UInt64]](2)
    ctl.unsafe_write(Atomic[UInt64](0)); ctl.unsafe_offset(1).unsafe_write(Atomic[UInt64](0))
    var seen = unsafe_alloc[Atomic[UInt64]](total)
    for i in range(total):
        seen.unsafe_offset(i).unsafe_write(Atomic[UInt64](0))
    var tg = TaskGroup()
    for p in range(np):
        tg.create_task(producer(q, ctl, p * count, count))
    for _ in range(np):
        tg.create_task(consumer(q, ctl, seen, ctl.unsafe_offset(1), count, total))
    ctl[].store(1)
    tg.wait()
    var lost = 0; var dup = 0
    for i in range(total):
        var c = seen.unsafe_offset(i)[].load()
        if c == 0: lost += 1
        elif c > 1: dup += 1
    print("ring", length, "values", total, "lost", lost, "duplicated", dup, "out_of_range", ctl.unsafe_offset(1)[].load())
