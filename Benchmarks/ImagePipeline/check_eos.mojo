# Verifica di correttezza di ImagePipeline con il protocollo di chiusura del runtime:
#   Source xS -> Grayscale xG -> GaussianBlur xB -> Sharpen xP -> Sink x1
# Ogni sorgente emette esattamente N immagini (invece di generarle per una durata fissa).
# Il sink confronta il checksum di ogni immagine ricevuta con quello calcolato applicando
# in sequenza gli stessi tre filtri, senza pipeline.
# Esito OK se: immagini emesse = immagini ricevute = S*N e nessun checksum diverso.
#
# Uso: ./check_eos <S> <G> <B> <P> <N> <std|coop> [n_workers]
# Dimensione dell'immagine in compilazione: -D IMG_W=.. -D IMG_H=.. (default 512)

from MoStream import Pipeline, seq, parallel, StageKind, StageTrait
from MoStream.communication_queue import COMMUNICATION_QUEUE_NAME
from image_stages import Grayscale, GaussianBlur, Sharpen
from ppm_image import PPMImage
from std.atomic import Atomic, Ordering
from std.collections import Optional
from std.sys import argv, get_defined_int
from std.memory.alloc import unsafe_alloc
from std.memory import Pointer

comptime W: Int = get_defined_int["IMG_W", 512]()
comptime H: Int = get_defined_int["IMG_H", 512]()


# Sorgente che emette esattamente `total` copie dell'immagine a gradiente e conta le emissioni.
struct CountedSource(StageTrait):
    comptime kind = StageKind.SOURCE
    comptime InType = PPMImage
    comptime OutType = PPMImage
    comptime name = "CountedSource"
    var pool: PPMImage
    var total: Int
    var count: Int
    var emitted: Pointer[Atomic[Int64], MutUntrackedOrigin]

    def __init__(out self, total: Int, emitted: Pointer[Atomic[Int64], MutUntrackedOrigin]):
        self.pool = PPMImage.create_gradient(W, H)
        self.total = total
        self.count = 0
        self.emitted = emitted

    def next_element(mut self) -> Optional[PPMImage]:
        if self.count == self.total:
            return None
        self.count += 1
        _ = self.emitted[].fetch_add[ordering=Ordering.ACQUIRE_RELEASE](Int64(1))
        return self.pool.copy()


# Sink che conta le immagini e quelle con checksum diverso dal riferimento.
struct CheckingSink(StageTrait):
    comptime kind = StageKind.SINK
    comptime InType = PPMImage
    comptime OutType = PPMImage
    comptime name = "CheckingSink"
    var expected: UInt64
    var count: Int
    var bad: Int
    var received: Pointer[Atomic[Int64], MutUntrackedOrigin]
    var wrong: Pointer[Atomic[Int64], MutUntrackedOrigin]

    def __init__(out self, expected: UInt64, received: Pointer[Atomic[Int64], MutUntrackedOrigin], wrong: Pointer[Atomic[Int64], MutUntrackedOrigin]):
        self.expected = expected
        self.count = 0
        self.bad = 0
        self.received = received
        self.wrong = wrong

    def consume_element(mut self, var input: PPMImage):
        self.count += 1
        if input.checksum() != self.expected:
            self.bad += 1

    def received_eos(mut self):
        _ = self.received[].fetch_add[ordering=Ordering.ACQUIRE_RELEASE](Int64(self.count))
        _ = self.wrong[].fetch_add[ordering=Ordering.ACQUIRE_RELEASE](Int64(self.bad))


def main():
    var args = argv()
    if len(args) != 7 and len(args) != 8:
        print("Usage: ./check_eos <S> <G> <B> <P> <N> <std|coop> [n_workers]")
        return
    try:
        var s = Int(args[1]); var g = Int(args[2]); var b = Int(args[3]); var p = Int(args[4])
        var n = Int(args[5]); var runtime = String(args[6])
        var workers = Int(args[7]) if len(args) == 8 else s + g + b + p + 1
        if runtime != "std" and runtime != "coop":
            raise Error("unknown runtime: " + runtime)
        # riferimento: gli stessi tre filtri applicati in sequenza, senza pipeline
        var gr = Grayscale(); var bl = GaussianBlur(); var sh = Sharpen()
        var o1 = gr.compute(PPMImage.create_gradient(W, H))
        var o2 = bl.compute(o1.take())
        var o3 = sh.compute(o2.take())
        var expected = o3.take().checksum()
        var emitted = unsafe_alloc[Atomic[Int64]](1); emitted[] = Atomic[Int64](Int64(0))
        var received = unsafe_alloc[Atomic[Int64]](1); received[] = Atomic[Int64](Int64(0))
        var wrong = unsafe_alloc[Atomic[Int64]](1); wrong[] = Atomic[Int64](Int64(0))
        var pipeline = Pipeline((parallel(CountedSource(n, emitted), s), parallel(Grayscale(), g), parallel(GaussianBlur(), b),
                                 parallel(Sharpen(), p), seq(CheckingSink(expected, received, wrong))))
        pipeline.setPinning(True)
        if runtime == "std":
            pipeline.run()
        else:
            pipeline.run_cooperative(workers)
        _ = pipeline
        var e = Int(emitted[].load[ordering=Ordering.ACQUIRE]())
        var r = Int(received[].load[ordering=Ordering.ACQUIRE]())
        var w = Int(wrong[].load[ordering=Ordering.ACQUIRE]())
        var ok = e == s * n and r == e and w == 0
        print("CHECK " + ("OK" if ok else "FAIL") + " queue=" + COMMUNICATION_QUEUE_NAME + " runtime=" + runtime
              + " size=" + String(W) + "x" + String(H) + " config=" + String(s) + "-" + String(g) + "-" + String(b) + "-" + String(p) + "-1"
              + " expected=" + String(s * n) + " emitted=" + String(e) + " received=" + String(r) + " wrong_checksum=" + String(w))
    except e:
        print("Execution failed:", e)
