#!/bin/bash
# Confronto dei due protocolli di fine stream nel runtime standard, solo con la coda Rigtorp:
#   esplicito  (default)                   EOS in coda, pop bloccante (ticket con fetch_add)
#   implicito  (-D MOSTREAM_IMPLICIT_EOS=1) flag closed, try_pop ripetuto finché arriva un messaggio
# Configurazioni 1-N-N-N-1 con N = 1 2 4 8 12 16 18; lati 16, 32, 64, 128 (20 s) e 512 (60 s);
# 5 ripetizioni, l'ordine dei due protocolli si alterna a ogni ripetizione.
# Prima delle misure check_eos verifica entrambi i protocolli (16x16 e 512x512).
#
# Uso (dalla radice del repository):
#   MOJO=/opt/mojo/bin/mojo Benchmarks/ImagePipeline/run_eos_rigtorp.sh <cartella_nuova> [ripetizioni]

set -u
ROOT="$PWD"; OUT="$1"; REPS="${2:-5}"
MOJO="${MOJO:-mojo}"
B=Benchmarks/ImagePipeline
MODES=(esplicito implicito)
SIZES=(16 32 64 128 512)
NS=(1 2 4 8 12 16 18)

[ -f "$ROOT/MoStream/communicator.mojo" ] || { echo "avviare dalla radice del repository" >&2; exit 1; }
[ -e "$OUT" ] && { echo "$OUT esiste già" >&2; exit 1; }
mkdir -p "$OUT/bin"
export MOSTREAM_HOME="$ROOT"

{
  echo "date=$(date -Is)"; echo "host=$(hostname)"; echo "mojo=$("$MOJO" --version)"
  echo "cpu=$(lscpu | grep 'Model name' | sed 's/.*: *//')"; echo "nproc=$(nproc)"; echo "repeats=$REPS"
  echo "queue=rigtorp runtime=standard sizes=${SIZES[*]} N=${NS[*]}"
  sha256sum MoStream/*.mojo $B/*.mojo
} > "$OUT/metadata.txt"

flags() { [ $1 = implicito ] && echo "-D MOSTREAM_IMPLICIT_EOS=1"; }
build() { # protocollo, sorgente, nome, definizioni aggiuntive
  local m=$1 src=$2 name=$3; shift 3
  "$MOJO" build -O3 -I . -I $B -D MOSTREAM_RIGTORP=1 $(flags $m) "$@" "$B/$src" -o "$OUT/bin/${name}_$m" || exit 1
}
echo "compilazione"
for m in "${MODES[@]}"; do
  build $m check_eos.mojo chk16 -D IMG_W=16 -D IMG_H=16
  build $m check_eos.mojo chk512
  build $m test_image_1.mojo img512
  for z in 16 32 64 128; do
    build $m test_image_1_small.mojo img$z -D IMG_W=$z -D IMG_H=$z -D IMG_DURATION=20
  done
done

echo "verifica di correttezza"
for m in "${MODES[@]}"; do
  for c in "16|1 4 4 4 5000" "16|1 18 18 18 5000" "16|8 8 8 8 5000" "512|1 4 4 4 300" "512|1 18 18 18 300"; do
    IFS='|' read -r z cfg <<< "$c"
    r=$(timeout 300 "$OUT/bin/chk${z}_$m" $cfg std 2>&1 | grep '^CHECK') || r="CHECK FAIL timeout/errore $m $z $cfg"
    echo "$m $r" | tee -a "$OUT/verifica.txt"
  done
done
grep -q 'CHECK FAIL' "$OUT/verifica.txt" && { echo "verifica non superata, campagna annullata" >&2; exit 1; }

measure() { # protocollo, binario e argomenti; restituisce "elapsed_ms,throughput"
  local m=$1; shift
  local log rc ms tp want="explicit EOS"
  [ $m = implicito ] && want="MOSTREAM_IMPLICIT_EOS"
  log=$(timeout 400 "$@" 2>&1); rc=$?
  echo "$log" | grep -q "Inter-stage queue: rigtorp" || echo "WARN coda diversa da rigtorp: $*" >&2
  echo "$log" | grep -q "$want" || echo "WARN protocollo diverso da $m: $*" >&2
  echo "$log" | grep -q "terminated successfully" || echo "WARN rc=$rc non terminata: $*" >&2
  ms=$(echo "$log" | sed -n 's/Elapsed time: \(.*\) ms/\1/p'); tp=$(echo "$log" | sed -n 's/Throughput: \(.*\) img\/s/\1/p')
  echo "$ms,$tp"
}

echo "misure"
CSV="$OUT/results_eos.csv"; echo "size,N,config,threads,rep,protocol,elapsed_ms,throughput" > "$CSV"
timeout 400 "$OUT/bin/img16_esplicito" 1 4 4 4 1 > /dev/null 2>&1   # riscaldamento, scartato
for z in "${SIZES[@]}"; do
  for n in "${NS[@]}"; do
    cfg="1 $n $n $n 1"
    for rep in $(seq 1 "$REPS"); do
      if (( rep % 2 )); then order="esplicito implicito"; else order="implicito esplicito"; fi
      for m in $order; do
        r=$(measure $m "$OUT/bin/img${z}_$m" $cfg)
        echo "$z,$n,${cfg// /-},$((3 * n + 2)),$rep,$m,$r" | tee -a "$CSV"
      done
    done
  done
done
date -Is > "$OUT/COMPLETATO.txt"
echo DONE
