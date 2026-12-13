#!/bin/bash
# Sweep del grado di parallelismo per ImagePipeline (richiesta del prof. Mencagli):
#   1-N-N-N-1  (3N+2 thread, N <= 18)
#   1-N-N-N-N  (4N+1 thread, N <= 13)
#   N-N-N-N-N  (5N thread,   N <= 11)
# Runtime standard, immagini piccole (lato 16, 32, 64, 128), 20 s come la parte B di
# run_campaign_4code.sh, code Vyukov e Rigtorp, 5 ripetizioni. Versione a 512x512: run_sweep_N.sh.
# Stesso protocollo della parte A di run_campaign_4code.sh: l'ordine delle code ruota a ogni
# ripetizione e prima delle misure check_eos.mojo verifica le configurazioni con Source replicata.
#
# Uso (dalla radice del repository):
#   MOJO=/opt/mojo/bin/mojo Benchmarks/ImagePipeline/run_sweep_N_small.sh <cartella_nuova> [ripetizioni]

set -u
ROOT="$PWD"; OUT="$1"; REPS="${2:-5}"
MOJO="${MOJO:-mojo}"
B=Benchmarks/ImagePipeline
QUEUES=(vyukov rigtorp)
SIZES=(16 32 64 128)

CONFIGS=()
for n in 1 2 4 6 8 10 12 14 16 18; do CONFIGS+=("1 $n $n $n 1"); done
for n in 2 4 6 8 10 12 13;          do CONFIGS+=("1 $n $n $n $n"); done
for n in 2 4 6 8 10 11;             do CONFIGS+=("$n $n $n $n $n"); done

[ -f "$ROOT/MoStream/communicator.mojo" ] || { echo "avviare dalla radice del repository" >&2; exit 1; }
[ -e "$OUT" ] && { echo "$OUT esiste già" >&2; exit 1; }
mkdir -p "$OUT/bin"
export MOSTREAM_HOME="$ROOT"

{
  echo "date=$(date -Is)"; echo "host=$(hostname)"; echo "mojo=$("$MOJO" --version)"
  echo "cpu=$(lscpu | grep 'Model name' | sed 's/.*: *//')"; echo "nproc=$(nproc)"; echo "repeats=$REPS"; echo "sizes=${SIZES[*]} duration=20"
  printf 'config=%s\n' "${CONFIGS[@]}"
  sha256sum MoStream/*.mojo $B/*.mojo
} > "$OUT/metadata.txt"

build() { # coda, sorgente, nome, definizioni aggiuntive
  local q=$1 src=$2 name=$3; shift 3
  local d=()
  [ $q = rigtorp ] && d=(-D MOSTREAM_RIGTORP=1)
  "$MOJO" build -O3 -I . -I $B "${d[@]}" "$@" "$B/$src" -o "$OUT/bin/${name}_$q" || exit 1
}
echo "compilazione"
for q in "${QUEUES[@]}"; do
  build $q check_eos.mojo chk16 -D IMG_W=16 -D IMG_H=16
  for z in "${SIZES[@]}"; do
    build $q test_image_1_small.mojo small$z -D IMG_W=$z -D IMG_H=$z -D IMG_DURATION=20
  done
done

echo "verifica di correttezza"
for q in "${QUEUES[@]}"; do
  for c in "1 18 18 18 5000 std" "13 13 13 13 5000 std" "11 11 11 11 5000 std"; do
    r=$(timeout 300 "$OUT/bin/chk16_$q" $c 2>&1 | grep '^CHECK') || r="CHECK FAIL timeout/errore $q $c"
    echo "$r" | tee -a "$OUT/verifica.txt"
  done
done
grep -q 'CHECK FAIL' "$OUT/verifica.txt" && { echo "verifica non superata, campagna annullata" >&2; exit 1; }

measure() { # esegue un binario, controlla coda e terminazione, restituisce "elapsed_ms,throughput"
  local q=$1; shift
  local log rc ms tp
  log=$(timeout 400 "$@" 2>&1); rc=$?
  echo "$log" | grep -q "Inter-stage queue: $q" || echo "WARN coda diversa da $q: $*" >&2
  echo "$log" | grep -q "terminated successfully" || echo "WARN rc=$rc non terminata: $*" >&2
  ms=$(echo "$log" | sed -n 's/Elapsed time: \(.*\) ms/\1/p'); tp=$(echo "$log" | sed -n 's/Throughput: \(.*\) img\/s/\1/p')
  echo "$ms,$tp"
}
order_for() { # rotazione della lista delle code
  local n=${#QUEUES[@]} k=$(( ($1 - 1) % ${#QUEUES[@]} )) i out=()
  for ((i = 0; i < n; i++)); do out+=("${QUEUES[(k + i) % n]}"); done
  echo "${out[@]}"
}

echo "misure: lato ${SIZES[*]}, 20 s"
CSV="$OUT/results_sweep_small.csv"; echo "size,family,N,config,threads,rep,queue,elapsed_ms,throughput" > "$CSV"
timeout 400 "$OUT/bin/small16_vyukov" 1 4 4 4 1 > /dev/null 2>&1   # riscaldamento, scartato
for z in "${SIZES[@]}"; do
for cfg in "${CONFIGS[@]}"; do
  read -r s g b p k <<< "$cfg"
  if [ $s = 1 ] && [ $k = 1 ]; then fam=1-N-N-N-1; elif [ $s = 1 ]; then fam=1-N-N-N-N; else fam=N-N-N-N-N; fi
  thr=$((s + g + b + p + k))
  for rep in $(seq 1 "$REPS"); do
    for q in $(order_for $rep); do
      r=$(measure $q "$OUT/bin/small${z}_$q" $cfg)
      echo "$z,$fam,$g,${cfg// /-},$thr,$rep,$q,$r" | tee -a "$CSV"
    done
  done
done
done
date -Is > "$OUT/COMPLETATO.txt"
echo DONE
