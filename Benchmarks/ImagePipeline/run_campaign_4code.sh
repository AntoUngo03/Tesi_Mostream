#!/bin/bash
# Campagna ImagePipeline con QUATTRO code dentro MoStream: Vyukov, Rigtorp, Tsigas–Zhang e wCQ
# (docs/Tsigas_WCQ_integrazione_runtime.md). Stesso protocollo di run_campaign_eos.sh, che resta
# invariato: Communicator a EOS espliciti e pop bloccante (runtime standard) e runtime cooperativo
# (flag closed, try_pop). L'ordine delle code ruota a ogni ripetizione (rep 1: V R T W, rep 2: R T W V…).
# wCQ richiede MoStream/lib/wcq_atomics.o (make -C MoStream/lib wcq), compilato dallo script.
# Protocollo (dalla campagna del 27-28/10, docs/Relazione_ImagePipeline_Rigtorp):
#   parte A: immagini 512x512, 60 s, 5 ripetizioni
#            std  1-2-4-2-1 e 1-8-16-8-1; coop 1-2-4-2-1 (10 worker), 1-8-16-8-1 (34 e 8 worker)
#   parte B: lato 16, 32, 64, 128, 512; 20 s; 5 ripetizioni; 1-4-4-4-1 e 1-16-16-16-1; std e coop
#            (coop con un worker per actor: 14 e 50)
# Prima delle misure verifica con check_eos.mojo che nessuna immagine vada persa e che ogni
# immagine coincida con quella calcolata in sequenza.
#
# Uso (dalla radice del repository):
#   MOJO=/opt/mojo/bin/mojo Benchmarks/ImagePipeline/run_campaign_4code.sh <cartella_nuova> [ripetizioni] [A,B]

set -u
ROOT="$PWD"; OUT="$1"; REPS="${2:-5}"; PARTS="${3:-A,B}"
MOJO="${MOJO:-mojo}"
B=Benchmarks/ImagePipeline
SIZES=(16 32 64 128 512)
QUEUES=(vyukov rigtorp tsigas wcq)

[ -f "$ROOT/MoStream/communicator.mojo" ] || { echo "avviare dalla radice del repository" >&2; exit 1; }
[ -e "$OUT" ] && { echo "$OUT esiste già" >&2; exit 1; }
mkdir -p "$OUT/bin"
export MOSTREAM_HOME="$ROOT"
make -s -C MoStream/lib wcq || exit 1

{
  echo "date=$(date -Is)"; echo "host=$(hostname)"; echo "mojo=$("$MOJO" --version)"
  echo "cpu=$(lscpu | grep 'Model name' | sed 's/.*: *//')"; echo "nproc=$(nproc)"; echo "repeats=$REPS parts=$PARTS"
  sha256sum MoStream/*.mojo $B/*.mojo
} > "$OUT/metadata.txt"

build() { # coda, sorgente, nome, definizioni aggiuntive
  local q=$1 src=$2 name=$3; shift 3
  local d=()
  case $q in
    rigtorp) d=(-D MOSTREAM_RIGTORP=1) ;;
    tsigas)  d=(-D MOSTREAM_TSIGAS=1) ;;
    wcq)     d=(-D MOSTREAM_WCQ=1 -Xlinker "$ROOT/MoStream/lib/wcq_atomics.o") ;;
  esac
  "$MOJO" build -O3 -I . -I $B "${d[@]}" "$@" "$B/$src" -o "$OUT/bin/${name}_$q" || exit 1
}
echo "compilazione"
for q in "${QUEUES[@]}"; do
  build $q check_eos.mojo chk16 -D IMG_W=16 -D IMG_H=16
  build $q check_eos.mojo chk512
  [[ $PARTS == *A* ]] && { build $q test_image_1.mojo img1; build $q test_image_1_coop.mojo img1coop; }
  if [[ $PARTS == *B* ]]; then
    for s in "${SIZES[@]}"; do
      build $q test_image_1_small.mojo small${s}_std -D IMG_W=$s -D IMG_H=$s -D IMG_DURATION=20
      build $q test_image_1_small_coop.mojo small${s}_coop -D IMG_W=$s -D IMG_H=$s -D IMG_DURATION=20
    done
  fi
done

echo "verifica di correttezza"
for q in "${QUEUES[@]}"; do
  for s in 16 512; do
    n=5000; [ $s = 512 ] && n=300
    for c in "1 4 4 4 $n std" "1 16 16 16 $n std" "1 4 4 4 $n coop" "1 16 16 16 $n coop 8"; do
      r=$(timeout 300 "$OUT/bin/chk${s}_$q" $c 2>&1 | grep '^CHECK') || r="CHECK FAIL timeout/errore $q $s $c"
      echo "$r" | tee -a "$OUT/verifica.txt"
    done
  done
done
grep -q 'CHECK FAIL' "$OUT/verifica.txt" && { echo "verifica non superata, campagna annullata" >&2; exit 1; }

# esegue un binario, controlla coda e terminazione, restituisce "elapsed_ms,throughput"
measure() {
  local q=$1; shift
  local log rc ms tp
  log=$(timeout 400 "$@" 2>&1); rc=$?
  echo "$log" | grep -q "Inter-stage queue: $q" || echo "WARN coda diversa da $q: $*" >&2
  echo "$log" | grep -q "terminated successfully" || echo "WARN rc=$rc non terminata: $*" >&2
  ms=$(echo "$log" | sed -n 's/Elapsed time: \(.*\) ms/\1/p'); tp=$(echo "$log" | sed -n 's/Throughput: \(.*\) img\/s/\1/p')
  echo "$ms,$tp"
}
order_for() { # rotazione della lista delle code: ogni coda occupa ogni posizione
  local n=${#QUEUES[@]} k=$(( ($1 - 1) % ${#QUEUES[@]} )) i out=()
  for ((i = 0; i < n; i++)); do out+=("${QUEUES[(k + i) % n]}"); done
  echo "${out[@]}"
}

if [[ $PARTS == *A* ]]; then
  echo "parte A: 512x512, 60 s"
  CSV="$OUT/results_512.csv"; echo "runtime,config,workers,rep,queue,elapsed_ms,throughput" > "$CSV"
  timeout 400 "$OUT/bin/img1_vyukov" 1 2 4 2 1 > /dev/null 2>&1   # riscaldamento, scartato
  for cw in "std|1 2 4 2 1|10" "std|1 8 16 8 1|34" "coop|1 2 4 2 1|10" "coop|1 8 16 8 1|34" "coop|1 8 16 8 1|8"; do
    IFS='|' read -r rt cfg w <<< "$cw"
    for rep in $(seq 1 "$REPS"); do
      for q in $(order_for $rep); do
        if [ $rt = std ]; then r=$(measure $q "$OUT/bin/img1_$q" $cfg); else r=$(measure $q "$OUT/bin/img1coop_$q" $cfg $w); fi
        echo "$rt,${cfg// /-},$w,$rep,$q,$r" | tee -a "$CSV"
      done
    done
  done
fi

if [[ $PARTS == *B* ]]; then
  echo "parte B: lato variabile, 20 s"
  CSV="$OUT/results_small.csv"; echo "size,runtime,config,workers,rep,queue,elapsed_ms,throughput" > "$CSV"
  timeout 400 "$OUT/bin/small16_std_vyukov" 1 4 4 4 1 > /dev/null 2>&1   # riscaldamento, scartato
  for s in "${SIZES[@]}"; do
    for cw in "1 4 4 4 1|14" "1 16 16 16 1|50"; do
      IFS='|' read -r cfg w <<< "$cw"
      for rt in std coop; do
        for rep in $(seq 1 "$REPS"); do
          for q in $(order_for $rep); do
            if [ $rt = std ]; then r=$(measure $q "$OUT/bin/small${s}_std_$q" $cfg); else r=$(measure $q "$OUT/bin/small${s}_coop_$q" $cfg $w); fi
            echo "$s,$rt,${cfg// /-},$w,$rep,$q,$r" | tee -a "$CSV"
          done
        done
      done
    done
  done
fi
date -Is > "$OUT/COMPLETATO.txt"
echo DONE
