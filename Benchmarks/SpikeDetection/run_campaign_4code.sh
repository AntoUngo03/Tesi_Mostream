#!/bin/bash
# Campagna Spike Detection con le quattro code dei Communicator (Vyukov, Rigtorp, Tsigas–Zhang,
# wCQ), stesso protocollo di run_campaign_eos.sh (Communicator a EOS espliciti nel runtime
# standard; facoltativamente il cooperativo, con flag `closed` e try_pop).
#
# Compila i quattro binari, verifica la correttezza contro il riferimento sequenziale (MovingAverage
# a una replica, 3 passate) e poi misura il throughput per <durata_s> secondi per esecuzione.
#
# Uso (dalla radice del repository):
#   MOJO=/opt/mojo/bin/mojo Benchmarks/SpikeDetection/run_campaign_4code.sh <dataset.bin> <cartella_nuova> [durata_s] [ripetizioni] [runtimes]
#   runtimes: elenco separato da virgole fra std e coop (default: std)

set -u
ROOT="$PWD"; DATA="$1"; OUT="$2"; DUR="${3:-10}"; REPS="${4:-10}"; RTS="${5:-std}"
MOJO="${MOJO:-mojo}"
# repliche MovingAverage:SpikeDetector, sovrascrivibili con SD_CONFIGS="1:4,4:4" (servono MA+SD+2 thread)
IFS=',' read -ra CONFIGS <<< "$(echo "${SD_CONFIGS:-1:4,4:4,8:8,16:16}" | tr ':' ' ')"
TIMEOUT=$((DUR * 6 + 30))
B=Benchmarks/SpikeDetection
QUEUES=(vyukov rigtorp tsigas wcq)

[ -f "$ROOT/MoStream/communicator.mojo" ] || { echo "avviare dalla radice del repository" >&2; exit 1; }
[ -e "$OUT" ] && { echo "$OUT esiste già" >&2; exit 1; }
mkdir -p "$OUT/bin"
export MOSTREAM_HOME="$ROOT"

# metadati: macchina, compilatore e hash dei sorgenti usati
{
  echo "date=$(date -Is)"; echo "host=$(hostname)"; echo "mojo=$("$MOJO" --version)"
  echo "cpu=$(lscpu | grep 'Model name' | sed 's/.*: *//')"; echo "nproc=$(nproc)"
  echo "duration_s=$DUR repeats=$REPS runtimes=$RTS"
  sha256sum MoStream/*.mojo $B/spike_detection.mojo $B/sd_stages.mojo "$DATA"
} > "$OUT/metadata.txt"

echo "compilazione"
make -s -C MoStream/lib wcq || exit 1
for q in "${QUEUES[@]}"; do
  case $q in
    vyukov)  d=() ;;
    rigtorp) d=(-D MOSTREAM_RIGTORP=1) ;;
    tsigas)  d=(-D MOSTREAM_TSIGAS=1) ;;
    wcq)     d=(-D MOSTREAM_WCQ=1 -Xlinker "$ROOT/MoStream/lib/wcq_atomics.o") ;;
  esac
  "$MOJO" build -O3 -I . -I $B "${d[@]}" $B/spike_detection.mojo -o "$OUT/bin/sd_$q" || exit 1
done

echo "verifica di correttezza (MovingAverage a una replica, 3 passate)"
python3 $B/reference.py "$DATA" 3 "$OUT/ref_3.txt" > /dev/null || exit 1
for q in "${QUEUES[@]}"; do
  for rt in ${RTS//,/ }; do
    for sd in 1 4; do
      "$OUT/bin/sd_$q" "$DATA" 0 3 1 $sd $rt $((sd + 3)) "$OUT/dump.txt" > /dev/null 2>&1 \
        && r=$(python3 $B/compare_dump.py "$OUT/ref_3.txt" "$OUT/dump.txt" | tail -1) || r="FALLITA"
      echo "$q $rt 1+$sd: $r" | tee -a "$OUT/verifica.txt"
    done
  done
done
rm -f "$OUT/dump.txt"
grep -qv IDENTICAL "$OUT/verifica.txt" && { echo "verifica non superata, campagna annullata" >&2; exit 1; }

CSV="$OUT/campagna.csv"
echo "runtime,ma,sd,workers,rep,queue,tuples,averaged,detected,spikes,late,lock_waits,elapsed_ms,throughput" > "$CSV"
run_one() {
  local rt=$1 ma=$2 sd=$3 rep=$4 q=$5 workers=$(( $2 + $3 + 2 )) log line
  log=$(timeout "$TIMEOUT" "$OUT/bin/sd_$q" "$DATA" "$DUR" 0 "$ma" "$sd" "$rt" "$workers" 2>&1)
  line=$(echo "$log" | grep '^RESULT')
  if [ -z "$line" ]; then
    echo "WARN $rt $ma+$sd rep$rep $q: $(echo "$log" | tail -2 | tr '\n' ' ')" >&2
    echo "$rt,$ma,$sd,$workers,$rep,$q,,,,,,,," >> "$CSV"; return
  fi
  declare -A v; for kv in $line; do [[ "$kv" == *=* ]] && v[${kv%%=*}]=${kv#*=}; done
  [ "${v[queue]}" = "$q" ] || echo "WARN coda attesa $q, stampata ${v[queue]}" >&2
  [ "${v[tuples]}" = "${v[averaged]}" ] && [ "${v[tuples]}" = "${v[detected]}" ] \
    || echo "WARN tuple perse $rt $ma+$sd rep$rep $q" >&2
  echo "$rt,$ma,$sd,$workers,$rep,$q,${v[tuples]},${v[averaged]},${v[detected]},${v[spikes]},${v[late]},${v[lock_waits]},${v[elapsed_ms]},${v[throughput]}" | tee -a "$CSV"
}

# riscaldamento scartato
timeout "$TIMEOUT" "$OUT/bin/sd_vyukov" "$DATA" "$DUR" 0 4 4 std 10 > /dev/null 2>&1
for cfg in "${CONFIGS[@]}"; do
  set -- $cfg; ma=$1; sd=$2
  for rt in ${RTS//,/ }; do
    for rep in $(seq 1 "$REPS"); do
      # ruota l'ordine delle code a ogni ripetizione, così una deriva nel tempo non favorisce nessuna
      k=$(( (rep - 1) % ${#QUEUES[@]} )); order="${QUEUES[*]:k} ${QUEUES[*]:0:k}"
      for q in $order; do run_one "$rt" "$ma" "$sd" "$rep" "$q"; done
    done
  done
done
date -Is > "$OUT/COMPLETATO.txt"
echo DONE
