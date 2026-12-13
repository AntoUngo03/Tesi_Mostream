#!/bin/bash
# Campagna del micro-benchmark bench_spsc_1x1.mojo: costo per messaggio delle varianti di coda SPSC
# con un produttore e un consumatore.
# Per ogni capacità, posizionamento dei thread e ripetizione esegue tutte le varianti in ordine ruotato.
# Posizionamenti (con taskset, il runtime Mojo crea un worker per ogni CPU permessa):
#   libero  nessun vincolo, come bench_pwc
#   core    due core fisici diversi
#   smt     i due thread hardware dello stesso core fisico
#
# Uso (dalla radice del repository):
#   MOJO=/opt/mojo/bin/mojo PWC_esterno/run_bench_spsc.sh <cartella_nuova> [ripetizioni]

set -u
OUT="$1"; REPS="${2:-10}"
MOJO="${MOJO:-mojo}"
KINDS=(pwc ff ff_pop ffu ff8 lamport)
CAPS=(64 1024 8192)
PLACES=(libero core smt)
M=16000000

[ -f PWC_esterno/bench_spsc_1x1.mojo ] || { echo "avviare dalla radice del repository" >&2; exit 1; }
[ -e "$OUT" ] && { echo "$OUT esiste già" >&2; exit 1; }

# CPU usate: A = 2, il suo gemello hyperthread e un core fisico diverso da A.
A=2
SIB=$(tr ',' '\n' < /sys/devices/system/cpu/cpu$A/topology/thread_siblings_list | sed 's/-.*//' | grep -vx "$A" | head -1)
B=""
for c in $(seq 3 "$(($(nproc) - 1))"); do
  if ! tr ',' '\n' < /sys/devices/system/cpu/cpu$A/topology/thread_siblings_list | grep -qx "$c"; then B=$c; break; fi
done
[ -n "$SIB" ] && [ -n "$B" ] || { echo "topologia non riconosciuta (gemello=$SIB, altro core=$B)" >&2; exit 1; }
declare -A CPUS=([libero]="" [core]="$A,$B" [smt]="$A,$SIB")

mkdir -p "$OUT"
{
  echo "date=$(date -Is)"; echo "host=$(hostname)"; echo "mojo=$("$MOJO" --version)"
  echo "cpu=$(lscpu | grep 'Model name' | sed 's/.*: *//')"; echo "nproc=$(nproc)"
  echo "repeats=$REPS messages=$M capacities=${CAPS[*]}"
  echo "cpus core=${CPUS[core]} smt=${CPUS[smt]}"
  sha256sum PWC_esterno/bench_spsc_1x1.mojo PWC_esterno/spsc_queue_raw.mojo PWC_esterno/pwc_channel.mojo MoStream/SPSC_queue_fastflow.mojo
} > "$OUT/metadata.txt"

"$MOJO" build -O3 -I . -I PWC_esterno PWC_esterno/bench_spsc_1x1.mojo -o "$OUT/bench_spsc" || exit 1

CSV="$OUT/results.csv"
echo "kind,capacity,messages,elapsed_ms,mmsg_s,ns_per_msg,ok,place,rep" > "$CSV"
"$OUT/bench_spsc" ff 1000000 1024 > /dev/null   # riscaldamento, scartato
N=${#KINDS[@]}
for cap in "${CAPS[@]}"; do
  for place in "${PLACES[@]}"; do
    if [ -n "${CPUS[$place]}" ]; then PIN=(taskset -c "${CPUS[$place]}"); else PIN=(); fi
    for rep in $(seq 1 "$REPS"); do
      k0=$(( (rep - 1) % N ))
      for i in $(seq 0 $((N - 1))); do
        kind=${KINDS[(k0 + i) % N]}
        line=$(timeout 120 "${PIN[@]}" "$OUT/bench_spsc" "$kind" $M "$cap" 2>&1 | tail -1)
        case $line in
          $kind,*) echo "$line,$place,$rep" | tee -a "$CSV" ;;
          *) echo "WARN $kind cap=$cap $place rep=$rep: $line" | tee -a "$OUT/errori.txt" >&2 ;;
        esac
      done
    done
  done
done
grep -c ',0,[a-z]*,[0-9]*$' "$CSV" | xargs -I{} echo "esecuzioni con messaggi fuori ordine: {}"
date -Is > "$OUT/COMPLETATO.txt"
echo DONE
