#!/bin/bash
# Campagna del benchmark bench_pwc.mojo: PWCChannel contro le code condivise Vyukov e Rigtorp.
# Per ogni configurazione P x C, lavoro W per messaggio e ripetizione esegue le tre code in ordine
# ruotato; circa 16 milioni di messaggi per esecuzione, capacità 1024 (quella di default di MoStream).
# Posizionamenti dei thread:
#   libero  nessun vincolo (come la campagna bench_20261203)
#   fisso   taskset su esattamente P+C CPU, prima un thread hardware per core fisico e solo quando
#           servono più di quanti sono i core fisici anche i gemelli hyperthread; il runtime Mojo
#           crea un worker per CPU, ma il sistema può ancora spostare i thread fra quelle CPU.
#   pin     le stesse P+C CPU, ma ognuna assegnata a un thread preciso: il benchmark fissa il
#           consumatore c alla CPU c-esima e il produttore p alla (C+p)-esima (sched_setaffinity).
# I posizionamenti da eseguire si scelgono con la variabile PLACES (default: libero fisso pin).
#
# Uso (dalla radice del repository):
#   MOJO=/opt/mojo/bin/mojo PWC_esterno/run_bench_pwc.sh <cartella_nuova> [ripetizioni]

set -u
OUT="$1"; REPS="${2:-5}"
MOJO="${MOJO:-mojo}"
KINDS=(pwc vyukov rigtorp)
CONFIGS=("1 1" "2 2" "4 4" "8 8" "12 12" "16 16" "24 24" "1 8" "8 1" "1 16" "16 1" "4 16" "16 4")
WORKS=(0 100)
read -r -a PLACES <<< "${PLACES:-libero fisso pin}"
TOTAL=16000000
CAP=1024

[ -f PWC_esterno/pwc_channel.mojo ] || { echo "avviare dalla radice del repository" >&2; exit 1; }
[ -e "$OUT" ] && { echo "$OUT esiste già" >&2; exit 1; }
# CPU in ordine: prima il primo thread hardware di ogni core fisico, poi gli altri.
PRIMARY=(); SECONDARY=()
for d in /sys/devices/system/cpu/cpu[0-9]*; do
  c=${d##*cpu}
  first=$(sed 's/[,-].*//' "$d/topology/thread_siblings_list")
  if [ "$c" = "$first" ]; then PRIMARY+=("$c"); else SECONDARY+=("$c"); fi
done
CPU_ORDER=($(printf '%s\n' "${PRIMARY[@]}" | sort -n) $(printf '%s\n' "${SECONDARY[@]}" | sort -n))
cpus_for() { local IFS=,; echo "${CPU_ORDER[*]:0:$1}"; }

mkdir -p "$OUT"
{
  echo "date=$(date -Is)"; echo "host=$(hostname)"; echo "mojo=$("$MOJO" --version)"
  echo "cpu=$(lscpu | grep 'Model name' | sed 's/.*: *//')"; echo "nproc=$(nproc)"
  echo "repeats=$REPS total_messages=$TOTAL capacity=$CAP works=${WORKS[*]} places=${PLACES[*]}"
  echo "cpu_order=${CPU_ORDER[*]}"
  sha256sum PWC_esterno/*.mojo MoStream/MPMC_queue.mojo MoStream/MPMC_queue_rigtorp.mojo MoStream/SPSC_queue_fastflow.mojo
} > "$OUT/metadata.txt"

"$MOJO" build -O3 -I . -I PWC_esterno PWC_esterno/bench_pwc.mojo -o "$OUT/bench_pwc" || exit 1

CSV="$OUT/results.csv"
echo "kind,P,C,M,capacity,W,elapsed_ms,messages,mmsg_s,ns_per_msg,ok,place,rep" > "$CSV"
"$OUT/bench_pwc" pwc 4 4 1000000 $CAP 0 > /dev/null   # riscaldamento, scartato
for place in "${PLACES[@]}"; do
 for w in "${WORKS[@]}"; do
  for cfg in "${CONFIGS[@]}"; do
    read -r p c <<< "$cfg"
    m=$((TOTAL / p))
    PIN=(); CPUARG=()
    case $place in
      fisso) PIN=(taskset -c "$(cpus_for $((p + c)))") ;;
      pin)   CPUARG=("$(cpus_for $((p + c)))") ;;
    esac
    for rep in $(seq 1 "$REPS"); do
      k0=$(( (rep - 1) % 3 ))
      for i in 0 1 2; do
        kind=${KINDS[(k0 + i) % 3]}
        line=$(timeout 300 "${PIN[@]}" "$OUT/bench_pwc" $kind $p $c $m $CAP $w "${CPUARG[@]}" 2>&1 | tail -1)
        case $line in
          $kind,*) echo "$line,$place,$rep" | tee -a "$CSV" ;;
          *) echo "WARN $kind $p $c W=$w $place rep=$rep: $line" | tee -a "$OUT/errori.txt" >&2 ;;
        esac
      done
    done
  done
 done
done
grep -c ',0,[a-z]*,[0-9]*$' "$CSV" | xargs -I{} echo "esecuzioni con somma di controllo sbagliata: {}"
date -Is > "$OUT/COMPLETATO.txt"
echo DONE
