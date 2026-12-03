#!/usr/bin/env bash

# Calvin micro-benchmark (Thomson et al., SIGMOD 2012, Section 6.2, Figure 5).
# The records are split into partitions, one per node of a data center (the
# machines of the paper), each with a small pool of "hot" records and a large
# pool of "cold" ones.  A single-partition transaction reads 10 records of its
# home partition, one of them hot; a multipartition transaction reads 5
# records, one of them hot, on each of 2 partitions.  It checks that the sum of
# their counters is non-negative, and if so increments each counter.  The
# contention index (CI) is the fraction of the hot records of a partition that
# a transaction accesses there, i.e. 1/(number of hot records per partition).
# As in Figure 5, the experiment considers low (CI=0.0001) and high (CI=0.01)
# contention, and 1M records per partition.
#
# The experiment has two phases (--phase; only the saturation one by default):
#  - saturation: at a fixed number of nodes per data center (--nodesperdc,
#    default: 1, i.e. 1 partition), on 5 data centers (3 with --test), for each
#    contention index, it plots the latency against the throughput.  By default
#    (rate mode) it follows docs/measuring-performance.md: it sweeps the offered
#    rate per site (YCSB -p target, multiplied by 1.5 at each step), with
#    enough long-lived client threads per site for the arrivals to stay open
#    within the SLA (--headroom), measures the latency from the intended send
#    time of each transaction (measurement.interval=both), and stops once the
#    system saturates: the --slo-pct latency at the worst site above --stop-ms
#    (default 5000), an achieved throughput under 90% of the offered rate, or
#    over 1% of failed transactions.  The SLA is applied to the results, not
#    to the sweep: for each bound of --slo (e.g. 1000,2000,3000), the SLA
#    throughput (that of the last rate before the first one breaking the
#    bound) is saved in results/calvin_ubench_sla.csv, and the plot shows
#    every bound.
#    With --clients (closed loop), it instead increases the number of clients
#    per site by a factor of 1.5 (as latency_throughput.sh does), and stops
#    once both latency and throughput degrade (the system is saturated).  The
#    number of clients of the peak throughput is saved in
#    results/calvin_ubench_peak.csv.
#    With --ramp (closed loop too), a single run per protocol and contention index goes through
#    the numbers of clients as stages (calvin.ramp of the workload, which runs
#    the first n threads in the stage of n clients), instead of one run each.
#  - scale: for each number of nodes per data center (--scale), contention
#    index and proportion of multipartition transactions (--mp), it runs the
#    SLA rate (in closed loop: the peak number of clients) of the saturation
#    phase, scaled by the number of nodes, and 1.5 times as much, to plot the throughput against the number of
#    nodes (Figure 5).
#
# The partitions of the workload follow the placement of the records by each
# system: Cassandra/Accord nodes own one token each (cassandra.fixed_tokens),
# usertable is split into one range per node for CockroachDB
# (cockroachdb.partitions), and Tiga shards the records by itself.

DIR=$(dirname "${BASH_SOURCE[0]}")

source ${DIR}/utils.sh
source ${DIR}/run_benchmarks.sh

usage() {
    echo "Usage: $0 [--dry-run] [--test] [--no-pull] [--phase=PHASE] [--protocols=LIST] [--nodesperdc=N]"
    echo "          [--ci=LIST] [--clients=LIST] [--max-clients=N] [--records=N] [--scale=LIST] [--mp=LIST]"
    echo "          [--scale-clients=N] [--check-invariant[=true|false]] [--ramp] [--ramp-step=S] [--ramp-skip=S] [--ramp-delay=S] [--pareto] [--latency=pN]"
    echo "          [--rates=LIST] [--min-rate=N] [--max-rate=N] [--slo=LIST] [--slo-pct=pN] [--stop-ms=MS] [--headroom=H] [--arrival=A]"
    echo "          [--scale-rate=N] [--repeat=N] [--duration-check=RATE]"
    echo "  --dry-run          Skip the experiment run; only parse existing data."
    echo "  --test             Small and short runs (20000 records per partition, 10s, 2 to 10"
    echo "                     clients/site, 1 and 2 nodes/DC), with containers right-sized to fit"
    echo "                     this machine."
    echo "  --no-pull          Use the local Docker images, without pulling them first."
    echo "  --phase=PHASE      saturation, scale or all (default: saturation)."
    echo "  --protocols=LIST   Override the list of protocols to run (comma-separated)."
    echo "  --nodesperdc=N     Nodes per DC of the saturation phase (default: 1, on 5 DCs; 3 with --test)."
    echo "  --ci=LIST          Contention indexes to run (comma-separated, default: 0.0001,0.01)."
    echo "  --rates=LIST       Offered rates per site (tx/s) of the saturation phase (comma-separated, default:"
    echo "                     --min-rate, multiplying by 1.5 up to --max-rate). The default rate mode: see above."
    echo "  --min-rate=N       First rate per site of the default sweep (default: 100, 10 with --test)."
    echo "  --max-rate=N       Largest rate per site of the default sweep (default: 6000, 200 with --test)."
    echo "  --slo=LIST         SLA bounds in ms on the --slo-pct latency at the worst site (comma-separated,"
    echo "                     default: calvin.slo_ms in exp.config, 1000). They are applied to the results only;"
    echo "                     the first one also sizes the threads (--headroom) and the scale phase."
    echo "  --slo-pct=pN       Percentile of the SLA (default: p99)."
    echo "  --stop-ms=MS       Stop the sweep once the --slo-pct latency at the worst site exceeds MS (default:"
    echo "                     calvin.stop_ms in exp.config, 5000), or the system saturates (see above)."
    echo "  --repeat=N         Rate mode: run each rate N times (default: 1); the sweep stops on the median of the"
    echo "                     repeats, and the plot shows their median with their range."
    echo "  --duration-check=RATE"
    echo "                     Rate mode: after the sweeps, run RATE tx/s per site --repeat times with twice the run"
    echo "                     length (maxexecutiontime), at the first contention index, on the same deployment, to"
    echo "                     check that the runs are long enough (logs in logs/calvin_ubench/duration)."
    echo "  --headroom=H       Threads per site = rate x H x the first SLA bound, capped at calvin.max_threads in"
    echo "                     exp.config (default: 3): the arrivals stay open up to H times that latency."
    echo "  --arrival=A        Arrivals of each thread, deterministic or poisson (default: openloop_arrival in"
    echo "                     exp.config, poisson)."
    echo "  --scale-rate=N     Rate per site and per node of the scale phase, instead of the SLA rate of the"
    echo "                     saturation phase."
    echo "  --clients=LIST     Closed loop: clients per site of the saturation phase (comma-separated; with"
    echo "                     --ramp or --max-clients alone, default: 16, 24, 36, ..., multiplying by 1.5 up to"
    echo "                     --max-clients)."
    echo "  --max-clients=N    Largest number of clients per site of the default sweep (default: 2048, 1024 with --ramp)."
    echo "  --records=N        Number of records per partition (default: 1000000)."
    echo "  --ramp             Saturation phase: sweep the numbers of clients (--clients, --max-clients) as the"
    echo "                     stages of one run per protocol and contention index, rather than one run each."
    echo "                     The sweep cannot stop early: it goes up to the largest number of clients."
    echo "  --ramp-step=S      Seconds per stage of --ramp (default: 30)."
    echo "  --ramp-delay=S     Seconds between the end of the warm-up and the start of the first stage, which all the"
    echo "                     clients start together (default: 30); it must cover their set-up."
    echo "  --pareto           Plot only the Pareto frontier of each curve, not every point (default: every point)."
    echo "  --latency=pN       Latency percentile of the saturation plot (default: p50 in closed loop, --slo-pct in"
    echo "                     rate mode, e.g. p99)."
    echo "  --ramp-skip=S      Seconds at the start of each stage left out of its results (default: 5)."
    echo "  --scale=LIST       Nodes per DC of the scale phase (comma-separated, default: 1,2,4)."
    echo "  --mp=LIST          Proportions of multipartition transactions of the scale phase"
    echo "                     (comma-separated, default: 0.1,1.0; the saturation phase uses the first)."
    echo "  --scale-clients=N  Clients per site and per node of the scale phase, instead of the peak"
    echo "                     of the saturation phase."
    echo "  --check-invariant  Read the records of each transaction and check that the sum of their"
    echo "                     counters is non-negative before incrementing them (default:"
    echo "                     calvin.checkinvariant in exp.config, false). Skips swiftpaxos-janus,"
    echo "                     which cannot evaluate the check."
}

dry_run=0
test_run=0
no_pull=0
phase="saturation"
protocols_override=""
nodesperdc_override=""
ci_override=""
clients_override=""
max_clients_override=""
records_override=""
scale_override=""
mp_override=""
scale_clients=""
ramp=0
ramp_step=30
ramp_skip=5
ramp_delay=30
pareto=0
latency=""
rates_override=""
min_rate_override=""
max_rate_override=""
slo_ms=$(config calvin.slo_ms)
slo_ms=${slo_ms:-1000}
stop_ms=$(config calvin.stop_ms)
stop_ms=${stop_ms:-5000}
slo_pct=p99
headroom=3
arrival=$(config openloop_arrival)
arrival=${arrival:-poisson}
scale_rate=""
repeat=1
duration_check=""
check_invariant=$(config calvin.checkinvariant)
for arg in "$@"; do
    case "$arg" in
        --dry-run)
            dry_run=1
            ;;
        --test)
            test_run=1
            ;;
        --no-pull)
            no_pull=1
            ;;
        --phase=*)
            phase="${arg#*=}"
            ;;
        --protocols=*)
            protocols_override=$(echo "${arg#*=}" | tr ',' ' ')
            ;;
        --nodesperdc=*|--nodes-per-dc=*)
            nodesperdc_override="${arg#*=}"
            ;;
        --ci=*)
            ci_override=$(echo "${arg#*=}" | tr ',' ' ')
            ;;
        --clients=*)
            clients_override=$(echo "${arg#*=}" | tr ',' ' ')
            ;;
        --max-clients=*)
            max_clients_override="${arg#*=}"
            ;;
        --records=*)
            records_override="${arg#*=}"
            ;;
        --scale=*)
            scale_override=$(echo "${arg#*=}" | tr ',' ' ')
            ;;
        --mp=*)
            mp_override=$(echo "${arg#*=}" | tr ',' ' ')
            ;;
        --scale-clients=*)
            scale_clients="${arg#*=}"
            ;;
        --ramp)
            ramp=1
            ;;
        --ramp-step=*)
            ramp_step="${arg#*=}"
            ;;
        --ramp-skip=*)
            ramp_skip="${arg#*=}"
            ;;
        --pareto|-pareto)
            pareto=1
            ;;
        --latency=*)
            latency="${arg#*=}"
            ;;
        --ramp-delay=*)
            ramp_delay="${arg#*=}"
            ;;
        --rates=*)
            rates_override=$(echo "${arg#*=}" | tr ',' ' ')
            ;;
        --min-rate=*)
            min_rate_override="${arg#*=}"
            ;;
        --max-rate=*)
            max_rate_override="${arg#*=}"
            ;;
        --slo=*)
            slo_ms="${arg#*=}"
            ;;
        --stop-ms=*)
            stop_ms="${arg#*=}"
            ;;
        --slo-pct=*)
            slo_pct="${arg#*=}"
            ;;
        --headroom=*)
            headroom="${arg#*=}"
            ;;
        --arrival=*)
            arrival="${arg#*=}"
            ;;
        --scale-rate=*)
            scale_rate="${arg#*=}"
            ;;
        --repeat=*)
            repeat="${arg#*=}"
            ;;
        --duration-check=*)
            duration_check="${arg#*=}"
            ;;
        --check-invariant)
            check_invariant=true
            ;;
        --check-invariant=*)
            check_invariant="${arg#*=}"
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown parameter: $arg"
            usage
            exit 1
            ;;
    esac
done

case "${phase}" in
    saturation|scale|all) ;;
    *)
        echo "Unknown phase: ${phase}"
        usage
        exit 1
        ;;
esac

# Rate mode (the default) unless the closed loop is asked for
rate_mode=1
if [ -n "${clients_override}" ] || [ -n "${max_clients_override}" ] || [ "${ramp}" -eq 1 ] || [ -n "${scale_clients}" ]; then
    rate_mode=0
fi
if [ "${rate_mode}" -eq 0 ] && { [ -n "${rates_override}" ] || [ -n "${min_rate_override}" ] || [ -n "${max_rate_override}" ] || [ -n "${scale_rate}" ]; }; then
    echo "The rate options (--rates, --min-rate, --max-rate, --scale-rate) cannot go with the closed-loop ones"
    echo "(--clients, --max-clients, --ramp, --scale-clients)"
    usage
    exit 1
fi
case "${arrival}" in
    deterministic|poisson) ;;
    *)
        echo "Invalid --arrival / openloop_arrival: ${arrival} (deterministic or poisson)"
        usage
        exit 1
        ;;
esac
# The SLA bounds (--slo=LIST); the first one sizes the threads and the scale phase
slo_list=$(echo "${slo_ms}" | tr ',' ' ')
slo_ms=$(echo ${slo_list} | awk '{print $1}')
for b in ${slo_list} ${stop_ms}; do
    if ! [[ "${b}" =~ ^[0-9]+$ ]]; then
        echo "Invalid --slo / --stop-ms bound: ${b} (ms)"
        usage
        exit 1
    fi
done
if ! [[ "${slo_pct}" =~ ^p([1-9][0-9]?|100)$ ]]; then
    echo "Invalid --slo-pct: ${slo_pct} (p1 to p100)"
    usage
    exit 1
fi
# The plot shows the percentile of the SLA in rate mode, the median otherwise
if [ -z "${latency}" ]; then
    if [ "${rate_mode}" -eq 1 ]; then latency=${slo_pct}; else latency=p50; fi
fi

check_invariant=${check_invariant:-false}
case "${check_invariant}" in
    true|false) ;;
    *)
        echo "Invalid --check-invariant / calvin.checkinvariant: ${check_invariant} (true or false)"
        usage
        exit 1
        ;;
esac

SATURATION_LOGDIR=${LOGDIR}/calvin_ubench
SCALE_LOGDIR=${LOGDIR}/calvin_ubench/scale
DURATION_LOGDIR=${LOGDIR}/calvin_ubench/duration
PEAK_FILE=${RESULTSDIR}/calvin_ubench_peak.csv
SLA_FILE=${RESULTSDIR}/calvin_ubench_sla.csv
mkdir -p ${SATURATION_LOGDIR} ${SCALE_LOGDIR} ${DURATION_LOGDIR}
mkdir -p ${RESULTSDIR}

workload_type="site.ycsb.workloads.CalvinWorkload"
workload="calvin"
# The transactional systems whose YCSB client executes the transaction atomically
protocols="accord cockroachdb-opt tiga swiftpaxos-janus"
if [ -n "$protocols_override" ]; then
    protocols="$protocols_override"
fi
# The writes of a one-shot transaction cannot depend on its reads: with the
# check, the YCSB client of Janus reports every transaction as not implemented.
if [ "${check_invariant}" == "true" ]; then
    for p in ${protocols}; do
        [[ "$p" == swiftpaxos-* ]] && log "Skipping ${p}: it cannot check the invariant (--check-invariant)"
    done
    protocols=$(for p in ${protocols}; do [[ "$p" == swiftpaxos-* ]] || echo "$p"; done | tr '\n' ' ')
fi
log "Calvin micro-benchmark: invariant check ${check_invariant}"

# Parameters of the Calvin paper: 10 records per transaction, one of them hot
# per partition (calvin.txnsize and calvin.hotfraction keep the defaults of the
# workload), a contention index of 0.0001 (low) or 0.01 (high), 1M records per
# partition, 10% or 100% multipartition transactions spanning 2 partitions.
ci_values="0.0001 0.01"
mp_values="0.1 1.0"
scale_values="1 2 4"
# The number of clients per site starts at min_clients and is multiplied by 1.5
# up to max_clients, unless --clients gives the list explicitly.
min_clients=16
max_clients=2048
client_counts=""
# Rate mode: the offered rate per site starts at min_rate and is multiplied by
# 1.5 up to max_rate, unless --rates gives the list explicitly.
min_rate=100
max_rate=6000
rate_values=""
# Most client threads per site; past it the arrivals close before the SLA
max_threads=$(config calvin.max_threads)
max_threads=${max_threads:-4096}
records=1000000
dcs=5
replication_factor=${dcs}
ops_per_thread=0

original_machine=$(config machine)
original_maxexecutiontime=$(config maxexecutiontime)
original_fix_lh=$(config "cockroachdb.fix_lease_holder")
original_nodesperdc=$(config "nodesperdc")
original_fixed_tokens=$(config "cassandra.fixed_tokens")
original_crdb_partitions=$(config "cockroachdb.partitions")

# Sets <key> to <value> in exp.config, adding it when missing.
set_config() {
    local key=$1 value=$2
    local pattern="^${key//./\\.}="
    if grep -q "${pattern}" "${CONFIG_FILE}"; then
        sed -i "s/${pattern}.*/${key}=${value}/" "${CONFIG_FILE}"
    else
        echo "${key}=${value}" >> "${CONFIG_FILE}"
    fi
}

restore_settings() {
    set_config machine "${original_machine}"
    set_config maxexecutiontime "${original_maxexecutiontime}"
    set_config cockroachdb.fix_lease_holder "${original_fix_lh}"
    set_config nodesperdc "${original_nodesperdc}"
    set_config cassandra.fixed_tokens "${original_fixed_tokens:-0}"
    set_config cockroachdb.partitions "${original_crdb_partitions:-0}"
}
trap restore_settings EXIT

# 1 node, hence 1 partition, per DC, with and without --test
saturation_nodesperdc=${nodesperdc_override:-1}

if [ "$test_run" -eq 1 ]; then
    dcs=3
    replication_factor=${dcs}
    # The hot pool of a partition has 1/CI = 10000 records at CI=0.0001, and
    # its cold pool must still provide 9 records per transaction.
    records=20000
    WARMUP_EXECUTION_TIME=0
    min_clients=2
    max_clients=10
    min_rate=10
    max_rate=200
    scale_values="1 2"
    set_config maxexecutiontime 10
fi

[ -n "$ci_override" ] && ci_values="$ci_override"
[ -n "$mp_override" ] && mp_values="$mp_override"
[ -n "$scale_override" ] && scale_values="$scale_override"
[ -n "$clients_override" ] && client_counts="$clients_override"
# A ramp cannot stop at saturation, and its threads all exist from the start
[ "$ramp" -eq 1 ] && [ "$test_run" -eq 0 ] && max_clients=1024
[ -n "$max_clients_override" ] && max_clients="$max_clients_override"
if [ -z "$client_counts" ]; then
    c=${min_clients}
    while [ ${c} -le ${max_clients} ]; do
        client_counts="${client_counts} ${c}"
        c=$(( (c * 3 + 1) / 2 ))
    done
fi
[ -n "$min_rate_override" ] && min_rate="$min_rate_override"
[ -n "$max_rate_override" ] && max_rate="$max_rate_override"
rate_values="${rates_override}"
if [ -z "$rate_values" ]; then
    r=${min_rate}
    while [ ${r} -le ${max_rate} ]; do
        rate_values="${rate_values} ${r}"
        r=$(( (r * 3 + 1) / 2 ))
    done
fi
[ -n "$records_override" ] && records="$records_override"
if [ "${rate_mode}" -eq 1 ]; then
    log "Rate mode: rates per site ${rate_values# }; SLA ${slo_pct} <= $(echo ${slo_list} | sed 's/ /, /g')ms at the worst site; stop beyond ${stop_ms}ms; ${arrival} arrivals; headroom ${headroom}"
fi
saturation_mp=$(echo ${mp_values} | awk '{print $1}')

maxexecutiontime=$(config maxexecutiontime)

# Prints the throughput (tx/s), summed over the data centers, and the average
# latency (ms), averaged over the data centers, of the run logged in $1.
global_tput_latency() {
    local output_file=$1
    local total_tput=0 total_latency=0 dc_count=0
    for i in $(seq 1 ${dcs}); do
        local dc dc_file dc_tput dc_lat
        dc=$(get_location ${i} ${LOCATIONS_FILE})
        dc_file="${output_file%.dat}_${dc}.dat"
        [ -f "${dc_file}" ] || continue
        dc_tput=$(awk -F',' '/^\[OVERALL\], Throughput\(ops\/sec\),/{t=$3; gsub(/[[:space:]]/,"",t); print int(t+0.5); exit}' "${dc_file}")
        dc_lat=$(grep -v CLEANUP "${dc_file}" | grep -v FAILED | awk -F',' '/AverageLatency\(us\)/{lat=$3; gsub(/[[:space:]]/,"",lat); if(lat+0>max) max=lat+0} END{print int(max/1000)}')
        total_tput=$(( total_tput + ${dc_tput:-0} ))
        total_latency=$(( total_latency + ${dc_lat:-0} ))
        dc_count=$(( dc_count + 1 ))
    done
    if [ "${dc_count}" -gt 0 ]; then
        echo "${total_tput} $(( total_latency / dc_count ))"
    else
        echo "0 0"
    fi
}

# The client threads per site for an offered rate of $1 tx/s per site: enough
# for each thread to stay idle (thinking) up to headroom times the SLA latency,
# so that the arrivals stay open (no coordinated omission) while the SLA holds.
threads_for() {
    local rate=$1
    local n=$(( (rate * headroom * slo_ms + 999) / 1000 ))
    [ "${n}" -lt 1 ] && n=1
    if [ "${n}" -gt "${max_threads}" ]; then
        log "Capping the threads at ${max_threads} for ${rate} tx/s per site (calvin.max_threads): the arrivals close beyond $(( max_threads * 1000 / rate ))ms of latency"
        n=${max_threads}
    fi
    echo ${n}
}

# Prints, for the rate-mode run logged in $1: the throughput (tx/s) summed over
# the data centers, the worst ${slo_pct} latency (ms) of the data centers,
# measured from the intended start time, and the failed transactions (%).
sla_check() {
    local output_file=$1
    local pct=${slo_pct#p}
    local files=()
    for i in $(seq 1 ${dcs}); do
        local f="${output_file%.dat}_$(get_location ${i} ${LOCATIONS_FILE}).dat"
        [ -f "${f}" ] && files+=("${f}")
    done
    # A site without a log did not run: the SLA cannot hold
    if [ ${#files[@]} -lt ${dcs} ]; then
        echo "0 999999 100"
        return
    fi
    awk -F',' -v pct="${pct}" '
        function num(x) { gsub(/[[:space:]]/, "", x); return x + 0 }
        FNR == 1 { file++ }
        /^\[OVERALL\], Throughput\(ops\/sec\),/ { tput += num($3) }
        $1 == "[Intended-TX-READMODIFYWRITE]" && $2 ~ "^ " pct "thPercentileLatency" {
            v = num($3); if (v > worst) worst = v; seen[file] = 1
        }
        $1 == "[TX-READMODIFYWRITE]" && $2 ~ /Operations/ { ok += num($3) }
        $1 == "[TX-READMODIFYWRITE-FAILED]" && $2 ~ /Operations/ { failed += num($3) }
        END {
            # A data center without the intended latency did not run: fail the check
            for (f = 1; f <= file; f++) if (!(f in seen)) worst = 1e12
            printf "%d %d %.2f\n", tput + 0.5, worst / 1000, (ok + failed > 0 ? 100 * failed / (ok + failed) : 100)
        }' "${files[@]}"
}

# The partitioner of the Calvin workload matching how protocol $1 places the
# records on the nodes of a data center.
calvin_partitioner() {
    case "$1" in
        accord|cassandra-*|paxos|quorum|one) echo "murmur3" ;;
        cockroachdb*) echo "range" ;;
        tiga*|calvin|detock) echo "tiga" ;;
        swiftpaxos-janus) echo "swiftpaxos" ;;
        *) echo "mod" ;;
    esac
}

# Prepares exp.config to deploy protocol $1 with $2 nodes per data center.
configure_deployment() {
    local proto=$1 npd=$2
    if [[ "$proto" == "cockroachdb-opt" ]]; then
        set_config cockroachdb.fix_lease_holder true
    elif [[ "$proto" == "cockroachdb-bad" ]]; then
        set_config cockroachdb.fix_lease_holder bad
    else
        set_config cockroachdb.fix_lease_holder false
    fi
    set_config nodesperdc "${npd}"
    # One token, or one range, per node: the records of partition k are on the
    # k-th node of each data center
    if [ "${npd}" -gt 1 ]; then
        set_config cassandra.fixed_tokens 1
        set_config cockroachdb.partitions "${npd}"
    else
        set_config cassandra.fixed_tokens "${original_fixed_tokens:-0}"
        set_config cockroachdb.partitions 0
    fi
    if [ "$test_run" -eq 1 ]; then
        compute_test_machine "${dcs}" "${npd}"
    fi
}

# Runs protocol $1 with $2 nodes per data center, contention index $3, a
# proportion $4 of multipartition transactions and $5 clients per site, logging
# in directory $6; the first run of a deployment ($7=1) creates and loads it.
# With $8, each site offers $8 tx/s (YCSB -p target, i.e. per client process),
# with ${arrival} arrivals, and latencies are also measured from the intended
# start times.
# Sets run_tput and run_latency to the throughput and latency of the run, and run_output_file to its log;
# with a rate, also sla_tput, sla_latency and sla_failed (sla_check).
run_calvin() {
    local proto=$1 npd=$2 ci=$3 mp=$4 clients=$5 logdir=$6 create=$7 rate=${8:-}
    local ts output_file
    local rate_opts=()
    if [ -n "${rate}" ]; then
        rate_opts=(-p target=${rate} -p target.arrival=${arrival} -p measurement.interval=both)
    fi
    ts=$(date +%Y%m%d%H%M%S%N)
    output_file="${logdir}/${proto}_${dcs}_${workload}_${ts}.dat"
    run_benchmark ${proto} ${clients} ${dcs} ${replication_factor} ${workload_type} ${workload} \
        $((records * npd)) $((clients * ops_per_thread)) ${output_file} ${create} 0 \
        -p calvin.contentionindex=${ci} \
        -p calvin.partitions=${npd} \
        -p calvin.partitioner=$(calvin_partitioner ${proto}) \
        -p calvin.mpproportion=${mp} \
        -p calvin.checkinvariant=${check_invariant} \
        -p maxexecutiontime=${maxexecutiontime} \
        "${rate_opts[@]}" "${run_calvin_extra[@]}"
    run_output_file=${output_file}
    read -r run_tput run_latency <<< "$(global_tput_latency ${output_file})"
    if [ -n "${rate}" ]; then
        read -r sla_tput sla_latency sla_failed <<< "$(sla_check ${output_file})"
    fi
}

# The median of each column of the lines on stdin (numbers separated by spaces); the lower median for
# an even count.
median_of_columns() {
    python3 -c '
import sys
rows = [l.split() for l in sys.stdin if l.strip()]
cols = list(zip(*rows))
def med(c):
    v = sorted(float(x) for x in c)
    return v[(len(v) - 1) // 2]
print("%d %d %.2f" % (med(cols[0]), med(cols[1]), med(cols[2])))
'
}

# Runs rate $3 tx/s per site of protocol $1 at contention index $2, --repeat times, with twice the run
# length, in DURATION_LOGDIR, on the current deployment.
duration_check_runs() {
    local p=$1 ci=$2 rate=$3
    local saved=${maxexecutiontime}
    maxexecutiontime=$(( 2 * saved ))
    local threads
    threads=$(threads_for ${rate})
    for r in $(seq 1 ${repeat}); do
        run_calvin ${p} ${saturation_nodesperdc} ${ci} ${saturation_mp} ${threads} ${DURATION_LOGDIR} 0 ${rate}
        log "Duration check ${p} (CI=${ci}, ${rate} tx/s/site, ${maxexecutiontime}s, run ${r}/${repeat}): ${sla_tput}/$(( rate * dcs )) tx/s, worst ${slo_pct} ${sla_latency}ms, ${sla_failed}% failed"
    done
    maxexecutiontime=${saved}
}

# The saturation phase of protocol $1 at contention index $2 in rate mode,
# creating the deployment first if $3=1.
rate_sweep() {
    local p=$1 ci=$2 create=$3
    # Per SLA bound: the last rate meeting it, until the first one breaking it
    local -A best_rate=() best_threads=() best_tput=() best_latency=() broken=()
    local b
    for b in ${slo_list}; do
        best_rate[$b]=0; best_threads[$b]=0; best_tput[$b]=0; best_latency[$b]=0; broken[$b]=0
    done
    for rate in ${rate_values}
    do
        local threads
        threads=$(threads_for ${rate})
        local offered=$(( rate * dcs ))
        local results=()
        for r in $(seq 1 ${repeat}); do
            run_calvin ${p} ${saturation_nodesperdc} ${ci} ${saturation_mp} ${threads} ${SATURATION_LOGDIR} ${create} ${rate}
            create=0
            log "Rate ${p} (CI=${ci}, ${rate} tx/s/site, ${threads} threads/site, run ${r}/${repeat}): ${sla_tput}/${offered} tx/s, worst ${slo_pct} ${sla_latency}ms, ${sla_failed}% failed"
            results+=("${sla_tput} ${sla_latency} ${sla_failed}")
        done
        # The median of the repeats, per metric
        read -r sla_tput sla_latency sla_failed <<< "$(printf '%s\n' "${results[@]}" | median_of_columns)"
        [ "${repeat}" -gt 1 ] && log "Median of ${p} (CI=${ci}, ${rate} tx/s/site): ${sla_tput}/${offered} tx/s, worst ${slo_pct} ${sla_latency}ms, ${sla_failed}% failed"
        local why="" saturated=0
        if [ $(( sla_tput * 10 )) -lt $(( offered * 9 )) ] || awk -v f="${sla_failed}" 'BEGIN{exit !(f > 1)}'; then
            saturated=1
        fi
        for b in ${slo_list}; do
            if [ "${broken[$b]}" -eq 0 ]; then
                if [ "${saturated}" -eq 0 ] && [ "${sla_latency}" -le "${b}" ]; then
                    best_rate[$b]=${rate}; best_threads[$b]=${threads}; best_tput[$b]=${sla_tput}; best_latency[$b]=${sla_latency}
                else
                    broken[$b]=1
                fi
            fi
        done
        if [ "${sla_latency}" -gt "${stop_ms}" ]; then
            why="worst ${slo_pct} ${sla_latency}ms > ${stop_ms}ms"
        elif [ $(( sla_tput * 10 )) -lt $(( offered * 9 )) ]; then
            why="throughput ${sla_tput} tx/s < 90% of the offered ${offered} tx/s"
        elif awk -v f="${sla_failed}" 'BEGIN{exit !(f > 1)}'; then
            why="${sla_failed}% failed transactions > 1%"
        fi
        if [ -n "${why}" ]; then
            log "Saturated: ${p} (CI=${ci}) at ${rate} tx/s per site: ${why}, stopping the sweep"
            break
        fi
    done
    for b in ${slo_list}; do
        log "SLA throughput of ${p} (CI=${ci}, ${saturation_nodesperdc} node(s)/DC, ${slo_pct} <= ${b}ms): ${best_tput[$b]} tx/s at ${best_rate[$b]} tx/s per site (${slo_pct} ${best_latency[$b]}ms)"
        echo "${p},${ci},${b},${best_rate[$b]},${best_threads[$b]},${best_tput[$b]},${best_latency[$b]}" >> ${SLA_FILE}
    done
}

# Extra arguments of the YCSB run of run_calvin (the ramp)
run_calvin_extra=()

# The saturation phase of protocol $1 with --ramp: one run per contention index
# whose stages are the numbers of clients per site, instead of one run each.
ramp_run() {
    local p=$1 ci=$2 create=$3
    local list max stages
    list=$(echo ${client_counts} | tr ' ' ',')
    max=$(echo ${client_counts} | tr ' ' '\n' | tail -1)
    stages=$(echo ${client_counts} | wc -w)
    local saved_maxexecutiontime=${maxexecutiontime}
    # The run's clock starts before the first stage does (ramp_delay, the set-up of the clients): the stages, that
    # delay, and one more step of margin
    maxexecutiontime=$(( stages * ramp_step + ramp_delay + ramp_step ))
    # The ramp outlasts the default timeout on a stuck client (ycsb.client.timeout): allow for the
    # warm-up and the run, plus the usual margin
    local margin
    margin=$(config ycsb.client.timeout)
    export YCSB_CLIENT_TIMEOUT=$(( maxexecutiontime + $(warmup_execution_time) + ${margin:-300} ))
    export YCSB_RAMP_DELAY=${ramp_delay}
    run_calvin_extra=(-p calvin.ramp=${list} -p calvin.rampstep=${ramp_step} -p calvin.rampskip=${ramp_skip})
    # The run is bounded by maxexecutiontime (ops_per_thread is 0: no operation count)
    run_calvin ${p} ${saturation_nodesperdc} ${ci} ${saturation_mp} ${max} ${SATURATION_LOGDIR} ${create}
    run_calvin_extra=()
    unset YCSB_CLIENT_TIMEOUT YCSB_RAMP_DELAY
    maxexecutiontime=${saved_maxexecutiontime}
}

saturation_phase() {
    if [ "${rate_mode}" -eq 1 ]; then
        echo "protocol,ci,slo_ms,rate,threads,tput,${slo_pct}_ms" > ${SLA_FILE}
    else
        echo "protocol,ci,clients,tput" > ${PEAK_FILE}
    fi
    for p in ${protocols}
    do
        rm -f ${SATURATION_LOGDIR}/*${p}*
        [ -n "${duration_check}" ] && rm -f ${DURATION_LOGDIR}/*${p}*
        configure_deployment ${p} ${saturation_nodesperdc}

        # The data set does not depend on the contention index nor on the
        # number of clients: deploy and load it once per protocol.
        do_create_and_load=1
        for ci in ${ci_values}
        do
            prev_latency=-1
            prev_throughput=-1
            peak_clients=0
            peak_throughput=-1
            if [ "${rate_mode}" -eq 1 ]; then
                rate_sweep ${p} ${ci} ${do_create_and_load}
                do_create_and_load=0
                continue
            fi
            if [ "${ramp}" -eq 1 ]; then
                ramp_run ${p} ${ci} ${do_create_and_load}
                do_create_and_load=0
                local dc_files=()
                for i in $(seq 1 ${dcs}); do
                    dc_files+=("${run_output_file%.dat}_$(get_location ${i} ${LOCATIONS_FILE}).dat")
                done
                # The stages of the run, summed over the data centers
                while read -r stage clients tput latency; do
                    log "Ramp ${p} (CI=${ci}, ${clients} clients/site): ${tput} tx/s, median ${latency}ms"
                    if [ "${tput}" -gt "${peak_throughput}" ]; then
                        peak_throughput=${tput}
                        peak_clients=${clients}
                    fi
                done < <(python3 ${DIR}/ramp_to_csv.py --summary "${dc_files[@]}")
                log "Peak of ${p} (CI=${ci}, ${saturation_nodesperdc} node(s)/DC): ${peak_throughput} tx/s with ${peak_clients} clients/site"
                echo "${p},${ci},${peak_clients},${peak_throughput}" >> ${PEAK_FILE}
                continue
            fi
            for clients in ${client_counts}
            do
                run_calvin ${p} ${saturation_nodesperdc} ${ci} ${saturation_mp} ${clients} ${SATURATION_LOGDIR} ${do_create_and_load}
                do_create_and_load=0
                tput=${run_tput}
                latency=${run_latency}

                if [ "${tput}" -gt "${peak_throughput}" ]; then
                    peak_throughput=${tput}
                    peak_clients=${clients}
                fi

                # Stop when both latency and throughput degrade wrt. the previous
                # number of clients (Pareto front)
                if [ "${prev_latency}" -ge 0 ] && [ "${latency}" -gt "${prev_latency}" ] && [ "${tput}" -lt "${prev_throughput}" ]; then
                    log "Pareto front reached for ${p} (CI=${ci}): latency ${latency}ms > ${prev_latency}ms and throughput ${tput} < ${prev_throughput} tx/s, stopping client increase"
                    break
                fi
                prev_latency=${latency}
                prev_throughput=${tput}
            done
            log "Peak of ${p} (CI=${ci}, ${saturation_nodesperdc} node(s)/DC): ${peak_throughput} tx/s with ${peak_clients} clients/site"
            echo "${p},${ci},${peak_clients},${peak_throughput}" >> ${PEAK_FILE}
        done
        if [ "${rate_mode}" -eq 1 ] && [ -n "${duration_check}" ]; then
            duration_check_runs ${p} $(echo ${ci_values} | awk '{print $1}') ${duration_check}
        fi

        stop_benchmark ${p} ${dcs}
    done
}

# The clients per site of the scale phase for protocol $1, contention index $2
# and $3 nodes per data center: the peak of the saturation phase, scaled by
# the number of nodes.
scale_clients_for() {
    local proto=$1 ci=$2 npd=$3
    local per_node
    if [ -n "${scale_clients}" ]; then
        per_node=${scale_clients}
    else
        local peak
        peak=$(awk -F',' -v p="${proto}" -v ci="${ci}" '$1 == p && $2 + 0 == ci + 0 {print $3}' ${PEAK_FILE} 2>/dev/null | tail -1)
        if [ -z "${peak}" ] || [ "${peak}" -le 0 ]; then
            error "No peak number of clients for ${proto} (CI=${ci}) in ${PEAK_FILE}: run the saturation phase or pass --scale-clients"
            exit 1
        fi
        per_node=$(( (peak + saturation_nodesperdc - 1) / saturation_nodesperdc ))
    fi
    echo $(( per_node * npd ))
}

# The rate per site of the scale phase for protocol $1, contention index $2 and
# $3 nodes per data center: the SLA rate of the saturation phase, scaled by the
# number of nodes.
scale_rate_for() {
    local proto=$1 ci=$2 npd=$3
    local per_node
    if [ -n "${scale_rate}" ]; then
        per_node=${scale_rate}
    else
        local sla
        sla=$(awk -F',' -v p="${proto}" -v ci="${ci}" -v slo="${slo_ms}" '$1 == p && $2 + 0 == ci + 0 && $3 == slo {print $4}' ${SLA_FILE} 2>/dev/null | tail -1)
        if [ -z "${sla}" ] || [ "${sla}" -le 0 ]; then
            error "No SLA rate for ${proto} (CI=${ci}, ${slo_ms}ms) in ${SLA_FILE}: run the saturation phase or pass --scale-rate"
            exit 1
        fi
        per_node=$(( (sla + saturation_nodesperdc - 1) / saturation_nodesperdc ))
    fi
    echo $(( per_node * npd ))
}

scale_phase() {
    for p in ${protocols}
    do
        if [[ "$p" == swiftpaxos* && "$p" != swiftpaxos-janus ]]; then
            log "Skipping ${p} in the scale phase (a single node per DC)"
            continue
        fi
        rm -f ${SCALE_LOGDIR}/*${p}*
        for npd in ${scale_values}
        do
            configure_deployment ${p} ${npd}
            do_create_and_load=1
            for ci in ${ci_values}
            do
                for mp in ${mp_values}
                do
                    if [ "${rate_mode}" -eq 1 ]; then
                        base=$(scale_rate_for ${p} ${ci} ${npd}) || exit 1
                        for rate in ${base} $(( (base * 3 + 1) / 2 ))
                        do
                            threads=$(threads_for ${rate})
                            run_calvin ${p} ${npd} ${ci} ${mp} ${threads} ${SCALE_LOGDIR} ${do_create_and_load} ${rate}
                            do_create_and_load=0
                            log "Scale ${p} (CI=${ci}, mp=${mp}, ${npd} node(s)/DC, ${rate} tx/s/site, ${threads} threads/site): ${sla_tput} tx/s, worst ${slo_pct} ${sla_latency}ms"
                        done
                    else
                        base=$(scale_clients_for ${p} ${ci} ${npd}) || exit 1
                        for clients in ${base} $(( (base * 3 + 1) / 2 ))
                        do
                            run_calvin ${p} ${npd} ${ci} ${mp} ${clients} ${SCALE_LOGDIR} ${do_create_and_load}
                            do_create_and_load=0
                            log "Scale ${p} (CI=${ci}, mp=${mp}, ${npd} node(s)/DC, ${clients} clients/site): ${run_tput} tx/s, ${run_latency}ms"
                        done
                    fi
                    # Without multipartition transactions, a single partition
                    # gives the same run whatever the proportion
                    [ "${npd}" -eq 1 ] && break
                done
            done
            stop_benchmark ${p} ${dcs}
        done
    done
}

if [ "$dry_run" -eq 0 ]; then
    [ "$no_pull" -eq 0 ] && pull_images
    if [ "${phase}" != "scale" ]; then
        saturation_phase
    fi
    if [ "${phase}" != "saturation" ]; then
        scale_phase
    fi
fi

debug "Parsing results..."
# The logs of a ramp (calvin.ramp) hold one result per stage ([RAMP] lines), the others one per run: parse
# each kind with its parser, whether or not this invocation has --ramp (it may only re-parse, with --dry-run)
ramp_logs=$(grep -l '^\[RAMP\]' ${SATURATION_LOGDIR}/*.dat 2>/dev/null)
other_logs=$(ls ${SATURATION_LOGDIR}/*.dat 2>/dev/null | grep -v -x -F -f <(echo "${ramp_logs}" | sed '/^$/d') )
{
    ${DIR}/parse_ycsb_to_csv.sh ${other_logs}
    [ -n "${ramp_logs}" ] && python3 ${DIR}/ramp_to_csv.py ${ramp_logs} | tail -n +2
} > ${RESULTSDIR}/calvin_ubench.csv
${DIR}/parse_ycsb_to_csv.sh \
    $(ls ${SCALE_LOGDIR}/*.dat 2>/dev/null) \
    > ${RESULTSDIR}/calvin_ubench_scale.csv

debug "Plotting..."
# The number of records loaded (YCSB's recordcount, over all the partitions),
# for the caption, when every saturation run used the same one
record_counts=$(grep -ohs -m1 'recordcount=[0-9]*' ${SATURATION_LOGDIR}/*.dat | sort -u)
[ "$(echo "${record_counts}" | grep -c .)" -eq 1 ] && records_arg="--records=${record_counts#*=}"
# The SLA of a rate sweep, for its line on the plot and the caption (from the
# logs, so that --dry-run plots it too)
slo_args=""
if grep -qs -m1 'Intended-TX-READMODIFYWRITE' ${SATURATION_LOGDIR}/*.dat; then
    arrivals=$(grep -ohs -m1 'target\.arrival=[a-z]*' ${SATURATION_LOGDIR}/*.dat | sort -u)
    slo_args="--slo=$(echo ${slo_list} | tr ' ' ',') --slo-pct=${slo_pct}"
    [ "$(echo "${arrivals}" | grep -c .)" -eq 1 ] && slo_args+=" --arrival=${arrivals#*=}"
fi
python3 ${DIR}/calvin_ubench.py $([ "${pareto}" -eq 1 ] && echo --pareto) --latency=${latency} ${records_arg} ${slo_args} ${RESULTSDIR}/calvin_ubench.csv ${RESULTSDIR}/calvin_ubench.tex \
    ${RESULTSDIR}/calvin_ubench_scale.csv ${RESULTSDIR}/calvin_ubench_scale.tex

for job in calvin_ubench calvin_ubench_scale; do
    [ -f "${RESULTSDIR}/${job}.tex" ] || continue
    pdflatex -interaction nonstopmode -jobname=${job} -output-directory=${RESULTSDIR} \
    "\documentclass{article}\
 \usepackage{pgfplots}\
 \usepackage{tikz}\
 \usepackage{amssymb}\
 \usepackage{wasysym}\
 \usepackage{xspace}\
 \newcommand{\Accord}{\textsc{Entente}\xspace}\
 \usetikzlibrary{decorations.pathreplacing,positioning,automata,calc}\
 \usetikzlibrary{shapes,arrows}\
 \usepgflibrary{shapes.symbols}\
 \usetikzlibrary{shapes.symbols}\
 \usetikzlibrary{patterns}\
 \usetikzlibrary{matrix, positioning, pgfplots.groupplots}\
 \pgfplotsset{compat=1.17}\
 \begin{document}\
 \thispagestyle{empty}\centering\input{${job}.tex}\
 \end{document}" > /dev/null
done
