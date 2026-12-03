#!/usr/bin/env bash

# Usage: ./parse_ycsb_files_to_csv.sh <file1> <file2> ... > output.csv

DIR=$(dirname "${BASH_SOURCE[0]}")

source ${DIR}/utils.sh

# Output concise header
header="protocol,nodes,workload,conflict_rate,dc,op,clients,tput,avg_latency_us"
for p in $(seq 1 100); do
    header="$header,p$p"
done
# target: the offered rate (YCSB -p target, ops/s per client process, i.e. per
# site), empty for an unthrottled (closed-loop) run.  Last, so that the
# positions of the other columns do not change.
# run: the timestamp of the run (its log name), which tells the repeats of a
# configuration apart.
header="$header,failed,fast_path,medium_path,slow_path,ephemeral_path,partitions,mp,target,run"
echo "$header"

# Process a single file, outputting CSV rows
process_file() {
    local file="$1"
    local filename
    filename=$(basename "$file")

    # Parse filename: <protocol>_<nodes>_<workload>_<timestamp>_<dc>.dat
    if [[ "$filename" =~ ^([^_]+)_([0-9]+)_([^_]+)_([0-9]+)_([A-Za-z]+)\.dat$ ]]; then
        local protocol="${BASH_REMATCH[1]}"
        local nodes="${BASH_REMATCH[2]}"
        local workload="${BASH_REMATCH[3]}"
        local timestamp="${BASH_REMATCH[4]}"
        local dc="${BASH_REMATCH[5]}"
    else
        error "Ignoring ${filename}"
        return
    fi

    # Read fast path ratios from the corresponding _fast_path_ratio.dat file
    local dir
    dir=$(dirname "$file")
    local ratio_file="${dir}/${protocol}_${nodes}_${workload}_${timestamp}_fast_path_ratio.dat"
    local fast_path="NA"
    local medium_path="NA"
    local slow_path="NA"
    local ephemeral_path="NA"
    if [ -f "${ratio_file}" ]; then
        local val
        val=$(grep "^Fast ratio:" "${ratio_file}" | awk '{print $3}')
        [ -n "${val}" ] && fast_path="${val}"
        val=$(grep "^Medium ratio:" "${ratio_file}" | awk '{print $3}')
        [ -n "${val}" ] && medium_path="${val}"
        val=$(grep "^Slow ratio:" "${ratio_file}" | awk '{print $3}')
        [ -n "${val}" ] && slow_path="${val}"
        val=$(grep "^Ephemeral ratio:" "${ratio_file}" | awk '{print $3}')
        [ -n "${val}" ] && ephemeral_path="${val}"
    fi

    # Single awk pass: extract all needed values and generate CSV rows
    awk -v protocol="$protocol" -v nodes="$nodes" \
        -v workload="$workload" -v dc="$dc" \
        -v fast_path="$fast_path" -v medium_path="$medium_path" \
        -v slow_path="$slow_path" -v ephemeral_path="$ephemeral_path" -v run="$timestamp" '
    BEGIN {
        clients       = "unknown"
        conflict_rate = "NA"
        tput          = "unknown"
        is_conflict   = 0
        is_swap       = 0
        is_calvin     = 0
        partitions    = "NA"
        mp            = "NA"
        target        = ""
    }

    # Offered rate (-p target=N), from the command line the client echoes
    target == "" && match($0, /[ \t]target=[0-9]+/) {
        target = substr($0, RSTART + 8, RLENGTH - 8)
    }

    # Extract clients: handle both "-threads 64" and "-threads=64"
    clients == "unknown" {
        for (i = 1; i <= NF; i++) {
            if ($i == "-threads") {
                clients = $(i+1)
                break
            }
            if (substr($i, 1, 9) == "-threads=" && length($i) > 9) {
                clients = substr($i, 10)
                break
            }
        }
    }

    # Detect ConflictWorkload
    /site\.ycsb\.workloads\.ConflictWorkload/ { is_conflict = 1 }

    # Extract conflict.theta (only once)
    is_conflict && conflict_rate == "NA" && /conflict\.theta=/ {
        if (match($0, /conflict\.theta=[0-9]+(\.[0-9]+)?/)) {
            conflict_rate = substr($0, RSTART + 15, RLENGTH - 15)
        }
    }

    # Detect SwapWorkload
    /site\.ycsb\.workloads\.SwapWorkload/ { is_swap = 1 }

    # Extract swap.s (only once)
    is_swap && conflict_rate == "NA" && /swap\.s=/ {
        if (match($0, /swap\.s=[0-9]+/)) {
            conflict_rate = substr($0, RSTART + 7, RLENGTH - 7)
        }
    }

    # Detect CalvinWorkload
    /site\.ycsb\.workloads\.CalvinWorkload/ { is_calvin = 1 }

    # Extract calvin.contentionindex (only once)
    is_calvin && conflict_rate == "NA" && /calvin\.contentionindex=/ {
        if (match($0, /calvin\.contentionindex=[0-9]+(\.[0-9]+)?([eE]-?[0-9]+)?/)) {
            conflict_rate = substr($0, RSTART + 23, RLENGTH - 23)
        }
    }

    # Extract calvin.partitions and calvin.mpproportion (only once)
    is_calvin && partitions == "NA" && /calvin\.partitions=/ {
        if (match($0, /calvin\.partitions=[0-9]+/)) {
            partitions = substr($0, RSTART + 18, RLENGTH - 18)
        }
    }
    is_calvin && mp == "NA" && /calvin\.mpproportion=/ {
        if (match($0, /calvin\.mpproportion=[0-9]+(\.[0-9]+)?/)) {
            mp = substr($0, RSTART + 20, RLENGTH - 20)
        }
    }

    # Extract overall throughput (first occurrence)
    tput == "unknown" && /^\[OVERALL\], Throughput\(ops\/sec\),/ {
        split($0, a, ",")
        t = a[3]
        gsub(/^[ \t]+|[ \t]+$/, "", t)
        if (t != "") tput = sprintf("%.2f", t + 0)
    }

    # Extract AverageLatency(us) per operation (skip CLEANUP)
    /AverageLatency\(us\),/ {
        split($0, a, ",")
        op_field = a[1]
        gsub(/^\[|\].*$/, "", op_field)
        op_lower = tolower(op_field)
        if (op_lower != "cleanup") {
            val = a[3]
            gsub(/^[ \t]+|[ \t]+$/, "", val)
            if (val != "") avg_lat[op_lower] = val + 0
        }
    }

    # Extract percentile latencies: "[OP], NNNthPercentileLatency(us), VALUE"
    /PercentileLatency\(us\),/ {
        split($0, parts, ",")
        # parts[1]="[OP]", parts[2]=" NNNthPercentileLatency(us)", parts[3]=" VALUE"

        op_field = parts[1]
        gsub(/^\[|\].*$/, "", op_field)
        op_lower = tolower(op_field)

        pct_field = parts[2]
        gsub(/^[ \t]+/, "", pct_field)
        # Require a letter immediately after the digits to skip decimal fields like "99.9PercentileLatency"
        if (!match(pct_field, /^[0-9]+[a-zA-Z]/)) next
        match(pct_field, /^[0-9]+/)
        p = substr(pct_field, 1, RLENGTH) + 0

        val = parts[3]
        gsub(/^[ \t]+|[ \t]+$/, "", val)
        if (p >= 1 && p <= 100 && val ~ /^[0-9]+$/) {
            lat[op_lower SUBSEP p] = int(val / 1000 + 0.5)
        }
    }

    # Extract per-operation counts.
    # Successful ops:  "[OP], Operations, VALUE"
    # Failed ops:      "[OP-FAILED], Operations, VALUE"
    /^\[[^]]+\], Operations,/ {
        split($0, a, ",")
        op_field = a[1]
        gsub(/^\[|\].*$/, "", op_field)
        op_lower = tolower(op_field)
        if (op_lower != "cleanup" && op_lower != "overall") {
            val = a[3]
            gsub(/^[ \t]+|[ \t]+$/, "", val)
            if (val ~ /^[0-9]+$/) {
                # Detect failed-operation entries (suffix "-failed")
                if (match(op_lower, /-failed$/)) {
                    base_op = substr(op_lower, 1, RSTART - 1)
                    op_fail[base_op] = val + 0
                } else {
                    op_ops[op_lower] = val + 0
                }
            }
        }
    }

    END {
        # The intended-* series (measurement.interval=both) measure from the
        # intended start time of each operation, i.e. including any lag of a
        # throttled client behind its schedule.
        n_ops = split("read insert update scan readmodifywrite tx-readmodifywrite " \
                      "intended-read intended-insert intended-update intended-scan " \
                      "intended-readmodifywrite intended-tx-readmodifywrite", ops, " ")
        for (o = 1; o <= n_ops; o++) {
            op  = ops[o]
            row = protocol "," nodes "," workload "," conflict_rate "," dc \
                  "," op "," clients "," tput "," (op in avg_lat ? sprintf("%.2f", avg_lat[op]) : "unknown")
            for (p = 1; p <= 100; p++) {
                key = op SUBSEP p
                row = row "," (key in lat ? lat[key] : "unknown")
            }
            # Only output if the last percentile (p100) is present
            if (row !~ /,unknown$/) {
                failed_pct = 0
                succ = (op in op_ops)  ? op_ops[op]  : 0
                fail = (op in op_fail) ? op_fail[op] : 0
                total = succ + fail
                if (total > 0) failed_pct = fail / total * 100
                print row "," sprintf("%.4f", failed_pct) "," fast_path "," medium_path "," slow_path "," ephemeral_path "," partitions "," mp "," target "," run
            }
        }
    }
    ' "$file"
}

export -f process_file
export -f error

# Use GNU parallel if available, otherwise fall back to sequential processing
if command -v parallel >/dev/null 2>&1; then
    parallel --group process_file ::: "$@"
else
    for file in "$@"; do
        process_file "$file"
    done
fi
