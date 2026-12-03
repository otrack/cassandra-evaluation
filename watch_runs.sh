#!/usr/bin/env bash
# Usage: ./watch_runs.sh <log of the experiment script> [<state file>]
#
# Watches a running calvin_ubench.sh campaign and prints one line per event:
#  - each run whose site logs are all complete, checked by check_run.py
#    (OK, or SUSPECT with the reasons);
#  - each finished load (records inserted, failures);
#  - the errors and saturation stops of the harness, from its log.
# Only the runs and loads that finish after it starts are reported.  Meant to
# be streamed into a monitor (e.g. Claude Code's Monitor tool) for the whole
# campaign: act on the first SUSPECT line instead of letting it run for hours.
# With a state file, a restarted watcher (e.g. after a monitor timeout) also
# reports what finished while it was down: the file keeps what was reported.

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cd "${DIR}" || exit 1
LOG=$1
DIRS="logs/calvin_ubench logs/calvin_ubench/duration"

seen=$2
if [ -z "${seen}" ]; then
    seen=$(mktemp)
    trap 'rm -f "${seen}"; kill 0' EXIT
else
    trap 'kill 0' EXIT
fi
# What has already finished (a run or a load still in progress is reported when it ends)
[ -s "${seen}" ] || for d in ${DIRS}; do
    for f in ${d}/*_Ashburn.dat; do
        [ -f "${f}" ] || continue
        p=${f%_Ashburn.dat}
        [ "$(grep -l "^\[OVERALL\], RunTime" ${p}_[A-Z]*.dat 2>/dev/null | wc -l)" -ge 5 ] && echo "${p}"
    done
    grep -l "^\[OVERALL\], RunTime" ${d}/*.load 2>/dev/null
done > "${seen}"

if [ -n "${LOG}" ]; then
    tail -n 0 -F "${LOG}" 2>/dev/null \
        | grep -E --line-buffered "ERROR|Saturated|SLA throughput|Killed|Rate mode" \
        | sed -u 's/^/HARNESS /' &
fi

while true; do
    for d in ${DIRS}; do
        for f in ${d}/*_Ashburn.dat; do
            [ -f "${f}" ] || continue
            p=${f%_Ashburn.dat}
            grep -qxF "${p}" "${seen}" && continue
            n=$(grep -l "^\[OVERALL\], RunTime" ${p}_[A-Z]*.dat 2>/dev/null | wc -l)
            if [ "${n}" -lt 5 ]; then
                # A run whose site logs stopped changing 8 minutes ago (past the harness's
                # wait for a client) is over, even if a site never finished: report it too
                [ -n "$(find ${p}_[A-Z]*.dat -mmin -8 2>/dev/null)" ] && continue
            fi
            echo "${p}" >> "${seen}"
            python3 "${DIR}/check_run.py" "${p}"
        done
        for l in ${d}/*.load; do
            [ -f "${l}" ] || continue
            grep -qxF "${l}" "${seen}" && continue
            grep -q "^\[OVERALL\], RunTime" "${l}" || continue
            echo "${l}" >> "${seen}"
            ops=$(grep -h "^\[INSERT\], Operations" "${l}" | cut -d, -f3 | tr -d ' ')
            failed=$(grep -h "^\[INSERT-FAILED\], Operations" "${l}" | cut -d, -f3 | tr -d ' ')
            rc=$(grep -o "recordcount=[0-9]*" "${l}" | head -1)
            echo "LOAD $(basename "${l}"): inserted=${ops:-?} failed=${failed:-0} ${rc}" \
                 "runtime=$(grep -h '^\[OVERALL\], RunTime' "${l}" | cut -d, -f3 | tr -d ' ')ms"
        done
    done
    sleep 20
done
