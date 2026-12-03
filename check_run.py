#!/usr/bin/env python3
"""Sanity checks of one rate-mode run of calvin_ubench.sh (its per-site .dat logs), against the run's
parameters and the closed-loop AWS baselines (results/calvin_ubench_closed_aws.csv).  Prints one line, OK
or SUSPECT with the reasons.  Usage: check_run.py <log prefix>...  (logs/calvin_ubench/<proto>_<dcs>_calvin_<ts>)"""
import glob, re, sys, os

# Per protocol, site and contention index, (p50, p99) in ms at low load: the smallest closed-loop run
# of the AWS campaign
def _baselines(csv="results/calvin_ubench_closed_aws.csv"):
    import csv as _csv
    out = {}
    try:
        rows = [r for r in _csv.DictReader(open(csv)) if r["op"] == "tx-readmodifywrite"]
    except (OSError, ValueError, KeyError):
        return out
    for r in rows:
        key = (r["protocol"], r["dc"], float(r["conflict_rate"]))
        if key not in out or int(r["clients"]) < out[key][0]:
            out[key] = (int(r["clients"]), float(r["p50"]), float(r["p99"]))
    return {k: (v[1], v[2]) for k, v in out.items()}
BASE = _baselines()
LOW_RATE = 100  # tx/s per site under which the p50 should stay near the baseline

def val(text, op, metric):
    m = re.search(r"^\[%s\], %s, ([0-9.eE+-]+)" % (re.escape(op), re.escape(metric)), text, re.M)
    return float(m.group(1)) if m else None

def check(prefix, expected_s=None):
    files = sorted(glob.glob(prefix + "_*.dat"))
    files = [f for f in files if re.search(r"_[A-Z][A-Za-z]+\.dat$", f)]
    name = os.path.basename(prefix)
    proto = name.split("_")[0]
    issues, info = [], []
    if len(files) < 5:
        issues.append(f"only {len(files)} site logs")
    rate = None
    for f in files:
        site = re.search(r"_([A-Z][A-Za-z]+)\.dat$", f).group(1)
        t = open(f, errors="replace").read()
        m = re.search(r"[ \t]target=([0-9]+)", t); rate = int(m.group(1)) if m else rate
        m = re.search(r"maxexecutiontime=([0-9]+)", t); dur = int(m.group(1)) if m else expected_s
        run = val(t, "OVERALL", "RunTime(ms)")
        ok = val(t, "TX-READMODIFYWRITE", "Operations") or 0
        fail = val(t, "TX-READMODIFYWRITE-FAILED", "Operations") or 0
        p50 = val(t, "TX-READMODIFYWRITE", "50thPercentileLatency(us)")
        p99 = val(t, "TX-READMODIFYWRITE", "99thPercentileLatency(us)")
        ip99 = val(t, "Intended-TX-READMODIFYWRITE", "99thPercentileLatency(us)")
        setup = re.findall(r"Set up (\d+) clients in (\d+) ms", t)
        errs = len(re.findall(r"Exception|SIGSEGV|fatal error|timed out|timeout", t))
        if run is None or p99 is None:
            issues.append(f"{site}: no results"); continue
        if rate and dur:
            achieved = ok / dur
            if achieved < 0.9 * rate:
                issues.append(f"{site}: {achieved:.0f}/{rate} tx/s")
        if dur and run / 1000 > dur * 1.15:
            issues.append(f"{site}: run {run/1000:.0f}s vs {dur}s")
        if setup and int(setup[-1][1]) > 20000:
            issues.append(f"{site}: set-up {int(setup[-1][1])/1000:.0f}s")
        if ok + fail and fail / (ok + fail) > 0.01:
            issues.append(f"{site}: {100*fail/(ok+fail):.1f}% failed")
        if ip99 and ip99 > 1.25 * p99 + 50000:
            issues.append(f"{site}: intended p99 {ip99/1000:.0f} vs {p99/1000:.0f} ms (client lag)")
        m = re.search(r"contentionindex=([0-9.eE-]+)", t)
        base = BASE.get((proto, site, float(m.group(1)) if m else 0.0001))
        if rate and rate <= LOW_RATE and p50:
            if base and abs(p50 / 1000 - base[0]) > 0.35 * base[0] + 30:
                issues.append(f"{site}: p50 {p50/1000:.0f} ms vs baseline {base[0]:.0f}")
            if base and p99 / 1000 > 2 * base[1] + 100:
                issues.append(f"{site}: p99 {p99/1000:.0f} ms vs baseline {base[1]:.0f}")
            # Without a baseline: a tail far above the median (at high contention, the baseline's own
            # tail is long, so its p99 is the reference)
            if not base and p99 > 4 * p50 + 100000:
                issues.append(f"{site}: tail p99 {p99/1000:.0f} ms = {p99/p50:.0f}x p50")
        if errs > 20:
            issues.append(f"{site}: {errs} error lines")
        info.append(f"{site[:3]} {ok/dur if dur else 0:.0f}/s p50 {p50/1000:.0f} p99 {p99/1000:.0f}/{(ip99 or 0)/1000:.0f}")
    verdict = "SUSPECT" if issues else "OK"
    print(f"{verdict} {name} rate={rate}: " + "; ".join(issues if issues else info), flush=True)

if __name__ == "__main__":
    for p in sys.argv[1:]:
        check(p)
