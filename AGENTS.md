# Notes for agents running experiments in this repository

This repository benchmarks distributed transactional systems (Entente/Accord,
CockroachDB, Tiga, Janus, ...) with YCSB, on the local simulation or on
clouds (`infra=aws|gcp` in `exp.config`). See `README.md` for the scripts and
`docs/measuring-performance.md` for the measurement methodology.

## Verify the measurements continuously while a campaign runs

A cloud campaign costs real money and hours: about US$15–20 per hour for the
usual AWS deployment (5 regions × 3 on-demand m5.4xlarge). Running for hours
and only then discovering that the numbers are meaningless has happened, and
must not happen again. So:

1. **Smoke test first.** Before any long sweep, run each system briefly (small
   data set, 2 rates), check the results, and report to the user before going
   on.
2. **Check every run as soon as it finishes, not at the end.** Stream
   `./watch_runs.sh <log of the experiment script>` into a monitor for the
   whole campaign. It runs `check_run.py` on each completed run and prints
   `OK` or `SUSPECT` with the reasons. `check_run.py` checks, per site:
   - the achieved rate against the offered one (at least 90%);
   - the run length against `maxexecutiontime`, and the client set-up time;
   - failed transactions (at most 1%);
   - client-side lag: intended p99 against measured p99;
   - plausibility at low rates: p50 and p99 against the closed-loop AWS
     baselines (`results/calvin_ubench_closed_aws.csv`), and the tail
     (p99 against p50);
   - errors in the client log (exceptions, timeouts, crashes).

   It also reports each load (records inserted, failures).
3. **Act on the first `SUSPECT` line.** Look at the logs and the nodes (GC,
   CPU, `docker stats`, `nodetool status`, ...) while the deployment is still
   up, and tell the user. Stop the campaign rather than let it run on
   results that are of no use.
4. **Sanity-check against known numbers.** At low load, latencies are set by
   geography (e.g. CockroachDB+ p50: Ashburn ≈ 113 ms, Singapore ≈ 552 ms).
   A large deviation from earlier campaigns or the smoke test is a bug until
   explained.

## Other lessons

- **Report costs.** Give the user an estimate of the hourly cost and of the
  campaign's total before starting it, and tear the deployment down
  (`./deploy.sh teardown`) when done. Use on-demand instances: spot instances
  were reclaimed too often to finish a campaign.
- **Do not edit a script that is running.** Bash reads a script as it executes
  it. Edit a copy and `mv` it over the original: the running process keeps
  the old file.
- **Experiment scripts delete their previous logs** (per protocol) when they
  start. Save the parsed CSV of results worth keeping before rerunning.
- **Keep the measurement separate from the analysis.** Sweep until the system
  saturates. Apply SLAs to the results afterwards (`calvin_ubench.sh
  --slo=1000,2000,3000`), so a single choice of SLA does not waste a campaign.
- **Repeat points.** Use `--repeat=N` to see how stable a percentile is before
  drawing conclusions from one run.
