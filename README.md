This repository contains a set of scripts to benchmark Cassandra replication protocols with the Yahoo! Cloud Serving Benchmark (YCSB).
It also offers a way to compare it against
- the [SwiftPaxos](https://github.com/imdea-software/swiftpaxos) library which implements a basic replicated key-value store several state-of-the-art protocols such as Paxos, Egalitarian Paxos, and SwiftPaxos, as well as the Janus transactional protocol;
- the [cockraochDB](https://github.com/cockroachdb/cockroach) distributed data store; and
- the Tiga suite, which bundles the Tiga, Calvin and Detock transactional protocols.

## Overview

The benchmark suite uses the following repos:
- [YCSB](https://github.com/otrack/YCSB) (`cassandra5` branch)
- [Apache Cassandra](https://github.com/otrack/cassandra/tree/testing6) (`testing6` branch)
- [Cassandra Docker Library](https://github.com/otrack/cassandra-docker-library)
- [SwiftPaxos](https://github.com/imdea-software/swiftpaxos) (`container` branch)
- [CockroachDB](https://github.com/otrack/cockroachdb) (`master` branch)

Everything runs as Docker containers, and all the images are published on Docker Hub under the
`0track/` namespace (see `exp.config`).
The `pull_images` step of every experiment fetches them, so the build instructions below can be skipped.

## Requirements

- Docker (the scripts run `docker` without `sudo`; containers are started with `NET_ADMIN`/`NET_RAW` so that latency can be emulated)
- Python 3 with `docker`, `pandas`, `numpy`, `matplotlib`, `pyyaml` and `paramiko`
  (`pip install docker pandas numpy matplotlib pyyaml paramiko`; `paramiko` is
  only exercised on a real deployment, not simulation — `docker`'s SSH
  transport imports it internally for `ssh://` Docker contexts, even though
  nothing in this repo imports it directly)
- A LaTeX distribution providing `pdflatex` and `pgfplots` (the plots are compiled from generated TikZ code)
- Java 11+, only if you want to rebuild the artifacts yourself

## Building artifacts (can be skipped)

The instructions that follow work for Java 11+.

### YCSB
``` bash
git clone --single-branch -b cassandra5 https://github.com/otrack/YCSB
cd YCSB
./bin/image.sh cassandra-cql swiftpaxos
```

### SwiftPaxos
``` bash
git clone --single-branch -b container https://github.com/imdea-software/swiftpaxos
cd swiftpaxos
./bin/image.sh
```

### Cassandra
``` bash
git clone https://github.com/otrack/cassandra/
cd cassandra
git checkout testing6
ant realclean
ant artifacts -Dcheck.skip=true -Dant.gen-doc.skip=true -Dno-javadoc=true
```

### Cassandra Docker Library
``` bash
git clone https://github.com/otrack/cassandra-docker-library/
cd cassandra-docker-library/5.1-accord
cp path/to/cassandra/build/apache-cassandra-5.1-SNAPSHOT-bin.tar.gz ./cassandra-bin.tgz 
docker build -t user/cassandra-accord:latest .
```

## Benchmarking

At a high-level, the benchmark creates a set of replicas and clients.
These are spread across several locations to simulate datacenters.
By default there is one data replica and one client per datacenter; this can be changed with the
`nodesperdc` parameter (SwiftPaxos only supports `nodesperdc=1`, except Janus, whose shard j is made of the j-th node of every DC).
The locations are taken, in order, from the active infrastructure's locations map
(`infra/simulation/locations.csv` by default: the 34 AWS regions of `infra/aws/regions.csv`,
starting with Singapore, Frankfurt, Ashburn, Osasco and Tokyo, so that a 5-DC run uses these five).
The WAN delay between two of them is half the round-trip time measured between the matching AWS
regions (`infra/aws/latencies.csv`, recorded from [cloudping.co](https://www.cloudping.co/) by
`infra/aws/fetch_latencies.py`), enforced in each direction with the Linux traffic shaping tool (tc).
Replicas and clients are running in Docker containers.
The client share the same network interface as the nearby replica.

### Quick start

``` bash
# a single experiment, in a reduced setting that fits the local machine
./cdf.sh --test

# every experiment, one after the other (--test is passed by default)
./run-all.sh

# redraw the plots from the data already present under logs/
./run-all.sh --dry-run
```

Before executing the benchmarks in a full setting, you will need to fix the configuration parameters
that are defined in the file `exp.config`:

| Parameter | Meaning |
| --- | --- |
| `debug` | Print the debug traces of the scripts. |
| `ycsb.client.timeout` | Seconds to wait for a YCSB client container to terminate before stopping it (default 300). A run is bounded by `warmupexecutiontime` plus `maxexecutiontime`, so a client alive well past it is wedged, not slow; without this one stuck client hangs the whole sweep. The load phase is not bounded by it. |
| `ycsb_cpus` | CPUs granted to each YCSB client container, and the value the client JVM reports as `availableProcessors()`. The Cassandra binding sizes its connection pools from that number, so leaving it unbounded makes a run on a 96-core host behave differently from one on a laptop. Empty = unbounded. |
| `ycsb_debug_logger` | Raise one YCSB client logger to `debug`, e.g. `site.ycsb.db.CassandraCQLClient`, so that exceptions the client swallows are printed with their stack trace. Empty disables it; `YCSB_DEBUG_LOGGER=<logger>` overrides it for a single run. |
| `*_image` | The Docker image used for each system; all of them are pulled before an experiment starts. |
| `network_name` | The Docker bridge network the containers are attached to. |
| `latency_simulation` | Enable the emulation of the WAN delays with tc. |
| `infra` | Where the containers run: `simulation` (the local Docker daemon, the default) or a cloud provider such as `gcp`. See [infra/README.md](infra/README.md). |
| `machine` | The VM shape whose CPU/memory limits are applied to each container — a GCE machine type or an EC2 instance type, looked up in `vm.csv` (regenerate with `tools/gen_vm_csv.py`). |
| `fieldlength` | Bytes per record (default 4000). The swap workload moves `S` of these in each direction, so varying `S` changes coordination cost and data volume together; this separates them. Changing it also changes the dataset size, and so the memory pressure on the replicas. |
| `records` / `threads` / `maxexecutiontime` | The YCSB record count, client threads and duration of a run (in seconds). |
| `warmupexecutiontime` | Seconds every YCSB run phase executes the workload before measuring; the warm-up's operations are discarded (default 30). It comes on top of `maxexecutiontime`. The `--test` mode of the experiment scripts sets it to 0, and `WARMUP_EXECUTION_TIME` overrides it for one run. |
| `nodesperdc` | The number of replicas per datacenter. |
| `openloop_arrival` | Arrival process of the Tiga open-loop pump (`tiga_openloop.sh`): `deterministic` (greedy/regular spacing, the default) or `poisson` (exponential inter-arrival, coefficient of variation 1). Recorded per-run in the `arrival` CSV column of `tiga_openloop.csv`. Also the default arrivals of each YCSB thread in the rate mode of `calvin_ubench.sh` (YCSB `target.arrival`). |
| `calvin.slo_ms` | SLA bounds of the rate mode of `calvin_ubench.sh`, in ms, on the p99 (`--slo-pct`) latency at the worst site (comma-separated, default 1000; `--slo=LIST` overrides it). The first one also sizes the threads and the scale phase. |
| `calvin.stop_ms` | The rate mode of `calvin_ubench.sh` stops once the p99 at the worst site exceeds it (ms, default 5000; `--stop-ms=MS`). |
| `calvin.max_threads` | Most YCSB threads per site in the rate mode of `calvin_ubench.sh` (default 4096). Beyond it a run warns that its arrivals close before `--headroom` times the SLA latency. |
| `ycsb.client_threads` | Kind of the YCSB client threads of the run phase (YCSB `client.threads`): `platform`, `virtual` (Java 21 virtual threads), or `auto` (default: virtual for `cassandra-cql` and `jdbc`, platform for the JNI bindings `tiga` and `swiftpaxos`, whose native calls would pin the carrier threads). |
| `accord.*` / `cockroachdb.*` | Per-system tuning knobs (e.g., ephemeral reads, lease holder placement). |
| `swiftpaxos.leader` | Pin `swiftpaxos-paxos`'s leader to a named location instead of letting the master elect the one it measures as closest. Only effective under a real infra provider; a no-op under `infra=simulation`. Empty (default) keeps RTT-based election. `SWIFTPAXOS_LEADER` overrides it for a single run. |
| `cassandra.profiler` | Record an async-profiler JFR on every Cassandra node during the YCSB run phase, including the spans emitted by Accord's `DebugExecution` (see [Profiling Cassandra nodes](#profiling-cassandra-nodes)). `CASSANDRA_PROFILER=1` overrides it for a single run. |
| `cassandra.profiler.options` | async-profiler options for that capture (default `event=ctimer,interval=1ms,wall=10ms,lock=1ms`); `jfr` and `file=` are appended. `CASSANDRA_PROFILER_OPTIONS` overrides it. |
| `cassandra.jvm_opts` | Extra JVM flags for the Cassandra nodes, e.g. the `-D` switches that turn individual Accord optimisations off for A/B runs. `CASSANDRA_JVM_OPTS` overrides it for a single run. |
| `accord.debug_execution_report` | While profiling, also log `DebugExecution`'s slow-task and slow-lock warnings and keep its latency histograms (default `false`). It reads the thread CPU clock around every task and lock hold, which cost ~4% of executor CPU in the conflict runs; the spans are recorded either way. |
| `accord.debug_distributed_execution` | While profiling, emit a `DX` span for every step of one transaction in N (coordinator phases, messages, replica state changes, command store tasks), tagged with its TxnId so the captures of all nodes can be joined; `0` (default) is off, `1` traces everything. `CASSANDRA_DX` overrides it for a single run. Needs a Cassandra build with `DebugDistributedExecution`. |
| `accord.debug_distributed_execution_keys` | While profiling, record every transaction's `CommandsForKey` interactions on one key in K, including which transaction released each waiter, so wait chains can be followed; `0` (default) is off. `CASSANDRA_DX_KEYS` overrides it for a single run. |
| `accord.debug_distributed_execution_report` | After each profiled run with either setting above, write the timelines and wait chains of the N slowest traced transactions to `<run>_txntrace.txt` next to the captures (default `10`, `0` to skip; needs a JDK 17+ where the scripts run). `CASSANDRA_DX_REPORT` overrides it for a single run. |

### Running on real machines

`exp.config` describes the *experiment* and is version controlled. Anything that
describes *your machine* — which SSH key and account reach the cloud VMs — is
taken from the environment instead:

| Variable | Meaning | Default |
| --- | --- | --- |
| `BENCH_SSH_KEY` | Path to the **private** SSH key used to reach the provisioned machines. Its public half is registered in each instance's metadata at creation. | the first of `~/.ssh/id_ed25519`, `~/.ssh/id_rsa`, `~/.ssh/id_ecdsa` |
| `BENCH_SSH_USER` | Login name on the provisioned machines. The account is created from the key metadata, so it need not pre-exist. | `$USER` |

Neither is normally needed: the defaults suit a laptop with an ordinary SSH key.
Set them when you keep a dedicated benchmark key, or when the cloud project
enforces OS Login and derives its own username. **Only paths and names belong
here — no key material.**

``` bash
export BENCH_SSH_KEY=~/.ssh/bench_ed25519      # optional
export BENCH_SSH_USER=bench                    # optional

# exp.config: infra=gcp, latency_simulation=0
./deploy.sh bootstrap 3      # provision the machines and open the protocol ports
./deploy.sh status
./cdf.sh --protocols=cassandra-paxos
./deploy.sh teardown         # cloud machines bill by the second
```

`.deployment/` holds everything provisioning discovers (addresses, zones,
interface names). It is generated, and gitignored for the same reason.

Every Docker command on a remote node runs over SSH. Against distant regions,
enabling SSH connection multiplexing (`ControlMaster`) in your own
`~/.ssh/config` makes each one several times faster. See
[infra/README.md](infra/README.md#optional-ssh-connection-multiplexing-gcp-aws).

### Experiments

Every experiment is a `<name>.sh` script that runs the benchmark and a `<name>.py` script that turns
the results into a plot or a table.

| Experiment | Description |
| --- | --- |
| `cdf.sh` | Computes the CDF of the latency distribution at one replica across several (standard) YCSB workloads. |
| `ycsb.sh` | Compares the average latency of each protocol over the YCSB workloads A to D, as a grouped bar chart. |
| `conflict.sh` | Plots the average latency across all clients when changing a fixed conflict rate for updates. |
| `closed_economy.sh` | Runs a closed economy workload (banking transactions) on transaction-supporting protocols, varying the number of nodes. |
| `swap.sh` | Runs a workload that atomically swaps S items per transaction, with S varying from 3 to 8. Unlike the other experiments it deploys **3 nodes per datacentre** by default (`--nodesperdc=N` to change), so the replica set spans a realistic multi-node DC. |
| `calvin_ubench.sh` | Runs the micro-benchmark of Calvin (SIGMOD'12, Section 6.2, Figure 5) on `accord`, `cockroachdb`, `tiga` and `swiftpaxos-janus`: each transaction reads 10 records, one of them from a small pool of hot records, and increments their counters if their sum is non-negative. Under high (contention index 0.01, i.e. 100 hot records) and low (0.0001) contention, with 1M records, it plots one latency vs throughput (hockey stick) graph per contention index. By default it follows `docs/measuring-performance.md` (rate mode): it sweeps the offered rate per site (`--rates=LIST`, or `--min-rate`, ×1.5, up to `--max-rate`) with rate × `--headroom` (3) × SLA long-lived YCSB threads per site, Poisson arrivals (`--arrival`), and latency measured from the intended send time, and runs until the system saturates: the p99 (`--slo-pct`) at the worst site above `--stop-ms` (`calvin.stop_ms`, 5000), a throughput under 90% of the offered rate, or over 1% of failed transactions. The SLA is applied to the results: for each bound of `--slo=LIST` (`calvin.slo_ms`, 1000; e.g. `--slo=1000,2000,3000`), the SLA throughput (the last rate before the first one breaking the bound) goes to `results/calvin_ubench_sla.csv` and `results/calvin_ubench_sla.tex`, and the plot draws every bound. `--clients=LIST`, `--max-clients=N` or `--ramp` select the former closed-loop sweep instead, which increases the number of clients per site by a factor of 1.5 (16, 24, 36, ..., up to 2048) until both latency and throughput degrade. It runs on 5 DCs (3 with `--test`) with 1 node (hence 1 partition) per DC by default (`--nodesperdc=N` to change). `--phase=scale` (or `all`) also runs the scale phase, which plots the throughput against the number of nodes per DC (`--scale=LIST`, default 1, 2 and 4) with the SLA rate (closed loop: the peak number of clients) of the saturation phase. `--ci=LIST`, `--clients=LIST`, `--max-clients=N` and `--records=N` change these settings; `--test` uses 20000 records and 2 to 10 clients per site. By default a transaction only increments its counters; `--check-invariant` (or `calvin.checkinvariant=true` in `exp.config`) makes it first read them and check that their sum is non-negative, as in the paper, and skips `swiftpaxos-janus`, whose one-shot transactions cannot evaluate the check. |
| `latency_throughput.sh` | Generates a classical latency vs throughput graph by increasing the number of clients by a factor of 2 (1, 2, 4, 8, ..., up to 128) to demonstrate the hockey stick effect (where latency increases and throughput plateaus/degrades as the system saturates). |
| `fault_tolerance.sh` | Injects a 400ms slowdown then a crash on the first replica, and plots the throughput over time (mimics Figure 6 of the CockroachDB SIGMOD'20 paper). |
| `ephemeral.sh` | Illustrates the benefit of activating ephemeral reads in Accord, as a LaTeX table of the speed-up over workloads A to D. |

`run-all.sh` executes all of them in sequence and stops at the first failure.
It selects the protocols per experiment, since not all of them apply everywhere:

| experiments | protocols |
| --- | --- |
| default | `accord`, `cockroachdb-opt`, `swiftpaxos-paxos`, `swiftpaxos-epaxos`, `swiftpaxos-curp`, `cassandra-paxos`, `tiga` |
| `closed_economy.sh`, `calvin_ubench.sh` | `accord`, `cockroachdb-opt`, `tiga`, `swiftpaxos-janus` — the transactional workloads need multi-key atomicity |
| `swap.sh` | `accord`, `cockroachdb-opt`, `tiga` — Janus only executes one-shot transactions, and the writes of a swap depend on its reads |
| `fault_tolerance.sh` | `accord`, `cockroachdb-opt` |

`--protocols=LIST` on `run-all.sh` overrides all of them. `ephemeral.sh` ignores
the flag entirely: it always compares Accord against itself with ephemeral reads
on and off.

Each experiment accepts the following flags:
- `--test` shortens the run and right-sizes the containers so that the experiment fits on the local machine.
- `--dry-run` skips the run and only redraws the plot from the data already available under `logs/`.
- `--protocols=LIST` overrides the (comma-separated) list of protocols to evaluate.

The protocols are listed in `protocols.csv`, together with the color and the name used for them in
the plots. Not all of them are meaningful for every experiment: the transactional ones
(`closed_economy.sh`, `swap.sh`) only run Accord and CockroachDB (and Janus, for `closed_economy.sh`),
`calvin_ubench.sh` runs Accord, CockroachDB, Tiga and Janus (the systems whose YCSB client implements its
transaction), and `ephemeral.sh`
only runs Accord.

The results of the benchmarks are PDF plots created under `results/`.
The logs of a benchmark execution are created under `logs/<experiment>/`.
Please be careful that any new invocation of a benchmark cleans up the logs of the previous runs.

### Adding a system

Each system lives in its own directory (`cassandra/`, `cockroachdb/`, `swiftpaxos/`, `tiga/`) and
exposes the same interface to `run_benchmarks.sh`, namely a `cluster.sh` defining
`<system>_start_cluster`, `<system>_get_hosts`, `<system>_get_port`, `<system>_get_num_dcs` and
`<system>_cleanup_cluster`, plus a `<system>_fast_path.sh` script reporting the ratio of operations
that took the fast, medium and slow paths.
Adding a system amounts to providing these, then registering its protocols in `protocols.csv`.

### Profiling Cassandra nodes

To find the source of latency outliers, the Cassandra replicas can record an
[async-profiler](https://github.com/async-profiler/async-profiler) JFR of each run:

``` bash
CASSANDRA_PROFILER=1 ./cdf.sh --protocols=accord
# or with other events
CASSANDRA_PROFILER=1 CASSANDRA_PROFILER_OPTIONS='event=ctimer,interval=1ms,wall=5ms,alloc=1m,lock=100us' ./swap.sh --protocols=accord
```

The nodes are then started with `cassandra.async_profiler.enabled`,
`cassandra.async_profiler.unsafe_mode` and `accord.debug_execution`, and every
`run_benchmark` call profiles exactly its YCSB run phase (warm-up included, load
excluded). Each capture lands in
`logs/profiles/<experiment>/<run>_<node>.jfr`, next to but outside the
experiment's own logs. Besides the stack samples, the JFR contains `profiler.Span`
events (with a `tag` field) that `DebugExecution` emits through `one.profiler.Span`:
`AccordExecutorCriticalSection` (executor lock hold time), `Run_<command store>`
(task execution) and `Wait_<command store>` (queueing; not emitted until
`DebugTask.onRunning` ends `waitingAtSpan` rather than `runningAtSpan`). They exist only in
JFR, which is why the capture format is fixed.

``` bash
jfr print --events profiler.Span logs/profiles/cdf/<run>_<node>.jfr
```

`DebugExecution` uses `Span.endIfProfiled`, which records a span only if the
profiler sampled the thread while the span was open. The spans are therefore a
sample biased towards long ones: good for finding examples of outliers, together
with the stacks taken inside them, but not for counting them. The `DebugExecution`
warnings (tasks or lock holds over 100ms) and histograms in the node logs do the
counting. `ctimer` only samples threads that are on-CPU, so it is `wall` that keeps
the spans spent waiting. With `wall=10ms`, roughly 90% of 200ms waits are kept and
fewer of the short ones. Adding `nobatch` keeps nearly all of them, at the cost of a
much larger file, and its wall samples are then recorded as `jdk.ExecutionSample`,
mixed in with the CPU samples.

The image must be built (`ant artifacts`) from a Cassandra branch whose `lib/`
bundles an async-profiler that provides `one.profiler.Span` (4.5 does).
If a node's log mentions `one/profiler/Span`, the jar in the image does not provide it.
`jfr summary <file>.jfr` lists the event types recorded; JDK Mission Control
shows the spans on a per-thread timeline, alongside the samples.

Adding `jfrsync=profile` to the options merges the JDK's own Flight Recorder
events into the same file: safepoints and VM operations (`jdk.SafepointBegin`,
`jdk.ExecuteVMOperation`), ZGC page allocations with the memory each one had to
commit (`jdk.ZPageAllocation`), and GC pauses. Each node's GC log (`gc.log*`, which
also records the time taken to reach each safepoint) is saved next to its capture as
`<run>_<node>.gc.tgz`.

CPU samples come from `ctimer` by default: per-thread CPU-time timers, which need
no privileges. The spans and wall-clock samples need none either. The cost is that the
stacks stop at the kernel boundary. For kernel frames too, use `event=cpu`
(`perf_events`); this needs the host to set `kernel.perf_event_paranoid=1`, plus
`kernel.kptr_restrict=0` to symbolise them. These are host-wide sysctls; a container
cannot change them. `--cap-add PERFMON` is no substitute: the image's entrypoint
runs `exec gosu cassandra`, which clears the capability before the JVM starts.
Each run logs the host's values, and warns if the options ask for `perf_events` but the
host does not allow them.

## Demo

`demo.sh` runs the closed economy workload on Accord and streams the messages exchanged by the
replicas to a live visualization (a world map with the message flow and the account balances)
served on `http://localhost:3000`.
The web application is under `live-viz/`; see [docs/demo.md](docs/demo.md) for the details.
