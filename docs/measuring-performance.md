# Measuring the performance of distributed transactional systems

This note sums up a discussion held after the AWS campaign of the Calvin
micro-benchmark (`calvin_ubench.sh`, 5 DCs × 3 shards). Our numbers were 10 to
20 times below those of the Calvin [1] and Tiga [2] papers, which raised two
questions:

1. **What is the best way to measure the performance of a (distributed)
   transactional system?**
2. **How should two solutions be compared?**

## The KPI: end-to-end latency, and throughput only under an SLA

The main KPI of a transactional system is the **end-to-end latency** a client
observes. Throughput matters only as long as the latency meets a service-level
objective (SLA), e.g. *p99 ≤ 1 s at the worst site*.

The **maximum throughput** of a system is therefore not a meaningful figure on
its own. Think of a truck on a highway. It carries a huge amount of data, but
every item arrives late. Batching (Calvin's 10 ms epochs, Tiga's coordinators
multiplexing thousands of transactions on one connection) works the same way:
it raises the throughput ceiling at the cost of latency. What counts is the
**SLA throughput**, the highest load whose latency still meets the SLA. A
closed-loop sweep reaches it at or before the knee of the latency-throughput
curve, where latency starts to grow.

Read this way:

- **Calvin [1], Fig. 5** gives saturation throughput only, with no latency. Its
  only latency data point is Fig. 2: 40,000 tx/s on 12 machines, with an
  *average* of about 500 ms when replicated across 3 DCs.
- **Tiga [2], Table 1** gives maxima, reached once latency is already
  exploding. Its Figs. 7–9, however, plot p50 and p90 latency against load
  and can be read with an SLA.
- Comparing **absolute** numbers across papers is meaningless. Workloads,
  replication factors, load generators and client implementations all differ.
  Only **relative** claims carry over, e.g. a system's sensitivity to
  contention, which compares each system with itself. A meaningful comparison
  first reproduces the original setup, then changes one variable at a time.

To compare two solutions:

- Require the same guarantees first: isolation level, failures tolerated,
  durability, and one-shot or interactive transactions.
- Use the same hardware, client placement, workload and dataset.
- Compare latency at equal load **and** throughput under the same SLA. One
  system dominates the other only if it is better on both.

## The coordinated omission problem

Gil Tene coined the term *coordinated omission* for a measuring system that
"inadvertently coordinates with the system being measured in a way that
avoids measuring outliers" [3]. A closed-loop client waits for each reply
before sending its next request. When the system stalls, the client stops
sending, so the requests that would have suffered the stall are never issued,
and the latency distribution looks better than it is. The ScyllaDB post [3]
shows this on YCSB:

| YCSB run | Throughput | Read p99 |
|---|---|---|
| Closed loop, no target | 8,743 ops/s | 249 µs |
| With a target rate | 6,538 ops/s | 819 µs |

The post concludes that one should simulate an open model and measure latency
from each request's *intended* send time.

## Three system models (Schroeder et al. [4])

Schroeder, Wierman and Harchol-Balter [4] distinguish three models:

- **Closed.** A fixed population of N users. Each user sends a request, waits
  for the reply, thinks for a time Z, then sends the next one. New requests are
  "triggered by job completions (followed by think time)". TPC-C is closed: a
  fixed number of terminals (10 per warehouse), with keying and think times.
  [4, Table 1] classifies TPC-C, TPC-W, RUBiS and most web benchmarks as
  closed.
- **Open.** Requests arrive independently of completions, e.g. as a Poisson
  stream at rate λ.
- **Partly open.** Users arrive as in an open system. After each completed
  request, a user stays with probability p, thinks, and sends another one;
  otherwise it leaves. A session thus has 1/(1 − p) requests on average.

Their principles relevant here:

- **(i)** For a given load, mean response times are significantly lower in
  closed systems than in open ones, by up to an order of magnitude.
- **(ii)** As the population grows, a closed system becomes open, but
  convergence is slow. It is still visible with 1,000 users.
- **(vii)** A partly-open system behaves like an open one with few requests per
  session (≤ 5) and like a closed one with many (≥ 10).
- **(viii)** In a partly-open system, think time has little effect on mean
  response time. Session length is the parameter that matters.

## Pros and cons

| Model | Pros | Cons |
|---|---|---|
| **Closed, no think time** (our sweeps so far) | Simple. Puts end-to-end latency first. Overload stays bounded: past the knee, throughput plateaus and latency grows as N/X. | Arrivals slow down with the system, i.e. coordinated omission. Before the knee, throughput is just N/R, so the sweep mostly measures latency. Finding the knee takes N ≥ X·R clients, which is large over a WAN. |
| **Closed, many users with think time** (TPC-C) | Each user has its own session and one transaction in flight, so the client does no batching for the system. Behaves almost like an open system when R ≪ Z: X = N/(R + Z) hardly depends on R. | Needs a huge population, N = X·(R + Z): about 90,000 sessions for 3,000 tx/s with Z = 30 s. Convergence to open is slow (ii). |
| **Open** (Tiga [2], the blog [3]) | Arrivals are independent of the system, so there is no coordinated omission. Exposes queueing and bursts. | In practice it comes with event-driven load generators that multiplex thousands of transactions per connection, so the internals process them in large batches: the truck. Past capacity, latency grows without bound with the length of the run. Reporting the maximum throughput (e.g. Tiga's Table 1) is then misleading. |
| **Partly open** | The most general model, and the closest to real users [4]. Its open and closed variants are the two limit cases. | Needs both a session length and an arrival rate, which few load generators support. The right session length depends on what is modelled (end users vs. pooled connections). |

Two remarks:

- **Open loop does not imply multiplexing, and closed loop does not exclude
  it.** Load and client implementation are independent variables. The client
  model must be fixed explicitly for all systems: either one session per
  client, or an equally efficient asynchronous client for each.
- **The real clients of a database are pooled connections.** Each connection
  carries thousands of transactions, i.e. long sessions, so by (vii) the
  database sees a closed system with N equal to the pool size. The end user,
  however, also waits in the application tier when the pool is busy.

## Methodology: YCSB as a partly-open system with long sessions

YCSB can emulate this model without changes.

- **A YCSB thread is a long session.** Each thread lives for the whole run and
  keeps its connection, like a pooled connection. Each has one transaction in
  flight, so the load generator never batches for the system.
- **`-target X` with N threads sets the think time.** Each thread follows a
  fixed schedule, one transaction every N/X seconds, and sleeps between them
  for a think time Z = N/X − R. This gives two regimes:
  - while R < N/X, the arrival rate stays at X whatever the latency, i.e.
    arrivals are **open**, with no coordinated omission;
  - once R > N/X, the threads fall behind and the loop **closes**, so
    overload stays bounded.

  By (vii), long sessions make the session probability p unnecessary. By
  (viii), a fixed rather than random think time matters little.

The methodology:

1. **Sweep the offered rate, not the number of clients.** Use the same
   `-target` at every site (e.g. 250, 500, 1,000, … tx/s per site), with finer
   steps near the SLA.
2. **Size the threads for the open regime:** N ≥ X × (several × SLA latency).
   For example, 1,000 tx/s per site under a 1 s SLA needs N ≥ 3,000 threads
   per site, which keeps arrivals open up to 3 s of latency.
3. **Measure from the intended send time:** `-p measurement.interval=both`.
   Any lag of the schedule is then charged to the system [3].
4. **Report end-to-end latency percentiles per site.** Define the SLA on p99 at
   the worst site.
5. **Report the SLA throughput**, the highest rate meeting the SLA, for a few
   bounds (e.g. p99 ≤ 1, 2 and 3 s), so that the sensitivity of the ranking to
   the bound is visible. Sweep until saturation rather than stopping at the
   first violation, and show the whole latency-throughput curve with the SLA
   lines.
6. **State the model in the paper:** long-lived sessions, one transaction in
   flight per session, a fixed rate, and latency measured end to end from the
   intended time.

Caveats:

- With YCSB's default schedule each thread is regular, so the combined
  arrivals are smoother than Poisson and queueing near the knee is somewhat
  understated. Our fork adds `-p target.arrival=poisson`: exponential gaps of
  mean N/X per thread, so the merged stream per site is Poisson. A late
  transaction is still never skipped, and its intended time stays on the
  schedule.
- Thousands of threads per site also mean thousands of connections. Check that
  each binding sets them up correctly; in our Tiga runs, 256 clients per site
  produced exactly 256 × 3 client errors.

### Thousands of sessions on one client machine: virtual threads

A session is a blocking YCSB thread, so a site needs N = X × H × SLA threads,
e.g. 3,000–4,000. Our fork builds with Java 21 (`<release>21</release>`;
the image already ran on a JDK 21 runtime) and adds `-p client.threads=virtual`,
which runs each session on a virtual thread instead of an OS thread. The client
model does not change, one blocking session with one transaction in flight; only
its cost on the client machine does. With the in-memory `basic` binding, 4,000
sessions at 2,000 ops/s in total and 50 ms per operation:

| Threads | Achieved | OS threads | Peak RSS |
|---|---|---|---|
| platform | 1,974 ops/s | 4,028 | 345 MB |
| virtual | 1,987 ops/s | 41 | 176 MB |

A binding that blocks in native code pins the carrier thread of a virtual
thread, which caps the transactions in flight at the number of carriers
(`ycsb_cpus`). Tiga's client and the SwiftPaxos (Janus) client are JNI, so the
harness keeps them on platform threads (`ycsb.client_threads=auto`); the
Cassandra and PostgreSQL drivers block in Java and run on virtual threads.
`synchronized` also pins on JDK 21 (fixed in JDK 24, JEP 491); check a new
binding with `-Djdk.tracePinnedThreads=full`.

### In `calvin_ubench.sh`

The rate mode is the default: `--rates` (or `--min-rate`/`--max-rate`, ×1.5),
`--slo` and `--slo-pct` (default p99 ≤ `calvin.slo_ms` at the worst site),
`--headroom` (threads per site = rate × H × SLA, capped at
`calvin.max_threads`) and `--arrival`. A sweep runs until the system
saturates: p99 at the worst site above `--stop-ms` (5 s), the achieved
throughput under 90% of the offered rate, or over 1% of failed transactions.
The SLA is applied afterwards, not to the sweep: `--slo=1000,2000,3000` gives
the SLA throughput under each bound (the last rate before the first one
breaking it) in `results/calvin_ubench_sla.csv`, and the plot draws every
bound. Stopping at the first SLA violation would tie a costly campaign to one
bound, and leave no curve at all for a system that breaks it at the lowest
rate. `--clients` or `--ramp` select the former
closed-loop sweep.

## References

1. A. Thomson, T. Diamond, S.-C. Weng, K. Ren, P. Shao, D. J. Abadi. *Calvin:
   Fast Distributed Transactions for Partitioned Database Systems.* SIGMOD
   2012.
2. J. Geng, S. Mu, A. Sivaraman, B. Prabhakar. *Tiga: Accelerating
   Geo-Distributed Transactions with Synchronized Clocks.* SOSP 2025. Technical
   report: arXiv:2509.05759.
3. I. Prisyazhynyy. *On Coordinated Omission.* ScyllaDB blog, April 22, 2021.
   <https://www.scylladb.com/2021/04/22/on-coordinated-omission/>
4. B. Schroeder, A. Wierman, M. Harchol-Balter. *Open Versus Closed: A
   Cautionary Tale.* NSDI 2006.
   <https://www.usenix.org/legacy/event/nsdi06/tech/full_papers/schroeder/schroeder.pdf>
