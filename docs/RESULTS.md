# Results

Every number here comes from a command in this repository. Run them on your own machine, because
speed depends a lot on the CPU, the disk and the number of free cores.

**Machine:** cloud VM, Intel Xeon (family 6, model 167), 2 virtual cores, Linux 6.18, GCC 13.3,
`-O3 -march=native`. Measured on 30 December 2026.

## Public matching engine benchmark

[flash1-dev/matching-engine-benchmark](https://github.com/flash1-dev/matching-engine-benchmark) at
commit `424e4e5`, through [this adapter](../bench/public_benchmark/adapter.cpp). It sends about
2 million messages for one symbol and hashes every report the engine makes.

**Correctness**

- 5 of 5 scenarios give the reference hash, and pass the state audit (192 checks each).
- 150 of 150 random runs give the reference hash (30 seeds, 5 scenarios, `--sample-seed 1`).
- 34 of 34 hand-made edge cases pass.

**Speed**, in million messages per second. Median of 5 runs, all on this same machine:

| Scenario | This project | QuantCup | Liquibook |
|---|--:|--:|--:|
| static | 14.30 | 13.50 | not run |
| normal | 12.31 | 7.79 | 4.11 |
| swing-25 | 11.75 | 1.78 | 4.45 |
| swing-40 | 11.46 | 1.06 | 4.67 |
| flash-crash | **11.10** | 0.63 | 4.81 |

QuantCup and Liquibook are two well-known open-source engines that the benchmark uses as
baselines. The numbers published by the benchmark itself come from a different CPU, so they cannot
be compared with this table. The benchmark covers the order book only: no network, journal or risk
checks. In the first three rows the harness marks QuantCup's speed runs invalid: its answers are
correct, but its best-price lookup is slow enough to disturb the timing. Read those as rough values.

```bash
bench/public_benchmark/run.sh /tmp/work 30
```

## Order book

`build/bench/bench_book`, in nanoseconds, with every operation timed alone. Reading the clock takes
about 21 ns, and that is included.

| Operation | p50 | p90 | p99 | p99.9 |
|---|--:|--:|--:|--:|
| Add, 1M open orders on 1,000 levels | 33 | 37 | 112 | 226 |
| Cancel in random order, 1M open orders | 152 | 183 | 335 | 381 |
| Match one order against one | 59 | 124 | 263 | 317 |
| Empty the best level, next one 15,000 ticks away | 41 | 42 | 56 | 57 |

The last row took a median of 17,856 ns in the first version, which walked over the empty levels.
Random cancels are slower than adds because each one touches an order that is not in the cache.

## Journal

`build/bench/bench_journal`. This depends mostly on the disk. A cloud disk may confirm a flush from
its own cache, and a laptop SSD can be much slower.

| Mode | Commands per batch | Commands/s | p50 (µs) | p99 (µs) |
|---|--:|--:|--:|--:|
| sync | 1 | 34,166 | 23.8 | 82.9 |
| sync | 16 | 381,006 | 32.3 | 99.8 |
| sync | 256 | 2,458,605 | 103.4 | 164.9 |
| async | 1 | 3,141,966 | 0.2 | 1.0 |
| async | 256 | 26,278,110 | 3.9 | 25.0 |

This is why the engine writes in batches.

## The whole exchange

`scripts/latency_sweep.sh build`: client, TCP, gateway, shared memory, `fdatasync`, matching, and
all the way back. Times are in microseconds, counted from when each request was due. 5 seconds per
run (3 seconds from 300,000/s up), median of 3 runs.

| Offered/s | Answered/s | p50 | p99 | p99.9 | Max |
|--:|--:|--:|--:|--:|--:|
| 1,000 | 1,000 | 1,294 | 3,179 | 3,916 | 4,195 |
| 10,000 | 9,995 | 2,638 | 5,079 | 6,390 | 8,987 |
| 50,000 | 49,970 | 2,703 | 5,341 | 8,782 | 10,662 |
| 200,000 | 199,919 | 2,441 | 6,783 | 9,830 | 11,496 |
| 400,000 | 399,482 | 3,260 | 11,141 | 14,877 | 17,063 |
| 600,000 | 598,683 | 5,603 | 14,549 | 19,399 | 21,732 |

**These latencies are not low.** On this machine five busy threads share two cores, and the load
generator alone uses one of them. So most of each millisecond is waiting for the scheduler. That is
also why the median hardly changes between 5,000 and 300,000 requests per second. The table shows
that every request is answered at these rates. It does not show how fast the design can be.

For that, use a machine with at least five free cores:

```bash
GATEWAY_ARGS="--spin --core 1" scripts/latency_sweep.sh build --spin --first-core 2
```
