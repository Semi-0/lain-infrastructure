# Worker binding overhead

This separate diagnostic builds on the concurrent runner in a9671df.
It uses the JVM Var binding frame API to capture thread bindings and
restore the previous worker frame in a finally block. The experiment
only admits pure, read-only activations. It does not certify applications
that mutate thread bindings or require a particular host thread.

Use the same [benchmark command](concurrent-runner.md) as the parent
branch. The two measurements use the same CPUs, JDK and alternating
trial order. The first run used bound-fn, the second used frame transfer.
Each comparison includes the sequential baseline. These are separate
experiments with independent JVM warmups.

## Direct frame transfer at c5a0ff7

| Work | Serial wall | Pool wall | Speedup | Serial CPU | Pool CPU | Serial KB | Pool KB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| chain-128 | 1.24 / 1.21 | 1.42 / 1.39 | 0.88 / 0.88 | 1.25 / 1.22 | 1.42 / 1.40 | 1015.13 / 1015.37 | 1129.45 / 1129.69 |
| fan-32 | 0.30 / 0.27 | 1.29 / 1.13 | 0.23 / 0.24 | 0.31 / 0.28 | 1.14 / 1.04 | 242.06 / 242.42 | 280.12 / 280.50 |
| fan-32-25k | 0.65 / 0.65 | 1.02 / 1.12 | 0.63 / 0.58 | 0.66 / 0.66 | 1.19 / 1.30 | 242.60 / 242.50 | 280.83 / 280.70 |
| fan-32-250k | 4.34 / 4.34 | 3.69 / 3.43 | 1.17 / 1.27 | 4.34 / 4.34 | 6.31 / 5.94 | 242.30 / 242.44 | 280.65 / 280.82 |
| fan-32-2500k | 41.39 / 41.36 | 14.23 / 14.85 | 2.91 / 2.78 | 41.39 / 41.36 | 43.89 / 43.75 | 242.34 / 242.36 | 279.77 / 279.77 |

The paired columns give the forward and reverse JVM medians in milliseconds
and decimal KB of cumulative allocation. For 32-way fan-out, total
concurrent allocation fell from about 606 KB to about 280 KB. Cheap jobs
remained slower than sequential. The host implementation details and
latency variability warrant another review before adoption. All 600
timed networks matched. Java 8 and 21 each passed 248 tests and 1,265
assertions, including restoration after a failed activation. The distributed
DDB study used the original bound-fn version throughout.
