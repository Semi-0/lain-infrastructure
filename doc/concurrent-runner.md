# Concurrent activation with ordered delivery

Research branch based on infrastructure 9d585e9. The regular entry point is
unchanged. This is the Clojure experiment for the
[executable runner model](https://github.com/Semi-0/lain-editor/blob/2151bee/lab/work/runner.lain).
Its worker pool lives outside the immutable network.

## Contract

Supply a fixed executor, a positive width and a set of IDs (or predicate)
certifying pure, retryable activations. A certified activation can use its
declared input cells and immutable captured parameters. Include every cell
read, including an output if read. Exclude host effects, hidden reads,
non-repeatable ID generation and mutable captured state. Do not have a
worker synchronously submit more work to the same bounded pool and wait.
Unclassified work runs on the driver alone. This contract is supplied by
the caller. Graph edges alone cannot prove it for arbitrary Clojure functions.

```clojure
(require '[propagators.infra.experimental.runner.concurrent :as cr])

(defn run-in-two-parts [network tasks certified-ids]
  (let [pool (java.util.concurrent.Executors/newFixedThreadPool 4)
        run (cr/runner pool 4 certified-ids)]
    (try
      (let [checkpoint (run {:network network :tasks tasks} 2)]
        [checkpoint (run checkpoint)])
      (finally (.shutdownNow pool)))))
```

A bounded FIFO prefix runs against one snapshot. The driver leaves its
entries queued until their turns so earlier wakeups deduplicate correctly.
Before publication it checks object identity of the input cells, operator,
graph, dictionary and relationships. A changed input causes reevaluation on
the current network, even if the earlier activation failed. Comparing only
the strongest value would miss changes in support. For example, a reader
might publish zero on an empty input just before a writer supplies one.
Merging that stale zero could leave a permanent contradiction.

The ordinary continuation iterator commits each validated result in FIFO
order through the ordinary patch evaluator. Shared destinations can have
overlapping producers. Cell merges, strongest selection, topology changes,
and effect delivery remain ordered on one driver. This preserves general
scope routing and contradiction handlers which can affect other cells.
The Lain model's mailbox is represented here by ordered delivery within
the existing FIFO. There is no independent per-cell drain task. The budget
counts attempted FIFO activations, excluding retries. Normal pauses drain
the admitted prefix before returning. Retain the immutable checkpoint to
fork or resume. An ordinary failure is recorded and independent work
continues. The final status is failed if any activation failed. An executor
rejection falls back to local evaluation. Fatal JVM errors and interruption
are outside this recovery protocol.

The synchronous advance hook observes commits. There is no global switch
for compiled programs, no automatic purity inference and no parallel
replay of effects. The default runner and compiler are untouched.

## Reproduce

From the repository root with Clojure CLI and JDK 21, run both orders in
fresh JVMs. The measurements used Linux ARM64 and five equal-capacity cores
with four worker threads. Select equivalent CPUs on your host.

```bash
clojure -M:test
for order in false true; do
  taskset -c 5-9 java -Xms1g -Xmx1g -XX:ActiveProcessorCount=5 \
    -cp "$(clojure -Spath -A:bench)" clojure.main \
    -m concurrent-runner-bench 4 30 "$order" > "runner-$order.edn"
done
```

The benchmark builds each immutable network once, checks an independent
expected answer, then compares every final network to sequential execution.
The chain wakes one successor at a time. Each of 32 independent jobs writes
one private value and the same boolean to a shared destination. Square root
iterations per job vary pure CPU cost. These are synthetic crossover tests.
The two fresh JVMs alternate order for 20 warmup pairs and 30 measured pairs
per case. All 600 timed executions matched. Counters include the caller and
pool threads, dispatch, delivery and drain. They exclude startup, construction,
verification and JVM background threads. Bytes are cumulative allocation.

### Results at a9671df

Each pair of columns gives the two JVM medians. Times in milliseconds,
allocation in decimal KB. Speedup is the median paired wall-time ratio.

| Work | Serial wall | Pool wall | Speedup | Serial CPU | Pool CPU | Serial KB | Pool KB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| chain-128 | 1.28 / 1.24 | 1.44 / 1.38 | 0.89 / 0.89 | 1.29 / 1.25 | 1.44 / 1.40 | 1014.92 / 1015.44 | 1129.24 / 1129.76 |
| fan-32 | 0.27 / 0.27 | 0.65 / 0.87 | 0.46 / 0.32 | 0.28 / 0.28 | 0.92 / 0.83 | 242.75 / 242.12 | 607.30 / 606.65 |
| fan-32-25k | 0.65 / 0.66 | 1.46 / 1.31 | 0.46 / 0.51 | 0.66 / 0.66 | 1.74 / 1.49 | 240.22 / 242.24 | 605.00 / 606.92 |
| fan-32-250k | 4.34 / 4.33 | 3.94 / 4.06 | 1.10 / 1.07 | 4.35 / 4.34 | 6.74 / 6.92 | 240.36 / 242.38 | 605.12 / 607.17 |
| fan-32-2500k | 41.37 / 41.35 | 14.99 / 22.03 | 2.76 / 1.88 | 41.38 / 41.35 | 44.68 / 44.52 | 240.39 / 242.22 | 605.24 / 606.59 |

Only sufficiently expensive independent work amortized dispatch. The
heaviest case sped up in both JVMs with higher aggregate CPU and allocation.
The chain and cheap fan were slower. Do not enable this scheduling policy
globally. The [DDB study](https://github.com/Semi-0/lain-runtime-clojure/tree/research/runner-ddb-workers/dev/workers)
tests the cost of splitting real search work separately.

The baseline passed 242 tests (1,238 assertions). The research branch
passed 247 tests (1,261 assertions) on Java 8 and Java 21. A timed latch
requires two real activations to overlap. Other tests cover invalidation,
stale exceptions, shared-output conflict, immutable forks, failure isolation,
dynamic bindings and commit observation. The runtime suite passed 238 tests
(1,146 assertions) with this infrastructure checkout on the classpath.
Those runtime tests exercise the normal default scheduler. Experimental
source grew by 73 lines. This is a research result, outside the production
line reduction target.
