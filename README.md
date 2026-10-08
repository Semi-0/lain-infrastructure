# propagators-infra

General-purpose propagation infrastructure: cells, messages, immutable networks,
scheduling, IDs, compound data, TMS, flat GUR, standard propagators,
structural relationships, and observation primitives.

Public entrypoint: `propagators.infra`. Detailed design notes are in `doc/`.

```sh
clojure -M:test
```

This repository has no dependency on the compiler, runtime, TUI, or research
repositories.

## Continuation runner

```clojure
(require '[propagators.infra.runner :as runner])

(runner/run-network tasks network)
;; => {:status :completed :network final-network}

(runner/completed-network (runner/run-network tasks network))
;; => final-network, or throws the execution error
```

The iterator constructor owns one transition. Task policies, evaluators and
drivers supply execution behavior; `combinator/branch` dispatches declaration,
accessor and cell patches outside the constructor. The normal driver trampolines
until quiescence. Parent/child topology relationships are immutable Net data.

This migration removes the old `core/run-tasks`, accumulating GUR and Network VM
paths. Consumers must use the runner and declaration-patch contracts. Compound
slot synchronization remains bidirectional; reducer and subnet semantics remain
owned by their existing propagators. Layered-procedure materialization remains.

See [migration evidence](doc/continuation-runner-port.md).

## Network facts

[Complete Net triples](doc/net-facts.md) provide lossless in-process conversion and
recipe-based executable rewrites into a separate immutable Net. Meander examples
and the independent three-second test runner are test-only.

```sh
clojure -M:facts-test
```
