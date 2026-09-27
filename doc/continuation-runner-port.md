# Continuation runner port

Source: `Semi-0/datalog-research` at
`5a1c0be62e44c48510f69316c766ccfcaa5251af`.

The infrastructure-owned portion is ported to `propagators.infra.*`. Compiler
lowering, sessions, effects, UI adapters and rendering are not dependencies of
this repository. The constructor retains its three arguments: task policy,
propagator evaluator, and patch evaluator.

Included: continuation constructor and trampoline runner, ordered branch
dispatch, network declaration patches, path-qualified structural relationships,
compound accessor patch evaluation, generic scoped routing, and experimental
runner drivers. Pure declarative visualization data and observation stay here;
compiler-aware transformations and UI interpretation stay in their consumers.

Removed: old scheduler entry points, Network VM, accumulating GUR and their
inactive legacy runtime dependencies, tests and benchmarks. Git history is the
archive. This is a breaking migration, not a compatibility facade.

Verification: `clojure -M:test` exercises 186 tests and 779 assertions, including
100,000-step trampoline execution, async/control drivers, declaration patches,
compound parent/child relationships, bidirectional slots, reducers and TMS.
The four maintained chain/runner benchmark namespaces also load with `:bench`.
No performance improvement is claimed from namespace loading.

Rewind applies only to state captured by the driver, not external effects or
closure-local mutable state. Trampolining is stack-safe but does not guarantee
that an arbitrary network converges.
