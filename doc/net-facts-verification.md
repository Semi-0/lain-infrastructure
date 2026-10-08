# Net facts verification

Owner: `Semi-0/lain-infrastructure`; delivery branch: `codex/net-facts-rewrite`;
main target. Infrastructure/kernel base: `12112d2bd937dd968f143bcd85f9656ed026ddb3`.
The optional compiler source snapshot exactly matches all 58 source files at
`13226e68af47343c8a90903ab806ada70430d382`. No compiler files changed.

These reports describe the tested implementation and data, not KIROSHI approval.
The final source content is committed with this evidence. Recheck the delivery
commit and committed blob identities when preparing any later model receipt.
No receipt submission is authorized by this delivery.

## Required checks

| Check | Outcome | Evidence |
|---|---|---|
| :check/complete-triples | passed | Codec tests cover four fields, explicit empty/isolated presence, reciprocal cycles and qualified relationships. |
| :check/exact-round-trip | passed | Native records and structural maps, record/container/adjacency metadata and extra fields remain exact. |
| :check/opaque-values | passed | Functions, nested Nets, cached strongest values and arbitrary dictionary payloads remain unchanged; no activation or round-trip factory calls. |
| :check/reconstruction-recipes | passed | Stale edge-only captures regress; rebuilt recipes fix them. Ordered ports and hidden ID parameters have direct tests. |
| :check/bi-sync-contraction | passed | 3 cells / 3 propagators -> 2 / 1; either write direction, consumers, ordinary conflicts and dictionary aliases verified. |
| :check/accessor-contraction | passed | 4 cells / 3 propagators -> 3 / 2 for indexed slot and current network-slot; same owner/key only; index and its metadata remain valid. |
| :check/late-updates | passed | Accessor late writes and owner values, compiler copied-Net independent updates (5 vs 9) verified. |
| :check/id-remapping | passed | Normalized composed aliases, declared parameters, ordered ports, direct dictionary values and outer-qualified relationship endpoints verified. |
| :check/invalid-rewrites | passed | Populated/annotated-nothing contractions, protected IDs, missing destinations/recipes, alias cycles, stale/opaque references, malformed adjacency and invalid factories reject. |
| :check/stable-topology | passed | Repeated rule invocation is a no-op; repeated activation preserves outer and nested accessor Net cell/propagator counts. |
| :check/fixed-boundary | passed | Only the three new production namespaces are added. Existing source/kernel files are unchanged; compiler 58-file snapshot exactly matches 13226e6. |
| :check/test-budget | passed | Every infrastructure and optional compiler test var has an independent 3000 ms deadline. All final tests passed. |

## Independently budgeted suites

Raw per-var UTC execution times, assertion counts and maxima are retained in
[evidence/infrastructure](evidence/net-facts-infrastructure-tests.json) and
[evidence/compiler](evidence/net-facts-compiler-tests.json). The fixture-plus-test
body, future dispatch and join fit each 3000 ms deadline. Namespace loading is
outside those individual durations; aggregate suite duration is uncapped.

| Namespace | Test vars | Passing assertions | Slowest var (ms) |
|---|---:|---:|---:|
| propagators.infra.behavior-algebra-test | 7 | 9 | 9.300 |
| propagators.infra.behavior-arithmetic-test | 7 | 18 | 15.665 |
| propagators.infra.behavior-test | 10 | 60 | 28.899 |
| propagators.infra.bool4-test | 6 | 35 | 0.821 |
| propagators.infra.cell-protocol-test | 8 | 64 | 70.901 |
| propagators.infra.combinator-test | 2 | 5 | 1.621 |
| propagators.infra.compound-object-network-slot-test | 18 | 71 | 12.632 |
| propagators.infra.debug-test | 2 | 11 | 2.948 |
| propagators.infra.dispatch-test | 3 | 6 | 3.528 |
| propagators.infra.event-test | 7 | 22 | 3.040 |
| propagators.infra.experimental.runner-compound-chain-test | 8 | 36 | 20.867 |
| propagators.infra.experimental.runner-compound-trace-test | 8 | 123 | 39.834 |
| propagators.infra.experimental.runner-constructor-test | 10 | 38 | 41.245 |
| propagators.infra.gur-test | 2 | 5 | 0.325 |
| propagators.infra.install-test | 12 | 21 | 3.627 |
| propagators.infra.layered-procedure-test | 16 | 45 | 23.965 |
| propagators.infra.named-network-test | 11 | 45 | 2.281 |
| propagators.infra.network-facts.accessor-test | 3 | 42 | 22.394 |
| propagators.infra.network-facts.codec-test | 7 | 47 | 2.118 |
| propagators.infra.network-facts.rewrite-test | 5 | 29 | 8.727 |
| propagators.infra.network-facts.validation-test | 10 | 23 | 8.962 |
| propagators.infra.network-patch-test | 5 | 29 | 1.542 |
| propagators.infra.reducer-cell-test | 14 | 27 | 14.592 |
| propagators.infra.relationship-observer-test | 8 | 21 | 4.016 |
| propagators.infra.runner-test | 3 | 12 | 2.346 |
| propagators.infra.structural-records-test | 4 | 30 | 1.244 |
| propagators.infra.tms-test | 13 | 46 | 17.197 |
| propagators.infra.visualizer-test | 5 | 21 | 2.538 |
| propagators.infra.network-facts.compiler-roundtrip-test | 2 | 12 | 1363.454 |

The infrastructure run includes all existing network/structural-record, patch,
relationship, slot, runner, GUR, TMS, observation and experimental runner suites.
No suite was silently omitted. New focused namespaces are reported individually
above. The optional compiler tests run original and reconstructed Nets separately.
The compiled example had 172 cells, 123 initial propagators, and 4623 triples;
activation produced 412 environment entries. It returned 5 in each independent
copy. A separate late input test returned 5 and 9 in divergent copies.

## Issues encountered and resolved

- Early test-reader delimiter errors prevented execution and were corrected.
- An initial invocation selected the ordinary aggregate runner. It was replaced
  by the explicit deadline alias; only budgeted final timings count as acceptance.
- The initial unordered six-triple Meander pattern stalled and exceeded the
  three-second deadline before any network activation. The diagnostic was
  interrupted. Selecting recipe triples with Meander and joining through the
  fact index removed the permutation search. The production engine accepts pure
  ordinary rule functions and has no Meander dependency.
- Exact graph equality after two independent compiler executions was an invalid
  additional assumption: the original Net also allocates fresh runtime IDs in
  each run. A control original run proves this. Pre-run round trips remain exact;
  post-run results and cell/propagator/edge/degree counts match.
- Dictionary payloads under reserved keys stay opaque on unchanged conversion.
  Only rewriting invokes the explicit slot-index reference adapter. Its metadata
  is retained. Annotated nothing contents are rejected as contraction candidates.

## Limits and model handoff

Only ordinary-value equivalence is demonstrated by the optimization proofs.
No TTMS optimization support is claimed. Callers must protect domain binding,
guard, source and premise IDs, and supply complete pure reconstruction recipes.
Structural validity does not prove an arbitrary rule semantically equivalent.
Opaque values/captures without an auditable adapter reject contraction. External
IO, session replacement, serialization and the 200-link compiler optimization
are outside this change.

KIROSHI read-only grounding confirmed the current inspectable-declaration,
immutable-Net and owning-module-delivery obligations. No component or parentage
changes are proposed. See the [candidate draft](net-facts-kiroshi-candidates.edn)
and its non-persisting validation output. Both candidates remain needs-verification
until separately reviewed and reconciled to owning-repository committed snapshots.
No database fact, receipt or approval is persisted in this task.
