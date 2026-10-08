# Complete Net triples and executable rewriting

This extension lives in `lain-infrastructure`. The three modules own conversion,
validation/reconstruction, and rewrite policy respectively. Net, constructors,
compound objects, cells, TMS/TTMS, GUR, scheduler, compiler, and effect execution
are unchanged. The result is a separate immutable Net; adopting it into a session
is a caller decision.

## Conversion contract

```clojure
(require '[propagators.infra.network-facts.export :as export]
         '[propagators.infra.network-facts.import :as import]
         '[propagators.infra.network-facts.rewrite :as rewrite])

(defn rewrite-network [network reconstruction-facts rules options]
  (let [source (into (export/net->facts network) reconstruction-facts)
        {:keys [facts id-map report]} (rewrite/rewrite-facts source rules options)]
    {:net (import/facts->net facts {:source-facts source :id-map id-map})
     :id-map id-map
     :report report}))
```

Facts are a set of `[entity keyword-attribute value]` tuples. All four root fields
are represented: graph, environment, dictionary, and qualified relationships.
Root memberships and presence flags preserve isolated/empty nodes. Entity tags
are `:graph`, `:env`, `:dict`, `:relationship`, `:field`, `:recipe`, `:port`, and
`:parameter`; the root is `[:net/root]`. Graph/environment IDs are native NodeIds.
Relationship keys preserve `[network-path node-id]` without flattening the path.

Record type, metadata, extra fields, container metadata, and adjacency-set metadata
are explicit triples. Extra fields have owner links and field-key/value entities.
Native Net/Node/Cell/Propagator records and structural maps retain their shape.
Other environment entries remain opaque `:entry/value` values.

Contents, cached strongest values, functions, dictionary payloads, and nested
Nets are the original opaque values **inside triples**. They are not materialized,
reduced, evaluated, or recursively projected. There is no payload side map or
recipe registry. This is an in-process representation, not portable serialization.
The facts can be matched with Meander or queried by a collection-backed EAV
query engine. A particular database adapter and Datalog execution are deferred.

`validate-facts` returns a validation summary or throws `ex-info` with `:reason`.
It checks tuple shape/cardinality, entity ownership, reciprocal edges, executable
cell boundaries, port order, and parameter references. Rewrite reconstruction also
checks the explicitly adapted slot-declaration index. Unchanged dictionary values
are opaque, including reserved-key payloads.
Cycles and unavailable values are valid. Graph-only isolated nodes are valid;
executable ports require cell entries. No activation or factory runs in validation.

## Reconstruction recipes

A propagator activation installed by the existing constructor captures ordered
IDs. Editing graph edges does not change those captures. The stale-capture
regression demonstrates this, then rebuilds the consumer using a recipe.

Each recipe lives in the same triple set: a propagator-to-recipe link, kind, actual
factory function, ordered input/output port entities, and parameter entities.
Every parameter has `:parameter/key`, `:parameter/value`, and a boolean
`:parameter/id?`. True marks a scalar ID reference. Port positions are consecutive
from zero; adjacency sets never determine argument order. Recipe kinds are
explicit declarations, not a registry or an interpretation of propagator names.

```clojure
(require '[propagators.infra.message :refer [message]]
         '[propagators.infra.network :as net])

(defn copy-factory [_parameters inputs outputs]
  (fn [_inputs _outputs network]
    [(message (first outputs)
              (net/network-cell-strongest network (first inputs)))]))
```

Factories must be pure declarations and completely describe executable captures.
They receive parameters and ordered input/output vectors and return an activation
function. The importer passes that function through `construct-propagator`, while
preserving the declared record's name, metadata, and extra fields. Unchanged
entries retain the identical original activation reference. A changed port order
or parameter rebuilds execution even when the adjacency sets are identical.

Any contraction requires recipes for **all surviving propagators**: arbitrary
functions cannot be inspected for hidden captures. New executable entries and
changed executable boundaries also require recipes. Neither false declarations
nor an impure user-supplied factory can be proved safe by structural validation.

Use the one-argument `facts->net` only for a round trip of an unchanged source.
Use the two-argument form with original source facts and the ID map for rewrites.
Rewriting cannot be validated against a source that the caller has discarded.

## Rewrite contract and supported references

Rules are ordinary pure functions over facts, returning nil or an explicit
`{:rule ... :remove-facts #{...} :add-facts #{...} :id-map {...}}` proposal.
Rules run in supplied order, once per invocation. Every stage and the composed
result is validated. Failure exposes no partially rewritten Net or session.
Alias chains normalize to final surviving IDs; cycles, missing destinations,
protected-ID removal, unmapped cell deletion, and evidence changes are rejected.
Contraction requires both source wiring cells and the survivor to contain the exact
empty sentinel in content and strongest. Annotated nothing values are rejected.

The remapper handles graph references, ordered ports, declared ID parameters,
direct dictionary NodeId values, and outer-qualified relationship endpoints.
It explicitly adapts the existing slot-declaration index. Colliding slot-index
entries require the rule to select the surviving declaration; arbitrary merging
is rejected. Nested qualified paths, affected opaque references, dictionary-key
references, and values with unauditable captures need a separately reviewed adapter.
They are rejected rather than blindly walked/reinterpreted. Opaque objects still
round-trip unchanged. Unknown captures are rejected conservatively during contraction.

Pass binding descriptors, reserved shadowing boundaries, and TMS/TTMS source or
premise IDs in `:protected-ids`; opaque evidence references also reject retirement.
The generic engine does not infer those domain roles from node names. The proof
rules match only declared empty bi-sync links or duplicate empty endpoints for
the same slot and owner. Accessor rules reject populated owners/nested accessor
state and distinct keys/owners. They do not optimize lexical guards or compiler IR.

## Executable proofs and limits

`test/propagators/infra/network_facts/` contains codec, rewrite, accessor, and
rejection tests. The Meander example selects triples, then performs indexed joins;
an initial unordered six-pattern set search exceeded the deadline and was replaced.
There is no Meander runtime dependency in production.

The bi-sync proof reduces 3 cells / 3 propagators to 2 / 1 and verifies both remapped
write directions, consumers, ordinary conflicts, and external dictionary aliases.
Both the explicit indexed slot installer and current network-slot installer reduce
4 cells / 3 propagators to 3 / 2, with late reads/writes and stable repeated topology.
These are ordinary-value proofs, **not TTMS optimization support** or general
semantic-equivalence proofs for arbitrary supplied rules.

An optional compiler integration in `dev/` round-trips a compiler-produced Net,
runs both copies independently, and checks closure results and divergent late
updates. The pre-run representation is exact. Runtime construction allocates fresh
IDs even across two original runs, so post-run equality compares results and
shape counts/degrees, not UUID equality. The compiler is not optimized or changed.

Run all infrastructure tests with `clojure -M:facts-test`. Each var, including its
fixtures, has an independent 3,000 ms deadline; suite duration is uncapped. The
optional compiler integration needs compiler sources on the classpath and is not
a production dependency. See [verification evidence](net-facts-verification.md).
