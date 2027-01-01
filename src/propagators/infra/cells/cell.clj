(ns propagators.infra.cells.cell
  (:require [propagators.infra.cells.value :as value]
            [propagators.infra.graph :as graph]
            [propagators.infra.ids :as ids]))

(defrecord Cell [name content strongest])

(defn cell?
  [x]
  (and (map? x)
       (contains? x :content)
       (contains? x :strongest)))

(defn cell
  ([content strongest]
   (cell :cell/anonymous content strongest))
  ([name content strongest]
   (->Cell name content strongest)))

(def make-cell cell)

(defn cell-name [c]
  (or (:name c) :cell/anonymous))

(defn cell-content [c]
  (:content c))

(defn cell-strongest
  "Strongest slot of a cell."
  [c]
  (:strongest c))

;; Network depends on cell. Resolve its Vars only after both namespaces load.
(def ^:private as-net (delay (requiring-resolve 'propagators.infra.network/as-net)))
(def ^:private assoc-node (delay (requiring-resolve 'propagators.infra.network/assoc-net-node)))
(def ^:private assoc-cell (delay (requiring-resolve 'propagators.infra.network/assoc-net-cell)))

(defn construct-cell
  ([] (construct-cell (ids/new-node-id)))
  ([id] (construct-cell id id value/nothing value/nothing))
  ([id content strongest] (construct-cell id id content strongest))
  ([id name content strongest]
   (fn [arg]
     (let [n (@assoc-node (@as-net arg) id (graph/blank-node))]
       [id (@assoc-cell n id (cell name content strongest))]))))
