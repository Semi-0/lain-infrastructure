(ns propagators.infra.datastructures.compound-object.core
  "Core compound-object representation and accessors."
  (:require [propagators.infra.cells.cell :as cell]
            [propagators.infra.cells.value :as value]
            [propagators.infra.datastructures.named-network :as named]
            [propagators.infra.graph :as graph]
            [propagators.infra.ids :as ids]
            [propagators.infra.message :refer [message]]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.propagator :as prop]))

(def slot-sync-key :slot-sync)
(def reduce-sync-key :reduce-sync)
(def slot-declarations-key :slot-declarations)
(def internal-metadata-prefix :compound/internal)

(defn internal-metadata-key
  [& path]
  (into [internal-metadata-prefix] path))

(def slot-index-key :slot-index)
(def reduce-index-key :reduce-index)
(def read-only-slots-key :read-only-slots)

(defn empty-compound-object
  "A named network with no public slots."
  []
  (net/net-with-dict net/empty-net {slot-index-key {}}))

(defn add-slot-cell
  [n slot-key slot-value]
  (let [slot-id (or (net/network-dict-entry n slot-key)
                    (ids/new-node-id))
        fresh? (not (contains? (net/net-env n) slot-id))]
    (-> (cond-> n fresh? (net/assoc-net-node slot-id (graph/blank-node)))
        (nb/seed-cell slot-id slot-value)
        (net/assoc-net-dict-entry slot-key slot-id)
        (net/update-net-dict-entry slot-index-key
                                   #(assoc (or % {}) slot-key #{})))))

(defn map-compound-object
  [m]
  (reduce-kv add-slot-cell (empty-compound-object) m))

(defn vector-compound-object
  [v]
  (-> (reduce-kv add-slot-cell (empty-compound-object) v)
      (add-slot-cell :count (count v))
      (net/assoc-net-dict-entry read-only-slots-key #{:count})))

(defn compound-object
  "Normalize ordinary compound values into the named-network slot representation."
  [x]
  (cond
    (value/nothing? x) (empty-compound-object)
    (named/named-network? x) x
    (or (net/net? x)
        (ids/node-id? x)
        (cell/cell? x)
        (prop/prop? x)) value/contradiction
    (vector? x) (vector-compound-object x)
    (map? x) (map-compound-object x)
    (value/contradiction? x) value/contradiction
    :else value/contradiction))

(defn slot-cell-id [collection slot-key]
  (let [collection-net (compound-object collection)]
    (when-not (value/contradiction? collection-net)
      (net/network-dict-entry collection-net slot-key))))

(defn- absent-field? [x k]
  ;; Protocol probes use keywords and internal paths. Plain networks can
  ;; also be maps, but their fields live in the network dictionary.
  (and (or (keyword? k) (and (vector? k) (= internal-metadata-prefix (first k))))
       (if (vector? x)
         (not= k :count)
         (and (or (instance? clojure.lang.PersistentArrayMap x)
                  (instance? clojure.lang.PersistentHashMap x))
              (not (contains? x k))
              (not (net/net? x))))))

(defn- read-slot [x k read-cell]
  (when (and (or (map? x) (vector? x)) (not (absent-field? x k)))
    (let [n (compound-object x)]
      (when-not (value/contradiction? n)
        (when-let [id (net/network-dict-entry n k)]
          (read-cell n id))))))

(defn slot-strongest [collection slot-key]
  (read-slot collection slot-key net/network-cell-strongest))

(defn slot-content [collection slot-key]
  (read-slot collection slot-key net/network-cell-content))

(def slot-value slot-strongest)

(defn internal-slot-key?
  [k]
  (or (= k slot-index-key)
      (= k reduce-index-key)
      (= k slot-declarations-key)
      (= k read-only-slots-key)
      (ids/node-id? k)
      (and (vector? k)
           (contains? #{slot-sync-key
                        reduce-sync-key
                        internal-metadata-prefix}
                      (first k)))))

(defn public-slot-keys
  [collection]
  (let [collection-net (compound-object collection)]
    (if (value/contradiction? collection-net)
      #{}
      (->> (keys (net/net-dict-or-empty collection-net))
           (remove internal-slot-key?)
           set))))

(defn read-only-slot?
  [collection-net slot-key]
  (contains? (get (net/net-dict-or-empty collection-net) read-only-slots-key #{})
             slot-key))

(defn read-only-slot-messages
  [parent-id collection-net slot-key]
  (let [slot-value (slot-strongest collection-net slot-key)]
    (if (value/unusable? slot-value)
      []
      [(message parent-id slot-value)])))
