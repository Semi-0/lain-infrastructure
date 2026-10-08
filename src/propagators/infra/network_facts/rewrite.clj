(ns propagators.infra.network-facts.rewrite
  "Immutable proposals, conservative reference checks and declared ID remapping."
  (:require [clojure.set :as set]
            [propagators.infra.cells.value :as value]
            [propagators.infra.datastructures.compound-object.core :as compound]
            [propagators.infra.ids :as ids]
            [propagators.infra.network-facts.export :as e]
            [propagators.infra.network-facts.import :as i]))

(defn normalize-id-map [id-map]
  (e/normalize-id-map id-map))

(defn- empty-cell? [index id]
  (let [entity [:env id]]
    (and (= :cell (e/one index entity :entry/kind))
         (= value/nothing (e/one index entity :cell/content))
         (= value/nothing (e/one index entity :cell/strongest)))))

(defn- validate-aliases [source target id-map protected]
  (doseq [[from to] id-map]
    (if (and (ids/node-id? from) (ids/node-id? to)
             (contains? source [:env from]) (contains? source [:env to])
             (contains? target [:env to]))
      nil
      (e/fail :missing-alias-destination {:from from :to to}))
    (if (contains? protected from)
      (e/fail :protected-id {:id from})
      nil)
    (if (and (empty-cell? source from) (empty-cell? source to)
             (empty-cell? target to))
      nil
      (e/fail :populated-contraction {:from from :to to}))
    (if (or (contains? target [:env from]) (contains? target [:graph from]))
      (e/fail :retired-id-present {:id from})
      nil)))

(defn- remap-qualified [mapping key]
  (if (and (vector? key) (= 2 (count key)) (vector? (first key)))
    (let [[path id] key]
      (if (= [:outer] path)
        [path (get mapping id id)]
        (if (seq (set/intersection (set (keys mapping)) (e/ids-in key)))
          (e/fail :unsupported-qualified-reference {:key key})
          key)))
    (e/fail :invalid-relationship-key {:key key})))

(defn- remap-entity [mapping entity]
  (case (first entity)
    :graph [:graph (get mapping (second entity) (second entity))]
    :env [:env (get mapping (second entity) (second entity))]
    :relationship [:relationship (remap-qualified mapping (second entity))]
    ;; Dictionary keys and auxiliary entity identities are labels, not references.
    :dict entity
    :field entity
    :recipe entity
    :port entity
    :parameter entity
    :net/root entity
    (e/fail :unknown-entity {:entity entity})))

(defn- remap-slot-index [index mapping]
  (if (nil? index)
    nil
    (if (map? index)
      (reduce-kv
       (fn [result owner slots]
         (let [owner-id (get mapping owner owner)
               mapped-slots
               (reduce-kv
                (fn [result key parents]
                  (assoc result key
                         (reduce-kv
                          (fn [result parent declaration]
                            (let [parent-id (get mapping parent parent)
                                  previous (get result parent-id)]
                              (if (or (nil? previous) (= previous declaration))
                                (assoc result parent-id declaration)
                                (e/fail :slot-index-collision {:parent parent-id}))))
                          (with-meta {} (meta parents)) parents)))
                (with-meta {} (meta slots)) slots)
               previous (get result owner-id)]
           (if (or (nil? previous) (= previous mapped-slots))
             (assoc result owner-id mapped-slots)
             (e/fail :slot-index-collision {:owner owner-id}))))
       (with-meta {} (meta index)) index)
      (e/fail :invalid-slot-index {:declarations index}))))

(defn- remap-fact [index mapping [entity attribute value]]
  (let [retired (set (keys mapping))
        _ (if (and (seq retired)
                   (not (contains? #{:propagator/activate :recipe/factory} attribute))
                   (not (e/inspectable-value? value)))
            (e/fail :uninspectable-reference {:entity entity :attribute attribute})
            nil)
        references? (and (seq retired) (seq (set/intersection retired (e/ids-in value))))
        entity* (remap-entity mapping entity)
        value*
        (cond
          (contains? #{:graph/input :graph/output :relationship/parent
                       :relationship/child :net/graph-node :net/env-entry
                       :net/relationship-node} attribute)
          (remap-entity mapping value)

          (= :port/cell attribute) (get mapping value value)

          (and (= :parameter/value attribute)
               (true? (e/one index entity :parameter/id?)))
          (get mapping value value)

          (and (= :dictionary/value attribute) (ids/node-id? value))
          (get mapping value value)

          (and (= :dictionary/value attribute)
               (= compound/slot-declarations-key (second entity)))
          (remap-slot-index value mapping)

          references?
          (e/fail :unsupported-opaque-reference {:entity entity :attribute attribute})

          :else value)]
    [entity* attribute value*]))

(defn- validate-evidence [source target id-map]
  (doseq [entity (i/members source :net/env-entry)]
    (let [id (second entity)
          kind (e/one source entity :entry/kind)]
      (case kind
        :cell
        (if (contains? id-map id)
          nil
          (if (= (get source entity) (get target entity))
            nil
            (e/fail :cell-evidence-changed {:id id})))
        :opaque
        (if (= (get source entity) (get target entity))
          nil
          (e/fail :opaque-entry-changed {:id id}))
        :propagator nil
        (e/fail :unknown-entry {:entity entity})))))

(defn validate-rewrite
  "Validate a completed rewrite against its source; never invoke a factory.
  Recipes are trusted complete declarations of executable dependencies."
  ([source facts id-map] (validate-rewrite source facts id-map {}))
  ([source facts id-map {:keys [protected-ids] :or {protected-ids #{}}}]
   (i/validate-facts source)
   (i/validate-facts facts)
   (let [mapping (normalize-id-map id-map)
         before (e/index-facts source)
         after (e/index-facts facts)]
     (validate-aliases before after mapping protected-ids)
     (doseq [id protected-ids]
       (if (and (contains? before [:env id]) (not (contains? after [:env id])))
         (e/fail :protected-id {:id id})
         nil))
     (validate-evidence before after mapping)
     (i/validate-reconstruction facts source mapping)
     {:valid? true :id-map mapping})))

(defn- apply-proposal [facts proposal mapping options]
  (let [{:keys [rule remove-facts add-facts id-map]} proposal]
    (if (and rule (set? remove-facts) (set? add-facts) (map? id-map)
             (set/subset? remove-facts facts)
             (every? (fn [[id destination]]
                       (if (contains? mapping id)
                         (= destination (get mapping id))
                         true)) id-map))
      nil
      (e/fail :invalid-proposal {:proposal proposal}))
    (let [aliases (normalize-id-map (merge mapping id-map))
          proposed (set/union (set/difference facts remove-facts) add-facts)
          index (e/index-facts proposed)
          remapped (into #{} (map (partial remap-fact index aliases)) proposed)]
      (validate-rewrite facts remapped (select-keys aliases (keys id-map)) options)
      {:facts remapped :id-map aliases
       :change {:rule rule :removed (count remove-facts) :added (count add-facts)}})))

(defn rewrite-facts
  "Apply supplied pure rule functions in order. A rule returns one explicit
  proposal or nil. Each accepted stage is validated; failure returns no result."
  ([facts rules] (rewrite-facts facts rules {}))
  ([facts rules options]
   (i/validate-facts facts)
   (let [result
         (reduce
          (fn [state rule]
            (if (fn? rule)
              (if-let [proposal (rule (:facts state))]
                (let [next (apply-proposal (:facts state) proposal (:id-map state) options)]
                  (assoc next :report (conj (:report state) (:change next))))
                state)
              (e/fail :invalid-rule {:rule rule})))
          {:facts facts :id-map {} :report []} rules)]
     (validate-rewrite facts (:facts result) (:id-map result) options)
     (dissoc result :change))))
