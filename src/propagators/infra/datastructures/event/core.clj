(ns propagators.infra.datastructures.event.core
  "Discrete source-aware event partial information."
  (:require [clojure.set :as set]
            [propagators.infra.cells.value :as value]
            [propagators.infra.datastructures.compound-object.core :as obj]
            [propagators.infra.network :as net]))

(def fact-kind :event/fact)
(def content-kind :event/content)
(def projection-kind :event/projection)
(def protocol-id :pi/event)
(def protocol-cell-key :pi/event-cells)

(defn protocol-cell?
  [network cell-id]
  (contains? (net/network-dict-entry network protocol-cell-key) cell-id))

(defn mark-protocol-cell
  [network cell-id]
  (net/update-net-dict-entry network protocol-cell-key (fnil conj #{}) cell-id))

(def protocol-dict-key (obj/internal-metadata-key :pi :direct-protocol-id))
(def protocol-id-key (obj/internal-metadata-key :pi :protocol-id))
(def kind-key (obj/internal-metadata-key :event :kind))
(def input-id-key (obj/internal-metadata-key :event :input-id))
(def source-key (obj/internal-metadata-key :event :source))
(def timestamp-key (obj/internal-metadata-key :event :timestamp))
(def value-key (obj/internal-metadata-key :event :value))
(def source-state-key (obj/internal-metadata-key :event :source-state))
(def evidence-key (obj/internal-metadata-key :event :evidence))
(def supports-key (obj/internal-metadata-key :event :supports))
(def projection-facts-key (obj/internal-metadata-key :event :projection-facts))
(def fact-slots-key (obj/internal-metadata-key :event :fact-slots))
(def latest-state-key (obj/internal-metadata-key :event :latest-state))

(def active-state :active)
(def retracted-state :retracted)

(defn fact-key
  [input-id source timestamp]
  [input-id source timestamp])

(defn event-fact
  [{:keys [input-id source timestamp value source-state evidence supports]
    :or {source-state active-state}}]
  (net/assoc-net-dict-entry
   (obj/compound-object
    (cond-> {:slot timestamp
             :value value
             protocol-id-key protocol-id
             kind-key fact-kind
             input-id-key input-id
             source-key source
             timestamp-key timestamp
             value-key value
             source-state-key source-state}
      evidence (assoc evidence-key evidence)
      (seq supports) (assoc supports-key supports)))
   protocol-dict-key
   protocol-id))

(defn active-event
  [input-id source timestamp value]
  (event-fact {:input-id input-id
               :source source
               :timestamp timestamp
               :value value
               :source-state active-state}))

(defn retraction-event
  [input-id source timestamp]
  (event-fact {:input-id input-id
               :source source
               :timestamp timestamp
               :source-state retracted-state}))

(defn event-fact?
  [v]
  (= fact-kind (obj/slot-value v kind-key)))

(defn event-protocol-value?
  [v]
  (= protocol-id
     (if (net/network? v)
       (or (net/network-dict-entry v protocol-dict-key)
           (obj/slot-value v protocol-id-key))
       (obj/slot-value v protocol-id-key))))

(defn protocol-id-of
  [v]
  (when (event-protocol-value? v)
    protocol-id))

(defn input-id [fact] (obj/slot-value fact input-id-key))
(defn source [fact] (obj/slot-value fact source-key))
(defn timestamp [fact] (obj/slot-value fact timestamp-key))
(defn event-value [fact] (obj/slot-value fact value-key))
(defn source-state [fact] (obj/slot-value fact source-state-key))
(defn explicit-evidence [fact] (obj/slot-value fact evidence-key))
(defn fact-supports [fact] (obj/slot-value fact supports-key))

(defn active? [fact] (= active-state (source-state fact)))
(defn retracted? [fact] (= retracted-state (source-state fact)))

(defn event-content?
  [v]
  (= content-kind (obj/slot-value v kind-key)))

(defn event-projection?
  [v]
  (= projection-kind (obj/slot-value v kind-key)))

(defn projection-facts
  [v]
  (obj/slot-value v projection-facts-key))

(declare time-rank)

(defn later?
  "Compare two event timestamps using the same order as the cell merge."
  [a b]
  (pos? (compare (time-rank a) (time-rank b))))

(defn- source-identity-key
  [fact]
  [(input-id fact) (source fact)])

(defn- newer-fact
  [a b]
  (if (later? (timestamp b) (timestamp a))
    b
    a))

(defn- index-latest-state
  [facts]
  (reduce (fn [latest fact]
            (update latest (source-identity-key fact)
                    (fn [current]
                      (if current
                        (newer-fact current fact)
                        fact))))
          {}
          facts))

(defn- fact-slots
  [content]
  (cond
    (event-content? content)
    (or (obj/slot-value content fact-slots-key)
        (into {} (map (fn [fact]
                        [(fact-key (input-id fact)
                                   (source fact)
                                   (timestamp fact))
                         fact]))
              (mapv #(obj/slot-value content %)
                    (obj/public-slot-keys content))))

    (event-fact? content)
    {(fact-key (input-id content)
               (source content)
               (timestamp content))
     content}

    :else nil))

(defn- latest-state
  [content]
  (cond
    (event-content? content)
    (or (obj/slot-value content latest-state-key)
        (index-latest-state (vals (fact-slots content))))

    (event-fact? content)
    {(source-identity-key content) content}

    :else nil))

(defn- content-object
  [slots latest]
  (net/assoc-net-dict-entry
   (obj/compound-object
    (assoc slots
           protocol-id-key protocol-id
           kind-key content-kind
           fact-slots-key slots
           latest-state-key latest))
   protocol-dict-key
   protocol-id))

(defn content-value
  [facts]
  (let [slots (into {} (map (fn [fact]
                              [(fact-key (input-id fact)
                                         (source fact)
                                         (timestamp fact))
                               fact]))
                    facts)]
    (content-object slots (index-latest-state (vals slots)))))

(defn- content-facts
  [content]
  (cond
    (value/nothing? content) []
    (event-fact? content) [content]
    (event-content? content)
    (vals (fact-slots content))
    (event-projection? content)
    (or (projection-facts content) [])
	    :else value/contradiction))

(defn facts
  [content]
  (let [facts* (content-facts content)]
    (if (value/contradiction? facts*) [] facts*)))

(defn- same-fact?
  [a b]
  (and (= (input-id a) (input-id b))
       (= (source a) (source b))
       (= (timestamp a) (timestamp b))
       (= (event-value a) (event-value b))
       (= (source-state a) (source-state b))
       (= (fact-supports a) (fact-supports b))))

(defn- merge-fact
  [slots fact]
  (let [k (fact-key (input-id fact) (source fact) (timestamp fact))]
    (cond
      (not (event-fact? fact)) value/contradiction
      (contains? slots k) (if (same-fact? (get slots k) fact)
                            slots
                            value/contradiction)
      :else (assoc slots k fact))))

(declare fact-evidence)

(defn- facts-provenance
  [facts]
  (if (or (nil? facts) (value/contradiction? facts))
    #{}
    (into #{} (mapcat #(concat (fact-evidence %) (fact-supports %)))
           (filter event-fact? facts))))

(defn- event-contradiction
  [content & fact-groups]
  (value/add-contradiction-provenance
   (if (value/contradiction? content)
     content
     value/contradiction)
   (apply set/union #{} (map facts-provenance fact-groups))))

(defn merge-content
  [content update]
  (let [existing (if (value/nothing? content)
                   []
                   (content-facts content))
        incoming (content-facts update)]
    (cond
      (or (value/contradiction? existing)
          (value/contradiction? incoming))
      (event-contradiction content existing incoming)
      (empty? incoming) content
      :else
      (let [existing-slots (or (fact-slots content)
                               (into {} (map (fn [fact]
                                               [(fact-key (input-id fact)
                                                          (source fact)
                                                          (timestamp fact))
                                                fact]))
                                     existing))
            existing-latest (or (latest-state content)
                                (index-latest-state existing))
            merged (reduce
                    (fn [slots fact]
                      (if (value/contradiction? slots)
                        slots
                        (merge-fact slots fact)))
                    existing-slots
                    incoming)
            latest (when-not (value/contradiction? merged)
                     (reduce (fn [acc fact]
                               (clojure.core/update
                                acc
                                (source-identity-key fact)
                                (fn [current]
                                  (if current
                                    (newer-fact current fact)
                                    fact))))
                             existing-latest
                             incoming))]
        (if (value/contradiction? merged)
          (event-contradiction content existing incoming)
          (content-object merged latest))))))

(defn- evidence-timestamp?
  [x]
  (and (map? x)
       (contains? x :input-id)
       (contains? x :source)
       (contains? x :timestamp)))

(defn- evidence-identity-rank
  [e]
  [(pr-str (:input-id e))
   (pr-str (:source e))])

(defn- ticks [entry]
  (or (::ticks entry) {(:timestamp entry) 1}))

(defn- evidence-entry-rank [e]
  ;; Compare the size first, then the newest tick and its multiplicity,
  ;; and continue from there without expanding repeated paths.
  (let [counts (ticks e)]
    (conj (evidence-identity-rank e)
          (reduce +' (vals counts))
          (reduce (fn [older [revision n]] [revision n older]) []
                  (sort-by first (map (fn [[t n]] [(time-rank t) n]) counts))))))

(defn- newer-evidence-entry
  [a b]
  (if (later? (:timestamp b) (:timestamp a))
    b
    a))

(defn- canonical-evidence-set
  [xs]
  (set
   (vals
    (reduce (fn [latest e]
              (update latest
                      [(:input-id e) (:source e)]
                      (fn [current]
                        (if current
                          (newer-evidence-entry current e)
                          e))))
            {}
            xs))))

(defn- evidence-set-rank
  [xs]
  ["evidence-set"
   (mapv evidence-entry-rank
         (sort-by evidence-identity-rank
                  (canonical-evidence-set xs)))])

(defn- map-time-rank
  [m]
  (if (evidence-timestamp? m)
    ["evidence" (evidence-entry-rank m)]
    ["map"
     (mapv (fn [[k v]]
             [(pr-str k) (time-rank v)])
           (sort-by (comp pr-str key) m))]))

(defn- collection-time-rank
  [tag xs]
  [tag (mapv time-rank (sort-by pr-str xs))])

(defn- time-rank
  [t]
  (cond
    (number? t) ["scalar" t]
    (inst? t) ["scalar" (.getTime ^java.util.Date t)]
    (and (set? t) (every? evidence-timestamp? t)) (evidence-set-rank t)
    (map? t) (map-time-rank t)
    (set? t) (collection-time-rank "set" t)
    (sequential? t) (collection-time-rank "seq" t)
    :else ["value" (pr-str t)]))

(defn latest-facts-by-source-state
  [content]
  (or (latest-state content)
      (let [grouped (group-by (juxt input-id source) (facts content))]
        (into {}
              (map (fn [[k source-facts]]
                     [k (last (sort-by (comp time-rank timestamp)
                                       source-facts))]))
              grouped))))

(defn latest-facts-by-source
  [content]
  (into {}
        (keep (fn [[k latest]]
                (when (active? latest)
                  [k latest])))
        (latest-facts-by-source-state content)))

(defn latest-facts
  [content]
  (vals (latest-facts-by-source-state content)))

(defn active-facts
  [content]
  (vals (latest-facts-by-source content)))

(defn supports
  "Justifications selected by temporal inputs. Keep these independent of
  clock evidence. A premise revision is never an event source."
  [v]
  (cond
    (value/contradiction? v) (filter :support/premise (value/contradiction-provenance v))
    (and (net/network? v) (event-protocol-value? v)) (mapcat fact-supports (active-facts v))))

(defn active-values
  [content]
  (into {}
        (map (fn [fact]
               [[(input-id fact) (source fact)] (event-value fact)]))
        (active-facts content)))

(defn strongest-value
  [content]
  (let [active (active-facts content)]
    (if (empty? active)
      value/nothing
      (if (or (some (comp value/contradiction? event-value) active)
              (< 1 (count (set (map event-value active)))))
        (event-contradiction content active)
        (let [timestamp-counts (frequencies (map timestamp active))]
        (net/assoc-net-dict-entry
         (obj/compound-object
          (assoc (into {}
                      (map (fn [fact]
	                             [(if (= 1 (get timestamp-counts
	                                             (timestamp fact)))
	                                (timestamp fact)
	                                (fact-key (input-id fact)
	                                          (source fact)
	                                          (timestamp fact)))
	                              (event-value fact)]))
	                      active)
                  protocol-id-key protocol-id
	                kind-key projection-kind
                  projection-facts-key active))
         protocol-dict-key
         protocol-id))))))

(defn current
  "Read temporal content carried inside another protocol without changing
  the stored facts. A projection or a non-event value is already current."
  [v]
  (if (and (net/network? v) (or (event-content? v) (event-fact? v)))
    (strongest-value v)
    v))

(defn reading
  "Extract one agreed reading, preserving absence and contradiction."
  [v]
  (let [p (current v)]
    (if (and (net/network? p) (event-projection? p))
      (event-value (first (projection-facts p)))
      p)))

(defn fact-evidence
  [fact]
  (or (explicit-evidence fact)
      #{{:input-id (input-id fact)
         :source (source fact)
         :timestamp (timestamp fact)}}))

(defn includes-history?
  "Every fact and its explicit evidence remain intact in a larger history."
  [larger smaller]
  (let [slots (fact-slots larger)]
    (every? (fn [[key fact]]
              (when-let [candidate (get slots key)]
                (and (same-fact? candidate fact)
                     (= (fact-evidence candidate) (fact-evidence fact)))))
            (fact-slots smaller))))

(defn shared-history
  "Join independently supported observations of the same event inputs.
  Reject unrelated signals and disagreeing claims, including evidence."
  [values]
  (when (and (every? event-content? values)
             (apply = (map #(into #{} (map input-id) (facts %)) values)))
    (let [all (reduce merge-content values)]
      (when (and (not (value/contradiction? all))
                 (every? #(includes-history? all %) values))
        all))))

(defn same-source-compatible?
  [facts]
  (let [by-source (group-by :source (mapcat fact-evidence facts))]
    (every? (fn [[_ xs]]
              (= 1 (count (set (map :timestamp xs)))))
            by-source)))

(defn compatible?
  [contents]
  (same-source-compatible? (mapcat active-facts contents)))

(defn combined-evidence
  [contents]
  (set (mapcat fact-evidence (mapcat active-facts contents))))

(defn evidence
  [content]
  (set (mapcat fact-evidence (facts content))))

(defn- event-bearing?
  [v]
  (or (event-content? v)
      (event-fact? v)
      (event-projection? v)))

(defn- cartesian-product
  [colls]
  (reduce (fn [tuples xs]
            (for [tuple tuples
                  x xs]
              (conj tuple x)))
          [[]]
          colls))

(defn- lifted? [fact]
  (let [origin (source fact)]
    (and (vector? origin) (= :event/derived (first origin))
         (set? (peek origin)) (set? (timestamp fact)))))

(defn stamps
  "Record each source revision, including withdrawals. At a join one
  source can arrive over several paths. Distinguish a mixed revision
  from its settled successor without storing one entry per path."
  [facts]
  (let [entries (mapcat (fn [fact]
                          (if (lifted? fact)
                            (timestamp fact)
                            [{:input-id (input-id fact) :source (source fact)
                              :timestamp (timestamp fact)}]))
                        facts)]
    (set (for [[_ group] (group-by (juxt :input-id :source) entries)]
           (if (next group)
             (assoc (reduce newer-evidence-entry group)
                    ::ticks (apply merge-with +' (map ticks group)))
             (first group))))))

(defn- origins [fact]
  (if (lifted? fact)
    (peek (source fact))
    [[(input-id fact) (source fact)]]))

(defn- choices [content base]
  (if (event-bearing? content)
    (for [fact (latest-facts content)] {:value (event-value fact) :fact fact})
    (when-not (value/unusable? base) [{:value base}])))

(defn- derived [claim-id f clock conflict reasons tuple]
  (let [facts (keep :fact tuple)
        evidence (canonical-evidence-set (mapcat fact-evidence facts))
        active (and (every? active? facts) (or conflict (same-source-compatible? facts)))]
    (event-fact {:input-id claim-id
                 :source [:event/derived claim-id (into #{} (mapcat origins) facts)]
                 :timestamp clock
                 :evidence (or conflict evidence)
                 :supports (or reasons (into #{} (mapcat fact-supports) facts))
                 :source-state (if active active-state retracted-state)
                 :value (when active
                          (if conflict value/contradiction (apply f (map :value tuple))))})))

(defn lift
  "Lift a scalar function over the current source tuples. A withdrawn or
  incompatible tuple must retire even when other tuples remain active."
  [claim-id f arg-contents arg-bases]
  (when (some event-bearing? arg-contents)
    (let [events (filter event-bearing? arg-contents)
          clock (stamps (mapcat latest-facts events))
          conflict (when (some value/contradiction? arg-bases)
                     (combined-evidence events))
          reasons (when conflict (into #{} (mapcat supports) events))]
      (if-let [tuples (seq (cartesian-product (map choices arg-contents arg-bases)))]
        (content-value (map #(derived claim-id f clock conflict reasons %) tuples))
        value/nothing))))
