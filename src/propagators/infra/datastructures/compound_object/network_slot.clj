(ns propagators.infra.datastructures.compound-object.network-slot
  "Demand-driven compound-object slots backed by a structural inner network."
  (:require [propagators.infra.cells.cell :as cell]
            [propagators.infra.cells.value :as value]
            [propagators.infra.datastructures.compound-object.merge :as compound-merge]
            [propagators.infra.datastructures.compound-object.patch :as compound-patch]
            [propagators.infra.datastructures.evidence-set :as evidence]
            [propagators.infra.effectful-execution :as effect]
            [propagators.infra.effectful-sync :as sync]
            [propagators.infra.ids :as ids]
            [propagators.infra.message :refer [message]]
            [propagators.infra.network :as net]
            [propagators.infra.network-patch :as patch]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.propagator :as prop]
            [propagators.infra.scoped-address :as scoped]))

(def ^:dynamic *network-slot-observer*
  "Debug hook for measuring accessor routing. Bound by benchmark/debug tooling."
  nil)

(defmacro observe-network-slot!
  [event]
  `(when *network-slot-observer*
     (*network-slot-observer* ~event)))

(defn- seed-accessor-avatars
  [stable-net slot-key parent-net parent-ids]
  (reduce
   (fn [n parent-id]
     (if-not (contains? (net/net-env parent-net) parent-id)
       n
       (let [n0 (compound-merge/ensure-accessor-avatar n slot-key parent-id)
             avatar-id (compound-merge/accessor-avatar-id slot-key parent-id)
             avatar (get (net/net-env n0) avatar-id)
             parent (net/network-env-lookup parent-net parent-id)
             merge-cell-entry (requiring-resolve
                               'propagators.infra.cells.merge/merge-cell-entry)]
         (net/assoc-net-cell
          n0
          avatar-id
          (merge-cell-entry avatar (cell/cell-content parent) parent-net)))))
   stable-net
   parent-ids))

(defn- accessor-seed-ids
  [slot-key parent-ids]
  (mapv #(compound-merge/accessor-avatar-id slot-key %) parent-ids))

(defn- network-cell-present?
  [n id]
  (and (contains? (net/net-env n) id)
       (contains? (net/net-graph n) id)))

(defn existing-slot-cell-id
  "Return an already-declared outer cell for `slot-key`, when unambiguous.

  `preferred-id` wins when it is already a declared parent. Otherwise this
  returns the sole locally addressable parent. Internal nested-network cell ids
  are deliberately not exposed as outer-network cells."
  ([network slot-key collection-id]
   (existing-slot-cell-id network slot-key collection-id nil))
  ([network slot-key collection-id preferred-id]
   (let [collection (-> network
                        (net/network-cell-strongest collection-id)
                        compound-merge/as-accessor-network)
         parent-ids (when-not (value/contradiction? collection)
                      (->> (compound-merge/accessor-parent-ids collection slot-key)
                           (filter #(network-cell-present? network %))
                           distinct
                           vec))]
     (cond
       (some #{preferred-id} parent-ids) preferred-id
       (= 1 (count parent-ids)) (first parent-ids)
       :else nil))))

(defn- dispatch-address-present?
  [n id]
  (and (scoped/address? id)
       (contains? (net/net-dict-or-empty n) id)))

(defn- messageable-parent?
  [parent-net parent-id]
  (or (network-cell-present? parent-net parent-id)
      (dispatch-address-present? parent-net parent-id)))

(defn- run-accessor-inner-net
  [stable-net slot-key parent-net seed-parent-ids]
  (let [parent-ids (compound-merge/accessor-parent-ids stable-net slot-key)
        seed-parent-ids* (distinct
                          (concat seed-parent-ids
                                  (filter #(contains? (net/net-env parent-net) %)
                                          parent-ids)))
        exec-net (seed-accessor-avatars stable-net
                                        slot-key
                                        parent-net
                                        seed-parent-ids*)
        parent-ids (compound-merge/accessor-parent-ids stable-net slot-key)
        [_ after _updated*] (effect/execute-subnet
                             exec-net
                             (fn [subnet _updated*] subnet)
                             (fn [_subnet]
                               (accessor-seed-ids slot-key seed-parent-ids*)))]
    {:executed-net after
     :parent-ids parent-ids}))

(defn- equivalent-to-parent?
  [parent-net parent-id v]
  (and (contains? (net/net-env parent-net) parent-id)
       (sync/strongest-equivalent?
        v
        (net/network-cell-strongest parent-net parent-id)
        parent-net)))

(defn- message-value
  [v]
  (if (evidence/evidence-set? v)
    (evidence/strongest v)
    v))

(defn- source-slot-message
  [collection-net slot-key parent-id parent-net]
  (let [v (compound-merge/source-slot-value collection-net slot-key)]
    (if (or (not (compound-merge/source-slot-present? collection-net slot-key))
            (value/nothing? v)
            (not (messageable-parent? parent-net parent-id))
            (equivalent-to-parent? parent-net parent-id v))
      []
      [(message parent-id (message-value v))])))

(defn- source-slot-messages
  [collection-net slot-key parent-net]
  (vec (mapcat #(source-slot-message collection-net slot-key % parent-net)
               (compound-merge/accessor-parent-ids collection-net slot-key))))

(defn- peer-accessor-messages
  [collection-net slot-key parent-net]
  (let [parent-ids (filter #(network-cell-present? parent-net %)
                           (compound-merge/accessor-parent-ids collection-net slot-key))]
    (vec
     (for [from-id parent-ids
           :let [entry (net/network-env-lookup parent-net from-id)
                 v (message-value (cell/cell-content entry))]
           :when (not (value/nothing? v))
           to-id parent-ids
           :when (and (not= from-id to-id)
                      (messageable-parent? parent-net to-id)
                      (not (equivalent-to-parent? parent-net to-id v)))]
       (message to-id v)))))

(defn- projected-accessor-messages
  [executed-net slot-key parent-ids parent-net]
  (->> parent-ids
       (keep (fn [parent-id]
               (let [avatar-id (compound-merge/accessor-avatar-id slot-key parent-id)]
                 (when (and (messageable-parent? parent-net parent-id)
                            (contains? (net/net-env executed-net) avatar-id))
                   (let [v (net/network-cell-strongest executed-net avatar-id)]
                     (when-not (or (value/nothing? v)
                                   (equivalent-to-parent? parent-net parent-id v))
                       (message parent-id (message-value v))))))))
       vec))

(defn- accessor-synced?
  [collection-net slot-key parent-net]
  (let [parent-ids* (compound-merge/accessor-parent-ids collection-net slot-key)
        dispatch-ids (filter #(dispatch-address-present? parent-net %) parent-ids*)
        parent-ids (filter #(network-cell-present? parent-net %) parent-ids*)]
    (and (empty? dispatch-ids)
         (or (empty? parent-ids)
             (let [baseline (net/network-cell-strongest parent-net (first parent-ids))]
               (every? #(sync/strongest-equivalent?
                         baseline
                         (net/network-cell-strongest parent-net %)
                         parent-net)
                       (rest parent-ids)))))))

(defn- network-slot-messages
  [collection-id slot-key parent-id parent-net collection-net]
  (let [known-parent? (contains? (compound-merge/accessor-parent-ids collection-net slot-key)
                                 parent-id)]
    (if-not known-parent?
      (let [source-messages (source-slot-message collection-net
                                                 slot-key
                                                 parent-id
                                                 parent-net)
            declaration (compound-merge/accessor-declaration
                         slot-key
                         parent-id)
            child-ids (compound-merge/accessor-declaration-child-ids
                       collection-net
                       slot-key
                       parent-id)
            msgs (into [(compound-patch/accessor-declaration
                         collection-id
                         declaration
                         child-ids)]
                       source-messages)]
        (observe-network-slot! {:slot-key slot-key
                                :branch :declare
                                :known-parent? false
                                :source-count (count source-messages)
                                :message-count (count msgs)})
        msgs)
      (let [stable-net (compound-merge/refine-accessor-network collection-net)
            source-messages (source-slot-messages stable-net slot-key parent-net)
            peer-messages (peer-accessor-messages stable-net slot-key parent-net)]
        (if (or (seq source-messages)
                (seq peer-messages)
                (accessor-synced? stable-net slot-key parent-net))
          (let [msgs (into source-messages peer-messages)]
            (observe-network-slot! {:slot-key slot-key
                                    :branch (cond
                                              (seq source-messages) :source
                                              (seq peer-messages) :peer
                                              :else :synced)
                                    :known-parent? true
                                    :source-count (count source-messages)
                                    :peer-count (count peer-messages)
                                    :message-count (count msgs)})
            msgs)
          (let [{:keys [executed-net parent-ids]}
                (run-accessor-inner-net stable-net
                                        slot-key
                                        parent-net
                                        [parent-id])
                msgs (projected-accessor-messages executed-net
                                                  slot-key
                                                  parent-ids
                                                  parent-net)]
            (observe-network-slot! {:slot-key slot-key
                                    :branch :inner-run
                                    :known-parent? true
                                    :parent-count (count parent-ids)
                                    :message-count (count msgs)})
            msgs))))))

(declare network-slot-activation)

(defn- peer-watchers [n collection key parent peers]
  ;; A forwarded struct can arrive after a reader has already been attached.
  ;; Its field cell listens to the original struct. Also wake this alias on
  ;; subsequent field updates, without duplicating an existing local wire.
  (let [g (net/net-graph n)
        entries (net/net-env n)
        name [:compound-object/network-slot key]]
    (for [peer peers
          :when (and (not= parent peer) (network-cell-present? n peer)
                     (not-any? #(and (contains? (:inputs (g %)) collection)
                                     (= name (prop/prop-name (entries %))))
                               (:outputs (g peer))))]
      (patch/declare-propagator
       (compound-merge/peer-slot-id key peer collection)
       name [peer collection] [peer collection]
       (network-slot-activation key peer collection)))))

(defn network-slot-activation
  [slot-key parent-id collection-id]
  (fn [_inputs _outputs parent-net]
    (let [collection-net (-> parent-net
                             (net/network-cell-strongest collection-id)
                             compound-merge/as-accessor-network)]
      (if (value/contradiction? collection-net)
        [(message collection-id value/contradiction)]
        (let [messages (network-slot-messages collection-id slot-key parent-id
                                              parent-net collection-net)
              peers (compound-merge/accessor-parent-ids collection-net slot-key)]
          (if (< 1 (count peers))
            (into messages (peer-watchers parent-net collection-id slot-key parent-id peers))
            messages))))))

(defn p:network-slot
  [slot-key parent-id collection-id]
  (let [prop-id (ids/new-node-id)
        activate (network-slot-activation slot-key parent-id collection-id)]
    (fn [network]
      ((prop/construct-propagator
        prop-id
        [:compound-object/network-slot slot-key]
        activate
        [parent-id collection-id]
        [parent-id collection-id])
       network))))

(defn install-slot-access
  "Return `[cell-id prop-ids network]` for one slot access.

  Existing outer slot cells are returned directly. Missing or ambiguous slots
  retain the general live accessor behavior by declaring `fallback-id`."
  [network slot-key collection-id fallback-id]
  (if-let [cell-id (existing-slot-cell-id network
                                          slot-key
                                          collection-id
                                          fallback-id)]
    [cell-id [] network]
    (let [network* (nb/ensure-cell network fallback-id)
          [prop-id network'] ((p:network-slot slot-key fallback-id collection-id)
                              network*)]
      [fallback-id [prop-id] network'])))

(defn p:network-car [elem-id collection-id]
  (p:network-slot :car elem-id collection-id))

(defn p:network-cdr [elem-id collection-id]
  (p:network-slot :cdr elem-id collection-id))

(defn p:network-cons
  [head-id tail-id collection-id]
  (fn [network]
    (let [[car-prop n] (nb/install-propagator network
                                              (p:network-car head-id collection-id))
          [cdr-prop n] (nb/install-propagator n
                                              (p:network-cdr tail-id collection-id))]
      [[car-prop cdr-prop] n])))
