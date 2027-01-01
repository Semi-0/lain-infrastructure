(ns propagators.infra.compound-object-network-slot-test
  (:require [clojure.test :refer [deftest is testing]]
            [propagators.infra.cells.merge :as merge]
            [propagators.infra.cells.value :as value]
            [propagators.infra.core :as core]
            [propagators.infra.datastructures.compound-object :as obj]
            [propagators.infra.datastructures.compound-object.patch :as compound-patch]
            [propagators.infra.datastructures.compound-object.network-slot :as network-slot]
            [propagators.infra.datastructures.named-network :as named]
            [propagators.infra.datastructures.tms.core :as tms]
            [propagators.infra.helpers.task-queue :as tq]
            [propagators.infra.ids :refer [new-node-id]]
            [propagators.infra.message :as msg]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.propagator :as prop]
            [propagators.infra.scoped-address :as scoped]))

(defn- prop-count
  [n]
  (count (filter prop/prop? (vals (net/net-env n)))))

(defn- cell-count
  [n]
  (count (remove prop/prop? (vals (net/net-env n)))))

(defn- run-network-slot
  [slot-key coll-value parent-value]
  (let [parent (new-node-id)
        coll (new-node-id)
        n0 (nb/install-cells [parent coll])
        [slot-prop n1] ((obj/p:network-slot slot-key parent coll) n0)
        n2 (cond-> (nb/seed-cell n1 coll coll-value)
             (not= ::none parent-value) (nb/seed-cell parent parent-value))
        n3 (nb/run-propagators n2 [slot-prop])]
    {:net n3
     :parent parent
     :coll coll
     :prop slot-prop
     :parent-value (net/network-cell-value n3 parent)
     :collection-value (net/network-cell-value n3 coll)}))

(deftest network-slot-install-does-not-touch-collection-cell
  (let [parent (new-node-id)
        coll (new-node-id)
        n0 (nb/install-cells [parent coll])
        [_slot-prop n1] ((obj/p:network-slot :x parent coll) n0)]
    (is (value/nothing? (net/network-cell-value n1 coll)))))

(deftest network-slot-activation-emits-accessor-declaration
  (let [parent (new-node-id)
        coll (new-node-id)
        n0 (nb/install-cells [parent coll])
        [m] ((network-slot/network-slot-activation :x parent coll) nil nil n0)]
    (is (= coll (msg/message-id m)))
    (is (= compound-patch/accessor-declaration-op (:op m)))
    (is (= 4 (count (:child-ids m))))
    (is (= #{parent}
           (obj/accessor-parent-ids (msg/message-value m) :x)))))

(deftest accessor-declaration-is-refined-in-cell-content
  (let [parent (new-node-id)
        declaration (obj/accessor-declaration :x parent)
        merged (merge/cell-merge value/nothing declaration net/empty-net)]
    (is (obj/accessor-network? merged))
    (is (= #{parent}
           (obj/accessor-parent-ids merged :x)))
    (is (some? (net/network-dict-entry
                merged
                (obj/internal-metadata-key :accessor :x :canonical-cell))))
    (is (some? (net/network-dict-entry
                merged
                (obj/internal-metadata-key :accessor :x :avatar parent))))))

(deftest accessor-declaration-merge-is-idempotent
  (let [parent (new-node-id)
        declaration (obj/accessor-declaration :x parent)
        once (merge/cell-merge value/nothing declaration net/empty-net)
        twice (merge/cell-merge once declaration net/empty-net)]
    (is (= (cell-count once) (cell-count twice)))
    (is (= (prop-count once) (prop-count twice)))
    (is (= true (named/named-network->= once twice)))
    (is (= true (named/named-network->= twice once)))))

(deftest accessor-declaration-merge-is-order-independent
  (let [p1 (new-node-id)
        p2 (new-node-id)
        d1 (obj/accessor-declaration :x p1)
        d2 (obj/accessor-declaration :x p2)
        left (-> value/nothing
                 (merge/cell-merge d1 net/empty-net)
                 (merge/cell-merge d2 net/empty-net))
        right (-> value/nothing
                  (merge/cell-merge d2 net/empty-net)
                  (merge/cell-merge d1 net/empty-net))]
    (is (= #{p1 p2} (obj/accessor-parent-ids left :x)))
    (is (= #{p1 p2} (obj/accessor-parent-ids right :x)))
    (is (= 1 (count (filter #(= (obj/internal-metadata-key :accessor :x :canonical-cell) %)
                            (keys (net/net-dict-or-empty left))))))
    (is (= true (named/named-network->= left right)))
    (is (= true (named/named-network->= right left)))))

(deftest accessor-declaration-installs-canonical-cell-and-parent-routes
  (let [p1 (new-node-id)
        p2 (new-node-id)
        merged (-> value/nothing
                   (merge/cell-merge (obj/accessor-declaration :x p1) net/empty-net)
                   (merge/cell-merge (obj/accessor-declaration :x p2) net/empty-net))
        dict (net/net-dict-or-empty merged)
        sync-prefix (obj/internal-metadata-key :accessor-sync)
        sync-key? #(and (vector? %)
                        (= sync-prefix
                           (vec (take (count sync-prefix) %))))]
    (is (some? (get dict (obj/internal-metadata-key :accessor :x :canonical-cell))))
    (is (some? (get dict (obj/internal-metadata-key :accessor :x :avatar p1))))
    (is (some? (get dict (obj/internal-metadata-key :accessor :x :avatar p2))))
    (is (= 4 (count (filter sync-key? (keys dict)))))))

(deftest slot-access-reuses-one-existing-outer-cell
  (let [parent (new-node-id)
        fallback (new-node-id)
        coll (new-node-id)
        n0 (nb/install-cells [parent fallback coll])
        [slot-prop n1] ((obj/p:slot :x parent coll) n0)
        n2 (nb/run-propagators n1 [slot-prop])
        prop-count-before (prop-count n2)
        [cell-id prop-ids n3] (obj/install-slot-access n2 :x coll fallback)]
    (is (= parent cell-id))
    (is (empty? prop-ids))
    (is (= prop-count-before (prop-count n3)))
    (is (= n2 n3))))

(deftest slot-access-declares-one-live-fallback-for-a-missing-slot
  (let [fallback (new-node-id)
        coll (new-node-id)
        n0 (nb/install-cells [fallback coll])
        [cell-id prop-ids n1] (obj/install-slot-access n0 :x coll fallback)]
    (is (= fallback cell-id))
    (is (= 1 (count prop-ids)))
    (is (= (inc (prop-count n0)) (prop-count n1)))))

(deftest slot-access-does-not-pick-an-arbitrary-parent
  (let [p1 (new-node-id)
        p2 (new-node-id)
        fallback (new-node-id)
        coll (new-node-id)
        n0 (nb/install-cells [p1 p2 fallback coll])
        [p1-prop n1] ((obj/p:slot :x p1 coll) n0)
        n2 (nb/run-propagators n1 [p1-prop])
        [p2-prop n3] ((obj/p:slot :x p2 coll) n2)
        n4 (nb/run-propagators n3 [p2-prop])
        [preferred-id preferred-props preferred-net]
        (obj/install-slot-access n4 :x coll p2)
        [fallback-id fallback-props fallback-net]
        (obj/install-slot-access n4 :x coll fallback)]
    (is (= p2 preferred-id))
    (is (empty? preferred-props))
    (is (= n4 preferred-net))
    (is (= fallback fallback-id))
    (is (= 1 (count fallback-props)))
    (is (= (inc (prop-count n4)) (prop-count fallback-net)))))

(deftest network-slot-reads-map-vector-and-record-source-values
  (testing "map slots are projected to outer accessors without durable slot cells"
    (let [{:keys [parent-value collection-value]} (run-network-slot :left
                                                                    {:left 1 :right 2}
                                                                    ::none)]
      (is (= 1 parent-value))
      (is (obj/accessor-network? collection-value))
      (is (nil? (obj/slot-cell-id collection-value :left)))))

  (testing "vector index slots and read-only count are projected"
    (let [idx (run-network-slot 1 [:a :b] ::none)
          cnt (run-network-slot :count [:a :b] ::none)]
      (is (= :b (:parent-value idx)))
      (is (= 2 (:parent-value cnt))))))

(deftest network-slot-preserves-plain-named-network-values-and-internals
  (testing "plain named networks are preserved instead of converted to source slots"
    (let [slot-id (new-node-id)
          internal-id (new-node-id)
          internal-key (obj/internal-metadata-key :plain-network :internal-cell)
          source (-> net/empty-net
                     (nb/install-cell slot-id 42 42)
                     (net/assoc-net-dict-entry :x slot-id)
                     (nb/install-cell internal-id :kept :kept)
                     (net/assoc-net-dict-entry internal-key internal-id)
                     (net/assoc-net-dict-entry :plain-tag {:kept? true}))
          {:keys [parent-value collection-value]} (run-network-slot :x
                                                                    source
                                                                    ::none)]
      (is (= 42 parent-value))
      (is (obj/accessor-network? collection-value))
      (is (= 42 (obj/slot-value collection-value :x)))
      (is (empty? (obj/accessor-source-slots collection-value)))
      (is (contains? (obj/accessor-slot-keys collection-value) :x))
      (is (not (contains? (obj/accessor-slot-keys collection-value)
                          :plain-tag)))
      (is (= internal-id (net/network-dict-entry collection-value internal-key)))
      (is (= :kept (net/network-cell-value collection-value internal-id)))
      (is (= {:kept? true}
             (net/network-dict-entry collection-value :plain-tag))))))

(deftest network-slot-keeps-value-updates-off-the-collection-cell
  (testing "after topology exists, an accessor value update syncs peers only"
    (let [p1 (new-node-id)
          p2 (new-node-id)
          coll (new-node-id)
          n0 (nb/install-cells [p1 p2 coll])
          [p1-prop n1] ((obj/p:network-slot :x p1 coll) n0)
          [p2-prop n2] ((obj/p:network-slot :x p2 coll) n1)
          n3 (nb/run-propagators n2 [p1-prop p2-prop])
          coll-before (net/network-cell-value n3 coll)
          n4 (-> n3
                 (nb/seed-cell p2 10)
                 (nb/run-propagators [p2-prop]))
          coll-after (net/network-cell-value n4 coll)]
      (is (= 10 (net/network-cell-value n4 p1)))
      (is (= 10 (net/network-cell-value n4 p2)))
      (is (= coll-before coll-after)))))

(deftest network-slot-fans-out-to-scoped-address-participants
  (testing "scoped participants receive value updates without becoming local cells"
    (let [parent (new-node-id)
          scoped-target (new-node-id)
          coll (new-node-id)
          child-local (new-node-id)
          child-ref (scoped/cell-ref [:test/scope] child-local)
          n0 (nb/install-cells [parent scoped-target coll])
          [slot-prop n1] ((obj/p:network-slot :x parent coll) n0)
          n2 (-> n1
                 (net/assoc-net-dict-entry child-ref
                                           [:dispatch/local scoped-target])
                 (nb/run-propagators [slot-prop]))
          [tasks n3] (core/eval-cell coll
                                      (msg/message
                                       coll
                                       (obj/accessor-declaration :x child-ref))
                                      n2)
          n4 (nb/run-propagators n3 tasks)
          coll-with-scoped (net/network-cell-value n4 coll)
          n5 (-> n4
                 (nb/seed-cell parent 10)
                 (nb/run-propagators [slot-prop]))]
      (is (= 10 (net/network-cell-value n5 parent)))
      (is (= 10 (net/network-cell-value n5 scoped-target)))
      (is (= coll-with-scoped (net/network-cell-value n5 coll)))
      (is (not (contains? (net/net-env n5) child-ref))))))

(deftest network-slot-repeated-accessor-declaration-is-idempotent
  (testing "duplicate declarations reuse the same collection topology"
    (let [parent (new-node-id)
          coll (new-node-id)
          n0 (nb/install-cells [parent coll])
          [prop-a n1] ((obj/p:network-slot :x parent coll) n0)
          n2 (nb/run-propagators n1 [prop-a])
          coll-a (net/network-cell-value n2 coll)
          [prop-b n3] ((obj/p:network-slot :x parent coll) n2)
          n4 (nb/run-propagators n3 [prop-b])
          coll-b (net/network-cell-value n4 coll)]
      (is (= coll-a coll-b))
      (is (empty? (obj/slot-declarations-for n4 coll)))
      (is (= {:strategy :network-slot}
             (get-in (obj/accessor-declarations-for n4 coll) [:x parent]))))))

(deftest network-slot-late-second-accessor-update-reaches-first-accessor
  (testing "the second frame/accessor can update a slot demanded earlier"
    (let [top (new-node-id)
          first (new-node-id)
          second (new-node-id)
          leaf (new-node-id)
          n0 (nb/install-cells [top first second leaf])
          [n1 tasks] (nb/install-propagator! n0 tq/empty-queue
                                             (obj/p:network-slot :first first top))
          [n2 tasks] (nb/install-propagator! n1 tasks
                                             (obj/p:network-slot :second second top))
          [n3 tasks] (nb/install-propagator! n2 tasks
                                             (obj/p:network-slot :value leaf second))
          [n4 tasks] (nb/seed-cell! n3 tasks leaf 9)
          n5 (nb/run-propagators n4 tasks)]
      (is (= 9 (net/network-cell-value n5 leaf)))
      (is (obj/accessor-network? (net/network-cell-value n5 top)))
      (is (obj/accessor-network? (net/network-cell-value n5 second))))))

(deftest public-slot-defaults-use-network-slot
  (testing "deprecated p:slot facade now delegates to network-slot behavior"
    (let [parent (new-node-id)
          coll (new-node-id)
          n0 (nb/install-cells [parent coll])
          [slot-prop n1] ((obj/p:slot :x parent coll) n0)
          n2 (-> n1
                 (nb/seed-cell parent 10)
                 (nb/run-propagators [slot-prop]))
          coll-value (net/network-cell-value n2 coll)]
      (is (= 10 (net/network-cell-value n2 parent)))
      (is (obj/accessor-network? coll-value))
      (is (nil? (obj/slot-value coll-value :x))))))

(deftest network-cons-chain-routes-nested-car-cdr-accessors
  (testing "new public p:cons/p:car/p:cdr route (car (cdr (cdr coll0)))"
    (let [head0 (new-node-id)
          head1 (new-node-id)
          head2 (new-node-id)
          coll0 (new-node-id)
          coll1 (new-node-id)
          coll2 (new-node-id)
          sentinel (new-node-id)
          c1 (new-node-id)
          c2 (new-node-id)
          out (new-node-id)
          n0 (nb/install-cells [head0 head1 head2 coll0 coll1 coll2
                                sentinel c1 c2 out])
          [[car0 cdr0] n1] ((obj/p:cons head0 coll1 coll0) n0)
          [[car1 cdr1] n2] ((obj/p:cons head1 coll2 coll1) n1)
          [[car2 cdr2] n3] ((obj/p:cons head2 sentinel coll2) n2)
          [path1 n4] ((obj/p:cdr c1 coll0) n3)
          [path2 n5] ((obj/p:cdr c2 c1) n4)
          [path3 n6] ((obj/p:car out c2) n5)
          props [car0 cdr0 car1 cdr1 car2 cdr2 path1 path2 path3]
          n7 (-> n6
                 (nb/seed-cell head2 30)
                 (nb/run-propagators props))]
      (is (= 30 (net/network-cell-value n7 out)))
      (is (obj/accessor-network? (net/network-cell-value n7 coll0)))
      (is (obj/accessor-network? (net/network-cell-value n7 c1)))
      (is (obj/accessor-network? (net/network-cell-value n7 c2))))))

(deftest late-accessors-read-settled-p-cons-chain
  (testing "late root-to-tail p:car/p:cdr declarations are order-insensitive"
    (let [values [1 2 3 4 5]
          heads (vec (repeatedly (count values) new-node-id))
          colls (vec (repeatedly (count values) new-node-id))
          terminal (new-node-id)
          tails (vec (repeatedly (count values) new-node-id))
          outs (vec (repeatedly (count values) new-node-id))
          n0 (nb/install-cells (into [] cat [heads colls [terminal] tails outs]))
          build (reduce
                 (fn [{:keys [net props]} i]
                   (let [tail (if (= i (dec (count values)))
                                terminal
                                (colls (inc i)))
                         [[car-prop cdr-prop] net'] ((obj/p:cons (heads i)
                                                                  tail
                                                                  (colls i))
                                                     net)]
                     {:net net'
                      :props (conj props car-prop cdr-prop)}))
                 {:net n0 :props []}
                 (range (count values)))
          settled (-> (:net build)
                      (nb/seed-cell terminal value/nothing)
                      (#(reduce (fn [n [head v]]
                                  (nb/seed-cell n head v))
                                %
                                (map vector heads values)))
                      (nb/run-propagators (:props build)))
          path (reduce
                (fn [{:keys [net props prev]} i]
                  (let [[car-prop net1] ((obj/p:car (outs i) prev) net)
                        [cdr-prop net2] ((obj/p:cdr (tails i) prev) net1)]
                    {:net net2
                     :props (conj props car-prop cdr-prop)
                     :prev (tails i)}))
                {:net settled :props [] :prev (colls 0)}
                (range (count values)))
          read-net (nb/run-propagators (:net path) (:props path))]
      (is (= values
             (mapv #(net/network-cell-value read-net %) outs)))
      (is (value/nothing? (net/network-cell-value read-net (last tails)))))))

(defn network-slot-benchmark
  "Small comparison helper for REPL/manual runs. Returns shape metrics and
  elapsed nanoseconds for the current slot strategy and network-slot strategy."
  [accessor-count]
  (letfn [(build [installer]
            (let [coll (new-node-id)
                  parents (vec (repeatedly accessor-count new-node-id))
                  n0 (nb/install-cells (conj parents coll))]
              (reduce
               (fn [{:keys [net props] :as acc} parent]
                 (let [[prop-id net'] ((installer :x parent coll) net)]
                   (assoc acc :net net' :props (conj props prop-id))))
               {:net n0 :props [] :parents parents :coll coll}
               parents)))
          (run-case [installer]
            (let [{:keys [net props parents coll] :as ctx} (build installer)
                  setup-start (System/nanoTime)
                  n1 (nb/run-propagators net props)
                  setup-elapsed (- (System/nanoTime) setup-start)
                  coll-before (net/network-cell-value n1 coll)
                  update-start (System/nanoTime)
                  n2 (-> n1
                         (nb/seed-cell (last parents) 10)
                         (nb/run-propagators [(last props)]))
                  update-elapsed (- (System/nanoTime) update-start)
                  coll-after (net/network-cell-value n2 coll)]
              (assoc ctx
                     :net n2
                     :setup-elapsed-ns setup-elapsed
                     :update-elapsed-ns update-elapsed
                     :cell-count (cell-count n2)
                     :prop-count (prop-count n2)
                     :collection-changed-on-update? (not= coll-before coll-after)
                     :first-value (net/network-cell-value n2 (first parents))
                     :last-value (net/network-cell-value n2 (last parents)))))]
    {:accessors accessor-count
     :slot (select-keys (run-case (fn [slot-key parent coll]
                                    (obj/p:legacy-slot slot-key parent coll)))
                        [:setup-elapsed-ns :update-elapsed-ns
                         :cell-count :prop-count :collection-changed-on-update?
                         :first-value :last-value])
     :network-slot (select-keys (run-case obj/p:network-slot)
                                [:setup-elapsed-ns :update-elapsed-ns
                                 :cell-count :prop-count
                                 :collection-changed-on-update?
                                 :first-value :last-value])}))

(deftest late-slot-readers-observe-contradictions
  (let [[owner a b reader] (repeatedly 4 new-node-id)
        start (-> (nb/install-cells [owner a b])
                  (nb/seed-cell a 1) (nb/seed-cell b 2))
        [pa n] ((obj/p:slot 'x a owner) start)
        [pb n] ((obj/p:slot 'x b owner) n)
        conflicted (nb/run-propagators n [pa pb])
        [id props attached] (obj/install-slot-access conflicted 'x owner reader)
        settled (nb/run-propagators attached props)]
    (is (value/contradiction? (net/network-cell-strongest conflicted a)))
    (is (value/contradiction? (net/network-cell-strongest settled id)))
    (is (value/contradiction? (:parent-value (run-network-slot 'x {'x value/contradiction} ::none))))
    (is (value/nothing? (:parent-value (run-network-slot 'x {} ::none))))))

(deftest a-reader-installed-before-the-structure-follows-later-field-updates
  (let [[field source alias reader] (repeatedly 4 new-node-id)
        [read-id n] ((obj/p:slot 'item reader alias) (nb/install-cells [field source alias reader]))
        [write-id n] ((obj/p:slot 'item field source) n)
        initial (nb/run-propagators n [read-id write-id])
        [tasks attached] (core/eval-cell alias (msg/message alias (net/network-cell-content initial source))
                                         initial)
        open (nb/run-propagators attached tasks)
        [tasks changed] (core/eval-cell field (msg/message field 42) open)
        updated (nb/run-propagators changed tasks)]
    (is (value/nothing? (net/network-cell-strongest open reader)))
    (is (= 42 (net/network-cell-strongest updated reader)))
    (is (= (prop-count open) (prop-count (nb/run-propagators updated [read-id write-id]))))))

(defn- tell [network id update]
  (let [[tasks n] (core/eval-cell id (msg/message id update) network)]
    (nb/run-propagators n tasks)))

(defn- read-slot [n key parent collection]
  (let [[p n] ((obj/p:slot key parent collection) n)]
    (nb/run-propagators n [p])))

(defn- supports [n id]
  (set (map tms/support-premise (tms/distributed-supports (net/network-cell-content n id)))))

(defn- projection [n id]
  (tms/distributed-base-value (net/network-cell-strongest n id)))

(deftest supported-fields-are-live-and-retain-only-relevant-premises
  (doseq [early? [false true]]
    (let [[owner duration energy minutes cost] (repeatedly 5 new-node-id)
          receipt (-> (obj/empty-accessor-network)
                      (obj/register-accessor-parent 'minutes duration)
                      (obj/register-accessor-parent 'energy energy))
          initial (-> (nb/install-cells [owner duration energy minutes cost])
                      (tell energy 3)
                      (cond-> early? (read-slot 'minutes minutes owner))
                      (tell owner (tms/distributed-input-update :trip receipt :relay 1 :trip))
                      (cond-> (not early?) (read-slot 'minutes minutes owner))
                      (read-slot 'energy cost owner))
          arrived (tell initial duration (tms/distributed-input-update :lag 5 :meter 1 :meter))
          withdrawn (tell arrived duration (tms/distributed-premise-update :meter 2 false))
          restored (tell withdrawn duration (tms/distributed-premise-update :meter 3 true))
          disabled (tell restored owner (tms/distributed-premise-update :relay 2 false))
          enabled (tell disabled owner (tms/distributed-premise-update :relay 3 true))]
      (is (value/nothing? (projection initial minutes)))
      (is (= 5 (projection arrived minutes)))
      (is (= #{:meter :relay} (supports arrived minutes)))
      (is (= #{:relay} (supports arrived cost)))
      (is (= minutes (obj/existing-slot-cell-id arrived 'minutes owner)))
      (is (= #{minutes} (set (keys (get (obj/accessor-declarations-for arrived owner) 'minutes)))))
      (is (= receipt (projection arrived owner)))
      (is (value/nothing? (projection withdrawn minutes)))
      (is (= 3 (projection withdrawn cost)))
      (is (= 5 (projection restored minutes)))
      (is (every? value/nothing? (map #(projection disabled %) [minutes cost])))
      (is (= [5 3] (mapv #(projection enabled %) [minutes cost])))
      (is (= (net/network-cell-content restored duration)
             (net/network-cell-content disabled duration)))
      (is (= (net/net-graph arrived) (net/net-graph enabled))))))

(deftest supported-fields-propagate-in-both-directions
  (let [[owner field writer reader] (repeatedly 4 new-node-id)
        receipt (obj/accessor-declaration 'minutes field)
        initial (-> (nb/install-cells [owner field writer reader])
                    (tell owner (tms/distributed-input-update :trip receipt :relay 1 :trip))
                    (read-slot 'minutes writer owner)
                    (read-slot 'minutes reader owner))
        updated (tell initial writer (tms/distributed-input-update :fix 5 :revision 1 :source))
        withdrawn (tell updated writer (tms/distributed-premise-update :revision 2 false))
        restored (tell withdrawn writer (tms/distributed-premise-update :revision 3 true))
        closed (tell restored owner (tms/distributed-premise-update :relay 2 false))]
    (is (= [5 5] (mapv #(projection updated %) [field reader])))
    (is (= #{:revision :relay} (supports updated reader)))
    (is (every? value/nothing? (map #(projection withdrawn %) [field reader])))
    (is (= [5 5] (mapv #(projection restored %) [field reader])))
    (is (every? value/nothing? (map #(projection closed %) [field reader])))
    (is (= 5 (projection closed writer)))
    (is (= #{:revision} (supports closed writer)))))

(deftest supported-embedded-slot-values-depend-on-the-owner
  (doseq [x [{:a 4} (obj/compound-object {:a 4})]]
    (let [[owner reader] (repeatedly 2 new-node-id)
          active (-> (nb/install-cells [owner reader])
                     (tell owner (tms/distributed-input-update :obj x :enabled 1 :obj))
                     (read-slot :a reader owner))
          inactive (tell active owner (tms/distributed-premise-update :enabled 2 false))]
      (is (= 4 (projection active reader)))
      (is (= #{:enabled} (supports active reader)))
      (is (value/nothing? (projection inactive reader))))))

(deftest supported-slot-alternatives-can-supply-the-same-value
  (let [[owner field reader] (repeatedly 3 new-node-id)
        receipt (obj/accessor-declaration :a field)
        first-reading (-> (nb/install-cells [owner field reader])
                          (tell field (tms/distributed-input-update :a 5 :first 1 :sensor))
                          (tell owner (tms/distributed-input-update :obj receipt :enabled 1 :obj))
                          (read-slot :a reader owner))
        both (tell first-reading field (tms/distributed-input-update :b 5 :second 1 :sensor))
        second-reading (tell both field (tms/distributed-premise-update :first 2 false))]
    (is (= #{:enabled :first :second} (supports both reader)))
    (is (= 5 (projection second-reading reader)))
    (is (= #{:enabled :second} (supports second-reading reader)))))

(deftest supported-slot-conflict-is-explained-and-retractable
  (let [[owner field reader] (repeatedly 3 new-node-id)
        receipt (obj/accessor-declaration :a field)
        initial (-> (nb/install-cells [owner field reader])
                    (tell field (tms/distributed-input-update :a 5 :first 1 :sensor))
                    (tell owner (tms/distributed-input-update :obj receipt :enabled 1 :obj))
                    (read-slot :a reader owner))
        conflict (tell initial field (tms/distributed-input-update :b 6 :second 1 :sensor))
        v (projection conflict reader)
        restored (tell conflict field (tms/distributed-premise-update :first 2 false))]
    (is (value/contradiction? v))
    (is (every? (value/contradiction-provenance v)
                [[:tms/premise :enabled] [:tms/premise :first] [:tms/premise :second]]))
    (is (= 6 (projection restored reader)))
    (is (= #{:enabled :second} (supports restored reader)))))

(deftest independent-writers-cannot-bypass-the-support-on-a-new-reader
  (let [[owner field writer reader] (repeatedly 4 new-node-id)
        receipt (obj/accessor-declaration :a field)
        initial (-> (nb/install-cells [owner field writer reader])
                    (tell writer 5)
                    (tell owner (tms/distributed-input-update :obj receipt :enabled 1 :obj))
                    (read-slot :a writer owner))
        [id props network] (obj/install-slot-access initial :a owner reader)
        active (nb/run-propagators network props)
        withdrawn (tell active owner (tms/distributed-premise-update :enabled 2 false))]
    (is (= reader id))
    (is (= #{:enabled} (supports active id)))
    (is (value/nothing? (projection withdrawn id)))
    (is (= 5 (projection withdrawn writer)))))

(deftest conflicting-owner-premises-do-not-permanently-poison-projections
  (let [[owner first-field second-field reader] (repeatedly 4 new-node-id)
        claim #(tms/distributed-input-update %1 (obj/accessor-declaration :a %2) %1 1 :owner)
        first-reading (-> (nb/install-cells [owner first-field second-field reader])
                          (tell first-field 5)
                          (tell second-field 7)
                          (tell owner (claim :first first-field))
                          (read-slot :a reader owner))
        conflict (tell first-reading owner (claim :second second-field))
        revised (tell conflict owner (tms/distributed-premise-update :first 2 false))]
    (is (value/contradiction? (projection conflict reader)))
    (is (every? (value/contradiction-provenance (projection conflict reader))
                [[:tms/premise :first] [:tms/premise :second]]))
    (is (= 7 (projection revised reader)))
    (is (= #{:second} (supports revised reader)))))

(deftest independently-given-field-requirement-is-retained
  (let [[owner field reader] (repeatedly 3 new-node-id)
        assigned (-> (nb/install-cells [owner field reader])
                     (tell field 5)
                     (tell reader 7)
                     (tell owner (tms/distributed-input-update
                                  :obj (obj/accessor-declaration :a field) :route 1 :obj))
                     (read-slot :a reader owner))
        disabled (tell assigned owner (tms/distributed-premise-update :route 2 false))]
    (is (nil? (obj/existing-slot-cell-id assigned :a owner)))
    (is (value/contradiction? (projection assigned reader)))
    (is (contains? (value/contradiction-provenance (projection assigned reader))
                   [:tms/premise :route]))
    (is (= 7 (projection disabled reader)))
    (is (= 5 (projection disabled field)))))

(deftest stale-scalar-does-not-fill-a-new-field-during-a-simultaneous-switch
  (let [[owner a b reader] (repeatedly 4 new-node-id)
        selected #(tms/distributed-input-update %1 (obj/accessor-declaration 'details %2) %1 1 :choice)
        initial (-> (nb/install-cells [owner a b reader])
                    (tell a 5)
                    (tell owner (selected :a a))
                    (read-slot 'details reader owner))
        [tasks revised] (core/eval-cell owner
                                        (msg/message owner (tms/merge-distributed-content
                                                            (tms/distributed-premise-update :a 2 false)
                                                            (selected :b b))) initial)
        requester (first (filter #(= [:compound-object/network-slot 'details]
                                      (prop/prop-name (net/network-env-lookup revised %)))
                                 (:outputs (get (net/net-graph revised) owner))))
        ;; Run the new reader first, before delivering the withdrawal to the old link.
        activated (nb/run-propagators revised [requester])
        settled (nb/run-propagators activated tasks)
        supplied (tell settled b 7)]
    (is (empty? (obj/accessor-declarations-for initial reader)))
    (is (value/nothing? (net/network-cell-content settled b)))
    (is (value/nothing? (projection settled reader)))
    (is (= 7 (projection supplied reader)))
    (is (= #{:b} (supports supplied reader)))))

(deftest no-shape-after-withdrawing-an-unanswered-reader
  (let [[owner field actual reader result] (repeatedly 5 new-node-id)
        active (-> (nb/install-cells [owner field actual reader result])
                   (tell actual 5)
                   (tell owner (tms/distributed-input-update :obj (obj/accessor-declaration 'details field)
                                                             :enabled 1 :obj))
                   (read-slot 'details reader owner)
                   (read-slot 'duration result reader))
        inactive (tell active owner (tms/distributed-premise-update :enabled 2 false))
        ;; Fork the withdrawn world to deliver the late value in two different shapes.
        arrived (tell inactive field (obj/accessor-declaration 'duration actual))
        restored (tell arrived owner (tms/distributed-premise-update :enabled 3 true))
        scalar (tell inactive field 99)]
    (is (value/nothing? (projection active result)))
    (is (value/nothing? (projection inactive field)))
    (is (value/nothing? (projection arrived result)))
    (is (= 5 (projection restored result)))
    (is (= #{:enabled} (supports restored result)))
    (is (= 99 (projection scalar field)))
    (is (value/nothing? (projection scalar result)))))
