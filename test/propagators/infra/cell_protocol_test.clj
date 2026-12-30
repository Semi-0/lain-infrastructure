(ns propagators.infra.cell-protocol-test
  (:require [clojure.test :refer [deftest is testing]]
            [propagators.infra.cells.cell :as cell]
            [propagators.infra.cells.cell-protocol :as protocol]
            [propagators.infra.cells.merge :as merge]
            [propagators.infra.cells.value :as value]
            [propagators.infra.core :as core]
            [propagators.infra.datastructures.compound-object :as obj]
            [propagators.infra.datastructures.compound-object.core :as compound]
            [propagators.infra.datastructures.compound-information :as information]
            [propagators.infra.datastructures.behavior :as behavior]
            [propagators.infra.datastructures.dependency :as dependency]
            [propagators.infra.datastructures.event :as event]
            [propagators.infra.datastructures.intensity :as intensity]
            [propagators.infra.datastructures.tms :as tms]
            [propagators.infra.helpers.task-queue :as tq]
            [propagators.infra.ids :refer [new-node-id]]
            [propagators.infra.message :refer [message]]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.stdlib.provenance-arithmetic :as prov-arith]
            [propagators.infra.stdlib.prop :as stdlib-prop]))

(defn- install-protocol
  [n]
  (protocol/prefer-direct-standard-protocols n))

(defn- install-dependency
  [n]
  (protocol/prefer-direct-standard-protocols n))

(defn- protocol-net
  []
  (install-protocol net/empty-net))

(defn- intensity-net
  []
  (intensity/install (protocol-net)))

(defn- dependency-net
  []
  (install-dependency (protocol-net)))

(defn- intensity-update
  [intensity payload]
  (intensity/intensity-value intensity payload))

(defn- merge-into
  [n content intensity payload]
  (merge/cell-merge content (intensity-update intensity payload) n))

(defn- queued?
  [tasks prop-id]
  (contains? (:task-queue/seen (tq/into-queue tasks)) prop-id))

(defn- selected-base
  [v]
  (obj/slot-value v :base))

(defn- selected-intensity
  [v]
  (obj/slot-value v :intensity))

(deftest protocol-falls-back-to-built-in-merge-and-strongest
  (testing "without protocol generics, built-in behavior is unchanged"
    (is (= :x (merge/cell-merge value/nothing :x net/empty-net)))
    (is (= :x (merge/strongest-value :x net/empty-net))))

  (testing "installed but unextended protocol generics still fall back"
    (let [n (protocol-net)]
      (is (= :x (merge/cell-merge value/nothing :x n)))
      (is (= :x (merge/strongest-value :x n))))))

(deftest semantic-compound-values-use-native-built-ins-without-protocol-installers
  (let [event-update (event/active-event :slider :widget 1 4)
        event-content (merge/cell-merge value/nothing event-update net/empty-net)
        event-selected (merge/strongest-value event-content net/empty-net)
        behavior-update (behavior/latest-value 1 7 #{[:source 1]})
        behavior-content (merge/cell-merge value/nothing behavior-update net/empty-net)
        behavior-selected (merge/strongest-value behavior-content net/empty-net)
        tms-update (tms/distributed-input-update :claim 9 :premise 0 :source)
        tms-content (merge/cell-merge value/nothing tms-update net/empty-net)
        tms-selected (merge/strongest-value tms-content net/empty-net)]
    (is (= :event-content (information/semantic-kind event-content)))
    (is (= :behavior-content (information/semantic-kind behavior-content)))
    (is (= :distributed-tms (information/semantic-kind tms-content)))
    (is (= [4] (vec (vals (event/active-values event-selected)))))
    (is (= 7 (behavior/base-value behavior-selected)))
    (is (= 9 (tms/distributed-base-value tms-selected)))))

(deftest missing-host-slots-skip-compound-construction
  (let [fail (fn [_] (throw (AssertionError. "materialized a missing slot")))
        large (zipmap (range 20) (range 20))
        tagged (dependency/dependency-value 42 #{:sensor})]
    (with-redefs [compound/map-compound-object fail
                  compound/vector-compound-object fail]
      (doseq [x [{:a 1} large [1 2]]
              k [:base :dependency/sources :intensity]]
        (is (nil? (obj/slot-strongest x k)))
        (is (nil? (obj/slot-content x k))))
      (is (= 42 (obj/slot-value (into {} tagged) :base)))
      (is (= #{:sensor} (dependency/sources tagged))))
    (is (= 2 (obj/slot-value [1 2] :count)))
    (is (= 1 (obj/slot-content [1 2] 0)))
    (is (false? (obj/slot-value {:enabled false} :enabled)))
    (is (dependency/dependency-value? {:base 42 :dependency/sources #{:sensor}}))))

(deftest intensity-is-local-to-the-installed-network
  (let [plain net/empty-net
        enabled (intensity/install plain)
        low (intensity-update 1 :low)
        high (intensity-update 10 :high)]
    (is (= enabled (intensity/install enabled)))
    (is (protocol/handled? (protocol/try-cell-merge enabled low high)))
    (is (protocol/handled? (protocol/try-cell-strongest enabled [low high])))
    (with-redefs [intensity/intensity-value? (fn [_] (throw (AssertionError. "implicit intensity probe")))
                  intensity/intensity-content? (fn [_] (throw (AssertionError. "implicit intensity probe")))]
      (is (nil? (protocol/try-cell-merge plain low high)))
      (is (nil? (protocol/try-cell-strongest plain [low high]))))))

(deftest intensity-protocol-merges-and-selects-highest-intensity
  (testing "nothing plus one tagged update keeps a layered intensity value"
    (let [n (intensity-net)
          content (merge-into n value/nothing 1 :a)]
      (is (intensity/intensity-value? content))
      (is (= :a (selected-base content)))
      (is (= 1 (selected-intensity content)))
      (is (= :a (selected-base (merge/strongest-value content n))))))

  (testing "higher intensity replaces lower strongest"
    (let [n (intensity-net)
          low (merge-into n value/nothing 1 :low)
          high (merge-into n low 10 :high)]
      (is (= :high (selected-base (merge/strongest-value high n))))
      (is (= 10 (selected-intensity (merge/strongest-value high n))))))

  (testing "lower intensity after higher does not replace strongest"
    (let [n (intensity-net)
          high (merge-into n value/nothing 10 :high)
          low (merge-into n high 1 :low)]
      (is (= :high (selected-base (merge/strongest-value low n))))
      (is (= 10 (selected-intensity (merge/strongest-value low n))))))

  (testing "same intensity same value is idempotent"
    (let [n (intensity-net)
          first-content (merge-into n value/nothing 5 :same)
          second-content (merge-into n first-content 5 :same)]
      (is (= :same (selected-base second-content)))
      (is (= :same (selected-base (merge/strongest-value second-content n))))))

  (testing "same intensity conflicting value contradicts when selected"
    (let [n (intensity-net)
          first-content (merge-into n value/nothing 5 :left)
          second-content (merge-into n first-content 5 :right)]
      (is (intensity/intensity-content? second-content))
      (is (= value/contradiction (merge/strongest-value second-content n))))))

(deftest lexical-looking-data-is-ordinary-content
  (doseq [datum [{:base 3 :scope/source :child :scope/chain [:root :child]}
                 [:root :child]
                 (-> (obj/empty-compound-object)
                     (nb/add-named-cell :base 3)
                     (nb/add-named-cell :scope/source :child)
                     (nb/add-named-cell :scope/chain [:root :child]))]]
    (let [content (merge/cell-merge value/nothing datum net/empty-net)]
      (is (not (value/contradiction? content)))
      (is (= datum (merge/strongest-value content net/empty-net)))
      (is (= content (merge/cell-merge content datum net/empty-net))))))

(deftest dependency-protocol-merges-by-base-and-unions-sources
  (testing "dependency values expose base and source layers"
    (let [v (dependency/dependency-value 3 #{:a})]
      (is (dependency/dependency-value? v))
      (is (= 3 (dependency/base-value v)))
      (is (= #{:a} (dependency/sources v)))))

  (testing "same base unions dependency sources"
    (let [n (dependency-net)
          left (dependency/dependency-value 3 #{:left})
          right (dependency/dependency-value 3 #{:right})
          content (-> value/nothing
                      (#(merge/cell-merge % left n))
                      (#(merge/cell-merge % right n)))
          strongest (merge/strongest-value content n)]
      (is (= 3 (dependency/base-value strongest)))
      (is (= #{:left :right} (dependency/sources strongest)))))

  (testing "duplicate update is idempotent"
    (let [n (dependency-net)
          update (dependency/dependency-value 3 #{:same})
          content (merge/cell-merge value/nothing update n)]
      (is (= content (merge/cell-merge content update n)))))

  (testing "conflicting bases contradict"
    (let [n (dependency-net)
          left (dependency/dependency-value 3 #{:left})
          right (dependency/dependency-value 4 #{:right})
          content (-> value/nothing
                      (#(merge/cell-merge % left n))
                      (#(merge/cell-merge % right n)))]
      (is (= value/contradiction content)))))

(deftest with-intensity-builds-compound-update-from-cells
  (testing "p:with-intensity writes :intensity and :base layers"
    (let [intensity-id (new-node-id)
          value-id (new-node-id)
          out-id (new-node-id)
          n0 (-> (nb/install-cells [intensity-id value-id out-id])
                 (nb/seed-cell intensity-id 3)
                 (nb/seed-cell value-id :payload))
          [props n1] ((intensity/p:with-intensity intensity-id value-id out-id) n0)
          n2 (nb/run-propagators n1 props)
          tagged (net/network-cell-strongest n2 out-id)]
      (is (= 3 (obj/slot-value tagged :intensity)))
      (is (= :payload (obj/slot-value tagged :base))))))

(deftest layered-arithmetic-adds-intensity-layers
  (testing "layered arithmetic sums argument intensity like provenance unions sets"
    (let [{:keys [net operator]} (prov-arith/+ net/empty-net
                                               {:provenance? false
                                                :intensity? true})
          a (new-node-id)
          b (new-node-id)
          out (new-node-id)
          a-base (new-node-id)
          a-intensity (new-node-id)
          b-base (new-node-id)
          b-intensity (new-node-id)
          n0 (reduce (fn [acc id] (nb/install-cell acc id))
                     net
                     [a b out a-base a-intensity b-base b-intensity])
          [a-props n1] ((intensity/p:with-intensity a-intensity a-base a) n0)
          [b-props n2] ((intensity/p:with-intensity b-intensity b-base b) n1)
          [apply-prop n3] ((operator a b out) n2)
          n4 (-> n3
                 (nb/seed-cell a-base 10)
                 (nb/seed-cell a-intensity 2)
                 (nb/seed-cell b-base 20)
                 (nb/seed-cell b-intensity 3)
                 (nb/run-propagators (into a-props b-props))
                 (nb/run-propagators [apply-prop]))
          out-object (net/network-cell-strongest n4 out)]
      (is (= 30 (obj/slot-value out-object :base)))
      (is (= 5 (obj/slot-value out-object :intensity))))))

(deftest scheduler-wakes-only-when-protocol-strongest-changes
  (testing "contradiction provenance refinement wakes downstream"
    (let [source-id (new-node-id)
          out-id (new-node-id)
          first-conflict (value/contradiction-with-provenance #{:left})
          refined-conflict (value/contradiction-with-provenance #{:right})
          n0 (-> (nb/install-cells [source-id out-id]))
          [sync-prop n1] ((stdlib-prop/id source-id out-id) n0)
          [tasks1 n2] (core/eval-cell source-id
                                       (message source-id first-conflict)
                                       n1)
          n3 (nb/run-propagators n2 tasks1)
          [tasks2 n4] (core/eval-cell source-id
                                       (message source-id refined-conflict)
                                       n3)]
      (is (queued? tasks2 sync-prop))
      (is (= #{:left :right}
             (value/contradiction-provenance
              (net/network-cell-strongest n4 source-id))))))

  (testing "dependency refinement wakes downstream"
    (let [source-id (new-node-id)
          out-id (new-node-id)
          left (dependency/dependency-value :same #{:left})
          right (dependency/dependency-value :same #{:right})
          n0 (-> (dependency-net)
                 (nb/install-cell source-id)
                 (nb/install-cell out-id))
          [sync-prop n1] ((stdlib-prop/id source-id out-id) n0)
          [tasks1 n2] (core/eval-cell source-id (message source-id left) n1)
          n3 (nb/run-propagators n2 tasks1)
          [tasks2 n4] (core/eval-cell source-id (message source-id right) n3)]
      (is (queued? tasks2 sync-prop))
      (is (= #{:left :right}
             (dependency/sources
              (net/network-cell-strongest n4 source-id))))))

  (testing "higher intensity update wakes downstream"
    (let [source-id (new-node-id)
          out-id (new-node-id)
          n0 (-> (intensity-net)
                 (nb/install-cell source-id)
                 (nb/install-cell out-id))
          [sync-prop n1] ((stdlib-prop/id source-id out-id) n0)
          [tasks1 n2] (core/eval-cell source-id
                                       (message source-id (intensity-update 1 :low))
                                       n1)
          n3 (nb/run-propagators n2 tasks1)
          [tasks2 n4] (core/eval-cell source-id
                                       (message source-id (intensity-update 10 :high))
                                       n3)]
      (is (= :low (selected-base (net/network-cell-strongest n3 out-id))))
      (is (queued? tasks2 sync-prop))
      (is (= :high (selected-base (net/network-cell-strongest n4 source-id))))))

  (testing "lower intensity update does not wake downstream"
    (let [source-id (new-node-id)
          out-id (new-node-id)
          n0 (-> (intensity-net)
                 (nb/install-cell source-id)
                 (nb/install-cell out-id))
          [_sync-prop n1] ((stdlib-prop/id source-id out-id) n0)
          [tasks1 n2] (core/eval-cell source-id
                                       (message source-id (intensity-update 10 :high))
                                       n1)
          n3 (nb/run-propagators n2 tasks1)
          [tasks2 n4] (core/eval-cell source-id
                                       (message source-id (intensity-update 1 :low))
                                       n3)]
      (is (tq/queue-empty? tasks2))
      (is (= :high (selected-base (net/network-cell-strongest n4 out-id)))))))
