(ns propagators.infra.network-facts.accessor-test
  (:require [clojure.test :refer [deftest is]]
            [propagators.infra.cells.value :as value]
            [propagators.infra.datastructures.compound-object.core :as compound]
            [propagators.infra.datastructures.compound-object.slot :as slot]
            [propagators.infra.datastructures.compound-object.network-slot :as live-slot]
            [propagators.infra.ids :as ids]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.network-facts.export :as e]
            [propagators.infra.network-facts.import :as i]
            [propagators.infra.network-facts.rewrite :as r]
            [propagators.infra.network-facts.support :as h]
            [propagators.infra.network-facts.rewrite-test :as proof]))

(defn slot-factory [parameters inputs outputs]
  (let [{:keys [slot-key parent owner]} parameters]
    (if (= [parent owner] inputs outputs)
      (slot/slot-activation slot-key parent owner)
      (e/fail :slot-recipe-ports {:inputs inputs :outputs outputs}))))

(defn live-slot-factory [parameters inputs outputs]
  (let [{:keys [slot-key parent owner]} parameters]
    (if (= [parent owner] inputs outputs)
      (live-slot/network-slot-activation slot-key parent owner)
      (e/fail :slot-recipe-ports {:inputs inputs :outputs outputs}))))

(defn fixture [installer factory kind]
  (let [owner (ids/new-node-id) a (ids/new-node-id) b (ids/new-node-id) out (ids/new-node-id)
        [p first] ((installer :x a owner) (nb/install-cells [owner a b out]))
        [q second] ((installer :x b owner) first)
        [consumer declared] (h/copy-prop second b out)
        network (if (= :slot kind)
                  (update-in declared [:dict compound/slot-declarations-key]
                             (fn [index]
                               (-> index
                                   (with-meta {:index true})
                                   (update owner with-meta {:owner true})
                                   (update-in [owner :x] with-meta {:parents true}))))
                  declared)
        ports (fn [parent] [parent owner])
        facts (into (e/net->facts network)
                    (concat
                     (h/recipe-facts p kind factory [[:slot-key :x false] [:parent a true] [:owner owner true]]
                                     (ports a) (ports a))
                     (h/recipe-facts q kind factory [[:slot-key :x false] [:parent b true] [:owner owner true]]
                                     (ports b) (ports b))
                     (h/recipe-facts consumer :identity h/copy-factory [] [b] [out])))]
    {:owner owner :a a :b b :out out :p p :q q :consumer consumer :network network :facts facts}))

(defn consolidate [a b p q owner]
  (fn [facts]
    (let [index (e/index-facts facts)]
      (if (contains? index [:env q])
        (let [left (i/recipe index [:env p]) right (i/recipe index [:env q])]
          (if (and (value/nothing? (e/one index [:env owner] :cell/content))
                   (value/nothing? (e/one index [:env owner] :cell/strongest)))
            nil
            (e/fail :populated-accessor-owner {:owner owner}))
          (if (and (= (get-in left [:parameters :slot-key]) (get-in right [:parameters :slot-key]))
                   (= owner (get-in left [:parameters :owner]) (get-in right [:parameters :owner]))
                   (= a (get-in left [:parameters :parent]))
                   (= b (get-in right [:parameters :parent])))
            (let [proposal (h/contraction facts b a [q] :duplicate-accessor)
                  dictionary [:dict compound/slot-declarations-key]
                  declarations (e/optional index dictionary :dictionary/value nil)]
              (if declarations
                (-> proposal
                    (update :remove-facts conj [dictionary :dictionary/value declarations])
                    (update :add-facts conj
                            [dictionary :dictionary/value (update-in declarations [owner :x] dissoc b)]))
                proposal))
            (e/fail :different-slot-or-owner {})))
        nil))))

(defn check-proof [installer factory kind]
  (let [{:keys [owner a b out p q consumer network facts]} (fixture installer factory kind)
        rule (consolidate a b p q owner)
        {:keys [net id-map] :as rewritten} (proof/rebuild facts [rule] {})]
    (is (= {b a} id-map))
    (is (= {:cells 4 :propagators 3} (proof/counts network)))
    (is (= {:cells 3 :propagators 2} (proof/counts net)))
    (doseq [input [a b]]
      (let [original (nb/run-propagators (nb/seed-cell network input 8) [p q consumer])
            changed (nb/run-propagators (nb/seed-cell net (get id-map input input) 8) [p consumer])
            repeated (nb/run-propagators changed [p consumer])]
        (is (= 8 (net/network-cell-strongest original out)))
        (is (= 8 (net/network-cell-strongest changed out)))
        (is (= (proof/counts changed) (proof/counts repeated)))
        (is (net/net? (net/network-cell-strongest changed owner)))
        (is (= (proof/counts (net/network-cell-strongest changed owner))
               (proof/counts (net/network-cell-strongest repeated owner))))))
    (let [original (nb/run-propagators (nb/seed-cell network owner {:x 11}) [p q consumer])
          changed (nb/run-propagators (nb/seed-cell net owner {:x 11}) [p consumer])]
      (is (= 11 (net/network-cell-strongest original out)))
      (is (= 11 (net/network-cell-strongest changed out))))
    (is (= [] (:report (r/rewrite-facts (:facts rewritten) [rule]))))
    (is (:valid? (i/validate-facts (e/net->facts net))))
    (if (= :slot kind)
      (do (is (= {a {:prop-id p}} (get-in (:dict net) [compound/slot-declarations-key owner :x])))
          (is (= {:index true} (meta (get-in net [:dict compound/slot-declarations-key]))))
          (is (= {:owner true} (meta (get-in net [:dict compound/slot-declarations-key owner]))))
          (is (= {:parents true} (meta (get-in net [:dict compound/slot-declarations-key owner :x])))))
      (is (not (contains? (:dict net) compound/slot-declarations-key))))
    (println :accessor-kind kind :before (proof/counts network) :after (proof/counts net))))

(deftest slot-declaration-index-contraction
  (check-proof slot/p:slot slot-factory :slot))

(deftest current-network-slot-contraction
  (check-proof live-slot/p:network-slot live-slot-factory :network-slot))

(deftest distinct-slots-and-populated-owner-are-rejected
  (let [{:keys [owner a b p q facts]} (fixture slot/p:slot slot-factory :slot)
        altered (h/replace-value facts [:parameter q :slot-key] :parameter/value :other)]
    (is (= :different-slot-or-owner
           (h/reason #((consolidate a b p q owner) altered))))
    (is (= :populated-accessor-owner
           (h/reason #((consolidate a b p q owner)
                       (h/replace-value facts [:env owner] :cell/content (compound/empty-compound-object))))))
    (let [populated (h/replace-value facts [:env b] :cell/content (compound/empty-compound-object))]
      (is (= :populated-contraction
             (h/reason #(proof/rebuild populated [(consolidate a b p q owner)] {})))))))
