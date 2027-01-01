(ns propagators.infra.slot-lookup-test
  (:require [clojure.test :refer [deftest is]]
            [propagators.infra.cells.cell :as cell]
            [propagators.infra.datastructures.compound-object.core :as obj]
            [propagators.infra.network :as net]))

(def kind (obj/internal-metadata-key :event :kind))

(deftest absent-fields-do-not-build-networks
  (with-redefs [obj/compound-object (fn [_] (throw (AssertionError. "unexpected conversion")))]
    (doseq [x [nil false 42 :scalar "text" [:a :b] {:field false} (zipmap (range 20) (range 20))]
            k [:missing kind]]
      (is (nil? (obj/slot-strongest x k)))
      (is (nil? (obj/slot-content x k))))))

(deftest present-fields-and-vector-shape
  (is (= :fact (obj/slot-content {kind :fact} kind)))
  (is (false? (obj/slot-strongest {:flag false} :flag)))
  (is (= 2 (obj/slot-content [42 43] :count)))
  (is (= 43 (obj/slot-strongest [42 43] 1)))
  (is (= 0 (obj/slot-strongest [] :count))))

(deftest reflective-reads-follow-the-live-cell-in-each-snapshot
  (let [original (obj/compound-object {kind :v1})
        id (obj/slot-cell-id original kind)
        updated (net/assoc-net-cell original id (cell/cell [:history] :v2))
        plain (into {} updated)
        replaced (obj/add-slot-cell updated kind :v3)]
    (doseq [x [updated plain]]
      (is (= id (obj/slot-cell-id x kind)))
      (is (= [:history] (obj/slot-content x kind)))
      (is (= :v2 (obj/slot-strongest x kind))))
    (is (= :v1 (obj/slot-value original kind)))
    (is (= :v3 (obj/slot-value replaced kind)))
    (is (= id (obj/slot-cell-id replaced kind)))
    (is (= (net/net-graph original) (net/net-graph replaced)))))
