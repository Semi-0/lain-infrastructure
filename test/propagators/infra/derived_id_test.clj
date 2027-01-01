(ns propagators.infra.derived-id-test
  (:require [clojure.test :refer [deftest is]]
            [propagators.infra.helpers.task-queue :as queue]
            [propagators.infra.ids :as ids])
  (:import [java.nio.charset StandardCharsets]
           [java.util UUID]))

(defn- printed-id [key]
  (ids/->NodeId (UUID/nameUUIDFromBytes (.getBytes (pr-str key) StandardCharsets/UTF_8))))

(defn- id [hi lo] (ids/->NodeId (UUID. hi lo)))

(deftest same-seed-same-id
  (let [p (id -1 Long/MIN_VALUE)
        args (fn [& fields] fields)
        inputs [[:avatar :slot/name p]
                [:sync '空間/欄位 p :from->canonical]
                (args [:compiler-2/application p p] [0 :definition-value [:arg 1]] :literal)
                [] [[:empty []] []] [(symbol "") :a (symbol "") :b]
                (args (symbol "") p [] [:slot]) (vec (range 80))
                [:mixed [false true nil 2N "a\nb"] [p]]
                [:avatar (array-map :s/a 1 :s/b 2) p]
                [:avatar (array-map :s/b 2 :s/a 1) p]
                [:canonical (with-meta 'x {:origin 'y})]
                [:canonical (with-meta p {:source 1})]
                [:avatar :a (assoc p :other 1)]]
        check #(doseq [x inputs] (is (= (printed-id x) (ids/derived-id x))))]
    (is (not= (ids/derived-id (args :a p)) (ids/derived-id [:a p])))
    (check)
    (binding [*print-readably* false] (check))
    (binding [*print-namespace-maps* false] (check))
    (binding [*print-meta* true] (check))
    (binding [*print-level* 1] (check))
    (binding [*print-length* 1] (check))))

(deftest scheduling-preserves-printed-order-and-fifo
  (let [nodes [(id -1 0) (id 0 -1) (id Long/MIN_VALUE 0)
               (id 0 Long/MIN_VALUE) (id Long/MAX_VALUE 1) (id 0 0)]
        ordered #(vec (:task-queue/q (queue/into-queue %)))
        check #(doseq [xs [(set nodes)
                           (conj (set nodes) {:uuid (UUID. 0 1)})
                           (conj (set nodes) (assoc (first nodes) :extra 1))]]
                 (is (= (sort-by pr-str xs) (ordered xs))))]
    (is (= nodes (ordered (into nodes nodes))))
    (check)
    (binding [*print-length* 0] (check))
    (binding [*print-level* 0] (check))))
