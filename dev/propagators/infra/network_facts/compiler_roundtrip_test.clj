(ns propagators.infra.network-facts.compiler-roundtrip-test
  "Optional integration: supply the verified lain-compiler source on the classpath."
  (:require [clojure.test :refer [deftest is]]
            [propagators.compiler.main :as compiler]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.network-facts.export :as export]
            [propagators.infra.network-facts.import :as import]
            [propagators.infra.cells.value :as value]
            [propagators.infra.datastructures.compound-object :as obj]))

(defn runtime-shape [network]
  {:cells (count (filter #(contains? % :content) (vals (:env network))))
   :propagators (count (filter #(contains? % :activate) (vals (:env network))))
   :edges (reduce + (map #(count (:outputs %)) (vals (:graph network))))
   :degrees (frequencies (map #(vector (count (:inputs %)) (count (:outputs %)))
                              (vals (:graph network))))})

(deftest compiler-produced-net-round-trip-before-and-after-activation
  (let [compiled (compiler/compile-source
                  "(let [bias 4] (define add (network [x] (+ bias x))) (add 1))")
        network (:net compiled)
        facts (export/net->facts network)
        rebuilt (import/facts->net facts)
        original-run (nb/run-propagators network (:props compiled))
        rebuilt-run (nb/run-propagators rebuilt (:props compiled))
        control-run (nb/run-propagators network (:props compiled))]
    (is (= network rebuilt))
    (is (= 5 (net/network-cell-strongest original-run (:cell compiled))))
    (is (= 5 (net/network-cell-strongest rebuilt-run (:cell compiled))))
    (is (not= (:graph original-run) (:graph control-run)))
    (is (= (runtime-shape original-run) (runtime-shape control-run) (runtime-shape rebuilt-run)))
    (is (= original-run (import/facts->net (export/net->facts original-run))))
    (println :compiler-roundtrip-before {:cells (count (filter #(contains? % :content) (vals (:env network))))
                                        :propagators (count (:props compiled))}
             :after {:entries (count (:env original-run)) :triples (count facts)})))

(deftest compiler-round-trip-late-binding-independent-copies
  (let [compiled (compiler/compile-source "(let-cell [input] (list input (+ input 1)))")
        initial (nb/run-propagators (:net compiled) (:props compiled))
        copied (import/facts->net (export/net->facts initial))
        input (obj/existing-slot-cell-id initial :car (:cell compiled))
        tail (obj/existing-slot-cell-id initial :cdr (:cell compiled))
        answer (obj/existing-slot-cell-id initial :car tail)
        wake (fn [network value]
               (let [seeded (nb/seed-cell network input value)]
                 (nb/run-propagators seeded (nb/neighbor-propagator-ids seeded input))))
        original-run (wake initial 4)
        copied-run (wake copied 8)]
    (is (some? input))
    (is (value/nothing? (net/network-cell-strongest initial answer)))
    (is (= 5 (net/network-cell-strongest original-run answer)))
    (is (= 9 (net/network-cell-strongest copied-run answer)))
    (is (value/nothing? (net/network-cell-strongest initial input)))
    (is (= initial copied))))
