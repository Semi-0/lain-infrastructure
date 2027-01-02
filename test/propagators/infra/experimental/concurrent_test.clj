(ns propagators.infra.experimental.concurrent-test
  (:require [clojure.test :refer [deftest is]]
            [propagators.infra.cells.value :as value]
            [clojure.set :as sets]
            [propagators.infra.cells.merge :as cm]
            [propagators.infra.experimental.runner.concurrent :as cr]
            [propagators.infra.helpers.task-queue :as tq]
            [propagators.infra.ids :as ids]
            [propagators.infra.message :refer [message]]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.propagator :as prop]
            [propagators.infra.runner :as r])
  (:import [java.util.concurrent CountDownLatch Executors TimeUnit]))

(defmacro with-pool [pool & body]
  `(let [~pool (Executors/newFixedThreadPool 2)]
     (try ~@body (finally (.shutdownNow ~pool)))))

(defn- install [network inputs output f]
  ((prop/construct-propagator (fn [_ _ n] (message output (f n))) inputs [output]) network))

(def ^:dynamic *reading* 0)

(deftest concurrent-publication-and-immutable-checkpoints
  (with-pool pool
    (let [x (ids/new-node-id) y (ids/new-node-id)
          both (CountDownLatch. 2)
          barrier (fn [_]
                    (.countDown both)
                    (when-not (.await both 3 TimeUnit/SECONDS) (throw (ex-info "No overlap" {})))
                    *reading*)
          [a n] (install (nb/install-cells [x y]) [] x barrier)
          [b n] (install n [] x barrier)
          [c n] (install n [x] y #(inc (net/network-cell-strongest % x)))
          initial {:network n :tasks [a b]}
          run (cr/runner pool 2 #{a b c})]
      (binding [*reading* 12]
        (let [p (run initial 2) result (run p)]
          (is (= :paused (:status p)))
          (is (= [c] (vec (:task-queue/q (:tasks p)))))
          (is (= :completed (:status result)))
          (is (= 13 (net/network-cell-strongest (:network result) y)))
          (is (value/nothing? (net/network-cell-strongest (:network p) y)))
          (is (value/nothing? (net/network-cell-strongest n x)))
          (is (= result (run p)))
          (is (= (:network (r/run-network [a b] n)) (:network result))))))))

(deftest stale-results-and-failures-must-not-escape
  (with-pool pool
    (doseq [missing [(constantly 0) #(throw (ex-info "Premature" {}))]]
      (let [x (ids/new-node-id) y (ids/new-node-id)
            [a n] (install (nb/install-cells [x y]) [] x (constantly 1))
            [b n] (install n [x] y #(let [v (net/network-cell-strongest % x)]
                                       (if (value/nothing? v) (missing) v)))
            run (cr/runner pool 2 #{a b})
            result (run {:network n :tasks [a b]} 2)]
        (is (= :completed (:status result)))
        (is (= 1 (net/network-cell-strongest (:network result) y)))
        (is (= (:network (r/run-network [a b] n)) (:network result)))))))

(deftest isolate-failures-and-serialize-opaque-reads
  (with-pool pool
    (let [x (ids/new-node-id) y (ids/new-node-id)
          [bad n] (install (nb/install-cells [x y]) [] x (fn [_] (throw (ex-info "expected" {}))))
          [ok n] (install n [] x (constantly 42))
          [opaque n] (install n [] y #(net/network-cell-strongest % x))
          run (cr/runner pool 2 #{bad ok})
          s {:network n :tasks [bad ok opaque]}
          result (run (run s 0))]
      (is (= :failed (:status result)))
      (is (= [bad] (mapv :id (:failures result))))
      (is (= 42 (net/network-cell-strongest (:network result) y)))
      (is (tq/queue-empty? (:tasks result))))))

(deftest conflict-retains-both-publications
  (with-pool pool
    (let [x (ids/new-node-id)
          [a n] (install (nb/install-cells [x]) [] x (constantly 1))
          [b n] (install n [] x (constantly 2))
          run (cr/runner pool 2 #{a b})
          result (run {:network n :tasks [a b]})]
      (is (= :completed (:status result)))
      (is (= (:network (r/run-network [a b] n)) (:network result)))
      (is (value/contradiction? (net/network-cell-strongest (:network result) x))))))

(deftest observation-only-sees-commits
  (with-pool pool
    (let [x (ids/new-node-id) y (ids/new-node-id)
          [a n] (install (nb/install-cells [x y]) [] x (constantly 5))
          [b n] (install n [x] y #(net/network-cell-strongest % x))
          run (cr/runner pool 2 #{a b})
          log (atom [])
          observe (fn [advance]
                    (fn [s k]
                      (advance s (update k :continue
                                         (fn [resume]
                                           (fn [next-state]
                                             (swap! log conj (first (tq/pop-task (:tasks s))))
                                             (resume next-state)))))))]
      (binding [r/*advance-transform* observe]
        (is (= :completed (:status (run {:network n :tasks [a b]}))))
        (is (= [a b] @log))))))

(defn- meet! [^CountDownLatch latch]
  (.countDown latch)
  (when-not (.await latch 5 TimeUnit/SECONDS)
    (throw (ex-info "Workers did not overlap" {}))))

(deftest concurrent-refinement-retries-conflicting-publishers
  (with-pool pool
    (let [x (ids/new-node-id)
          [a n] (install (nb/install-cells [x]) [] x (constantly 1))
          [b n] (install n [] x (constantly 2))
          merge-cell cm/cell-merge strongest cm/strongest-value
          merges (CountDownLatch. 2) selections (CountDownLatch. 2)
          run (cr/async-runner pool 2 #{a b})
          result (with-redefs [cm/cell-merge (fn [c v g]
                                              (meet! merges)
                                              (merge-cell c v g))
                               cm/strongest-value (fn [c g]
                                                    (meet! selections)
                                                    (strongest c g))]
                   (run {:network n :tasks [a b]}))]
      (is (= :completed (:status result)))
      (is (= 1 (:retries result)))
      (is (value/contradiction? (net/network-cell-strongest (:network result) x)))
      (is (value/nothing? (net/network-cell-strongest n x))))))

(deftest changing-input-invalidates-entire-output-batch
  (with-pool pool
    (let [[x y z] (repeatedly 3 ids/new-node-id)
          stale (promise) committed (promise)
          [reader n] ((prop/construct-propagator
                       (fn [_ _ g]
                         (let [v (net/network-cell-strongest g x)
                               answer (if (value/nothing? v)
                                        (do (deliver stale true) (deref committed 5000 nil) 0)
                                        v)]
                           [(message y answer) (message z answer)]))
                       [x] [y z]) (nb/install-cells [x y z]))
          [writer n] (install n [] x (fn [_] (deref stale 5000 nil) 42))
          [signal n] ((prop/construct-propagator
                       (fn [_ _ _] (deliver committed true) nil) [x] []) n)
          run (cr/async-runner pool 2 #{reader writer signal})
          result (run {:network n :tasks [reader writer signal]})]
      (is (= :completed (:status result)))
      (is (pos? (:retries result)))
      (is (= [42 42 42] (mapv #(net/network-cell-strongest (:network result) %) [x y z]))))))

(deftest async-checkpoints-and-uncertified-work
  (with-pool pool
    (let [x (ids/new-node-id) y (ids/new-node-id)
          [a n] (install (nb/install-cells [x y]) [] x (constantly 2))
          [b n] (install n [x] y #(inc (net/network-cell-strongest % x)))
          [bad n] (install n [] y (constantly 999))
          run (cr/async-runner pool 2 #{a b})
          paused (run {:network n :tasks [a a]} 1)
          result (run paused)
          failed (run {:network n :tasks [bad a]})]
      (is (= :paused (:status paused)))
      (is (value/nothing? (net/network-cell-strongest (:network paused) y)))
      (is (= :completed (:status result)))
      (is (= (:network (r/run-network [a] n)) (:network result)))
      (is (= :failed (:status failed)))
      (is (= [bad] (mapv :id (:failures failed))))
      (is (= 3 (net/network-cell-strongest (:network failed) y))))))

(deftest async-never-publishes-half-an-answer
  (with-pool pool
    (let [[x y z] (repeatedly 3 ids/new-node-id)
          [sender n] ((prop/construct-propagator
                       (fn [_ _ _] [(message x 7) (message y 7)]) [] [x y])
                      (nb/install-cells [x y z]))
          [observer n] ((prop/construct-propagator
                         (fn [_ _ g]
                           (let [a (net/network-cell-strongest g x)
                                 b (net/network-cell-strongest g y)]
                             (when-not (= a b) (throw (ex-info "Torn snapshot" {})))
                             (when (= a 7) (message z a))))
                         [x y] [z]) n)
          run (cr/async-runner pool 2 #{sender observer})
          expected (:network (r/run-network [sender observer] n))]
      (dotimes [i 100]
        (let [tasks (if (odd? i) [sender observer] [observer sender])
              result (run {:network n :tasks tasks})]
          (is (= :completed (:status result)))
          (is (= expected (:network result))))))))

(deftest async-rejects-effects-and-undeclared-messages
  (with-pool pool
    (let [x (ids/new-node-id) y (ids/new-node-id)
          [a n] ((prop/construct-propagator
                  (fn [_ _ _] {:messages [(message x 1)] :effects [{:op :unknown}]})
                  [] [x]) (nb/install-cells [x y]))
          [b n] ((prop/construct-propagator (fn [_ _ _] (message y 2)) [] [x]) n)
          result ((cr/async-runner pool 2 #{a b}) {:network n :tasks [a b]})]
      (is (= :failed (:status result)))
      (is (= #{a b} (set (map :id (:failures result)))))
      (is (= n (:network result))))))

(deftest stale-restrictions-remerge-without-reactivation
  (with-pool pool
    (let [x (ids/new-node-id)
          domain #{1 2 3 4 5}
          initial (nb/install-cell net/empty-net x domain domain)
          merge-cell cm/cell-merge strongest cm/strongest-value]
      (with-redefs [cm/cell-merge (fn [old incoming n]
                                    (if (set? old) (sets/intersection old incoming)
                                        (merge-cell old incoming n)))
                    cm/strongest-value (fn [c n] (if (set? c) c (strongest c n)))]
        (doseq [[left right] [[#{1 2 3} #{3 4 5}] [#{1} #{2}] [#{2} #{2}]]
                reuse? [true false]]
          (let [both (CountDownLatch. 2)
                calls (atom 0)
                send-set (fn [s] (fn [_] (swap! calls inc) (meet! both) s))
                [a n] (install initial [] x (send-set left))
                [b n] (install n [] x (send-set right))
                allowed (fn [_ m _] (and reuse? (set? (:value m))))
                run (cr/async-runner pool 2 #{a b} {:reusable? allowed})
                result (run {:network n :tasks [a b]})
                expected (sets/intersection left right)]
            (is (= :completed (:status result)))
            (is (= (if reuse? 2 3) @calls))
            (is (= (if reuse? 0 1) (:retries result)))
            (is (= expected (net/network-cell-content (:network result) x)))
            (is (= expected (net/network-cell-strongest (:network result) x)))
            (is (= domain (net/network-cell-strongest n x)))))))))

(deftest stale-replacement-must-read-new-input
  (with-pool pool
    (let [[x y] (repeatedly 2 ids/new-node-id)
          ready (promise) committed (promise)
          [reader n] (install (nb/install-cells [x y]) [x] y
                              (fn [g]
                                (let [v (net/network-cell-strongest g x)]
                                  (if (value/nothing? v)
                                    (do (deliver ready true) (deref committed 5000 nil) 0)
                                    v))))
          [writer n] (install n [] x (fn [_] (deref ready 5000 nil) 42))
          [signal n] ((prop/construct-propagator
                       (fn [_ _ _] (deliver committed true) nil) [x] []) n)
          run (cr/async-runner pool 2 #{reader writer signal}
                               {:reusable? (fn [_ m _] (set? (:value m)))})
          result (run {:network n :tasks [reader writer signal]})]
      (is (= :completed (:status result)))
      (is (pos? (:retries result)))
      (is (= 42 (net/network-cell-strongest (:network result) y))))))
