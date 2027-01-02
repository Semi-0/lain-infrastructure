(ns propagators.infra.experimental.concurrent-test
  (:require [clojure.test :refer [deftest is]]
            [propagators.infra.cells.value :as value]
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

(deftest executor-bindings-are-restored-after-failure
  (let [pool (Executors/newSingleThreadExecutor)
        x (ids/new-node-id)
        [a n] (install (nb/install-cells [x]) [] x (fn [_] (throw (ex-info "fail" {}))))
        [b n] (install n [] x (fn [_] *reading*))
        read-pool #(.get (.submit pool ^java.util.concurrent.Callable (fn [] *reading*)))]
    (try
      (is (= 0 (read-pool)))
      (let [res (binding [*reading* 19]
                  ((cr/runner pool 2 #{a b}) {:network n :tasks [a b]}))]
        (is (= [a] (mapv :id (:failures res))))
        (is (= 19 (net/network-cell-strongest (:network res) x))))
      (is (= 0 (read-pool)))
      (finally (.shutdownNow pool)))))
