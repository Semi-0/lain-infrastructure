(ns propagators.infra.experimental.runner.concurrent
  "Bounded concurrent activation over immutable Nets. Only the driver commits."
  (:require [propagators.infra.graph :as graph]
            [propagators.infra.helpers.task-queue :as tq]
            [propagators.infra.runner :as r]
            [propagators.infra.runner-constructor :as ctor])
  (:import [clojure.lang Var]
           [java.util.concurrent Callable ExecutorService Future RejectedExecutionException]))

(defn- activate [id network]
  (r/evaluate-propagator id network {:success (fn [value _] {:value value})
                                     :fail (fn [error] {:error error})}))

(defn- fresh? [id before after]
  ;; Cells can acquire new support without changing their strongest value.
  (or (identical? before after)
      (and (identical? (:graph before) (:graph after))
           (identical? (:dict before) (:dict after))
           (identical? (:relationship before) (:relationship after))
           (let [node (get (:graph before) id)
                 same? #(identical? (get (:env before) %) (get (:env after) %))]
             (and node (same? id)
                  (every? same? (graph/node-input-ids node)))))))

(defn- submit [^ExecutorService pool id network]
  (try
    ;; Convey thread bindings as in Clojure futures, restoring the caller-owned
    ;; pool's previous frame even when an activation throws.
    (let [frame (Var/cloneThreadBindingFrame)]
      (.submit pool
               (reify Callable
                 (call [_]
                   (let [prior (Var/getThreadBindingFrame)]
                     (try
                       (Var/resetThreadBindingFrame frame)
                       (activate id network)
                       (finally (Var/resetThreadBindingFrame prior))))))))
    (catch RejectedExecutionException _ nil)))

(defn- commit [state [expected snapshot ^Future job]]
  (let [result (when job (.get job))
        evaluate (fn [id network {:keys [success fail] :as k}]
                   (when-not (= expected id)
                     (throw (ex-info "FIFO changed during dispatch" {:expected expected :id id})))
                   (if (and result (fresh? id snapshot network))
                     (if-let [error (:error result)] (fail error) (success (:value result) network))
                     (r/evaluate-propagator id network k)))
        step (ctor/network-iterator-constructor r/fifo-task-policy evaluate r/evaluate-patches)]
    ((r/*advance-transform* step) state
                {:continue identity
                 :fail (fn [error]
                         (when (instance? Error error) (throw error))
                         (-> state
                             (assoc :tasks (second (tq/pop-task (:tasks state))))
                             (assoc :error error)
                             (update :failures (fnil conj []) {:id expected :error error})))})))

(defn runner
  "Construct a driver with a caller-owned pool. parallel? certifies pure,
  retryable activations reading only declared input cells. Unknown
  tasks run alone. Call with {:network n :tasks ids} and an optional maximum
  number of FIFO activations. Resume by passing back the returned checkpoint.
  Worker futures never enter a checkpoint. Retain prior states for history."
  [pool width parallel?]
  (when-not (pos-int? width) (throw (IllegalArgumentException. "Expected positive width")))
  (fn drive
    ([state] (drive state Long/MAX_VALUE))
    ([state limit]
     (when-not (nat-int? limit) (throw (IllegalArgumentException. "Expected nonnegative limit")))
     (loop [{:keys [network tasks failures] :as s} (update state :tasks tq/into-queue)
            left limit]
       (if (or (zero? left) (tq/queue-empty? tasks))
         (assoc s :status (cond (not (tq/queue-empty? tasks)) :paused
                                (seq failures) :failed
                                :else :completed))
         ;; Keep the admitted prefix queued until each commit. Earlier
         ;; wakeups must deduplicate against work already in flight.
         (let [queue (:task-queue/q tasks)
               ids (vec (take-while parallel? (take (min left width) queue)))
               batch (if (< (count ids) 2)
                       [[(peek queue) network nil]]
                       (mapv #(vector % network (submit pool % network)) ids))]
           (recur (reduce commit s batch) (- left (count batch)))))))))
