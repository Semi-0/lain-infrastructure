(ns propagators.infra.experimental.runner.concurrent
  "Bounded concurrent activation over immutable Nets. FIFO or transactional publication."
  (:require [propagators.infra.graph :as graph]
            [propagators.infra.cells.cell :as cell]
            [propagators.infra.network-patch :as patch]
            [propagators.infra.helpers.task-queue :as tq]
            [propagators.infra.runner :as r]
            [propagators.infra.runner-constructor :as ctor])
  (:import [java.util.concurrent Callable ExecutorCompletionService ExecutorService Future RejectedExecutionException]))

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
    (let [^Callable task (bound-fn [] (activate id network))]
      (.submit pool task))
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

;; Each ref holds a complete cell, including evidence and strongest. Only
;; the declared neighborhood is live in a worker's immutable snapshot.
(defn- snapshot [base slots ids]
  (dosync
   (assoc base :env (reduce #(assoc %1 %2 @(slots %2)) (:env base) ids))))

(defn- publish! [slots reads writes before after]
  ;; Validate inputs AND destinations. An activation can replace a ranking
  ;; or consume a witness and append to an answer cell in the same commit.
  (dosync
   (when (every? #(identical? (ensure (slots %)) (get (:env before) %)) reads)
     (doseq [id writes]
       (ref-set (slots id) (get (:env after) id)))
     true)))

(defn- refine [base slots id reusable?]
  (let [node (get (:graph base) id)
        outs (set (graph/node-output-ids node))
        reads (into outs (graph/node-input-ids node))]
    (loop [attempt 0 retained nil]
      (let [before (snapshot base slots reads)
            {:keys [value error] :as activation} (or retained (activate id before))
            _ (when error (throw error))
            {:keys [messages effects]} (patch/normalize-activation-return (:activation-result value))
            writes (set (map :id messages))]
        (when (or (seq effects) (not-every? outs writes))
          (throw (ex-info "Expected declared cell messages only" {:id id})))
        (if (empty? messages)
          [id tq/empty-queue attempt]
          (let [[wake after] (r/evaluate-patches value before
                               {:success vector :fail (fn [e] (throw e))})]
            (when-not (and (identical? (:graph before) (:graph after))
                           (identical? (:dict before) (:dict after))
                           (identical? (:relationship before) (:relationship after)))
              (throw (ex-info "Topology changes require the FIFO runner" {:id id})))
            ;; Never reuse a computed cell or wake list. Only a certified
            ;; message can be merged again against a new destination.
            (cond
              (publish! slots reads writes before after) [id wake attempt]
              (and reusable? (= 1 (count messages))
                   (reusable? id (first messages) before))
              (recur attempt activation)
              :else (recur (inc attempt) nil))))))))

(defn async-runner
  "Opt-in for a fixed graph of certified pure, retryable, order-independent
  activations and cell handlers. Only direct cells, declared reads and writes,
  no effects or scoped routing. The caller owns the pool. Publication order
  can vary. Quiescent and paused results contain immutable cells only.
  Optional :reusable? (id message snapshot) certifies that a single message
  remains sound across ALL subsequent refinements in this run, even if its
  inputs change. The default retries the entire activation."
  [^ExecutorService pool width certified? & [{:keys [reusable?]}]]
  (when-not (pos-int? width) (throw (IllegalArgumentException. "Expected positive width")))
  (fn drive
    ([state] (drive state Long/MAX_VALUE))
    ([{:keys [network tasks] :as state} limit]
     (when-not (nat-int? limit) (throw (IllegalArgumentException. "Expected nonnegative limit")))
     (let [slots (into {} (for [[k v] (:env network) :when (cell/cell? v)] [k (ref v)]))
           done (ExecutorCompletionService. pool)]
       ;; A wakeup during an activation stays queued for a fresh read.
       (loop [queue (tq/into-queue tasks) active #{} left limit retries 0
              failures (:failures state)]
         (let [[id more] (tq/pop-task queue)]
           (cond
             (and id (pos? left) (< (count active) width) (not (active id)))
             (let [job (bound-fn []
                         (try
                           (when-not (certified? id)
                             (throw (ex-info "Uncertified asynchronous task" {:id id})))
                           (refine network slots id reusable?)
                           (catch Exception e [id tq/empty-queue 0 e])))]
               (.submit done ^Callable job)
               (recur more (conj active id) (dec left) retries failures))

             (seq active)
             (let [[pid wake attempts error] (.get (.take done))]
               (recur (tq/merge-queues queue wake) (disj active pid) left
                      (+ retries attempts)
                      (cond-> failures error (conj {:id pid :error error}))))

             :else
             (cond-> (assoc state :network (snapshot network slots (keys slots))
                            :tasks queue :retries retries
                            :status (cond id :paused (seq failures) :failed :else :completed))
               (seq failures) (assoc :failures failures :error (:error (first failures)))))))))))
