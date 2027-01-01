(ns propagators.infra.helpers.task-queue
  "Immutable FIFO propagator task queue. Dedupes by node-id token; first schedule wins order."
  (:require [propagators.infra.ids :as ids]))

(def empty-queue
  {:task-queue/seen #{}
   :task-queue/q clojure.lang.PersistentQueue/EMPTY})

(defn task-queue? [x]
  (and (map? x)
       (contains? x :task-queue/seen)
       (contains? x :task-queue/q)))

(defn queue-empty? [q]
  (clojure.core/empty? (:task-queue/q q)))

(defn enqueue
  "Enqueue `node-id` if not already scheduled. Returns new queue."
  [q node-id]
  (when-not (ids/node-id? node-id)
    (throw (ex-info "expected node-id token" {:node-id node-id})))
  (if (contains? (:task-queue/seen q) node-id)
    q
    {:task-queue/seen (conj (:task-queue/seen q) node-id)
     :task-queue/q (conj (:task-queue/q q) node-id)}))

(defn- compare-ids [a b]
  ;; UUID text sorts by unsigned halves. UUID.compareTo uses signed halves.
  (let [^java.util.UUID x (:uuid a)
        ^java.util.UUID y (:uuid b)
        high (Long/compareUnsigned (.getMostSignificantBits x) (.getMostSignificantBits y))]
    (if (zero? high)
      (Long/compareUnsigned (.getLeastSignificantBits x) (.getLeastSignificantBits y))
      high)))

(defn enqueue-all [q node-ids]
  (reduce enqueue q
          (cond
            (or (not (set? node-ids)) (< (count node-ids) 2)) node-ids
            (and (ids/default-id-printing?) (every? ids/plain-node-id? node-ids))
            (sort compare-ids node-ids)
            :else (sort-by pr-str node-ids))))

(defn merge-queues
  "Enqueue every node-id from `b` into `a` (FIFO order preserved; `a` drains first)."
  [a b]
  (enqueue-all a (:task-queue/q b)))

(defn into-queue
  "Coerce `x` to a task queue: queue map, set, or seq of node-id tokens."
  [x]
  (cond
    (task-queue? x) x
    (or (set? x) (sequential? x)) (enqueue-all empty-queue x)
    :else (throw (ex-info "not a task queue" {:value x}))))

(defn pop-task
  "Returns `[node-id queue']` or `nil` when empty."
  [q]
  (when (seq (:task-queue/q q))
    (let [node-id (peek (:task-queue/q q))]
      [node-id {:task-queue/seen (disj (:task-queue/seen q) node-id)
                :task-queue/q (pop (:task-queue/q q))}])))
