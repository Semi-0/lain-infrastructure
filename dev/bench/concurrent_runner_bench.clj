(ns concurrent-runner-bench
  "Matched prepared-Net comparison. Run clojure -M:bench -m concurrent-runner-bench
  [workers=4] [pairs=20] [reverse=false]. Reverse the initial order in a fresh JVM."
  (:require [propagators.infra.helpers.task-queue :as tq]
            [propagators.infra.ids :refer [new-node-id]]
            [propagators.infra.message :refer [message]]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.propagator :as prop]
            [propagators.infra.runner :as sequential])
  (:import [com.sun.management ThreadMXBean]
           [java.lang.management ManagementFactory]
           [java.util.concurrent Executors ThreadFactory ThreadPoolExecutor TimeUnit]))

(defn- chain [length]
  (let [cells (vec (repeatedly (inc length) new-node-id))
        step (prop/primitive-propagator :bench/step inc)
        [network tasks] (reduce
                         (fn [[n ids] [in out]]
                           (let [[id n'] ((step in out) n)] [n' (conj ids id)]))
                         [(nb/seed-cell (nb/install-cells cells) (first cells) 0) []]
                         (partition 2 1 cells))]
    {:network network :tasks (tq/into-queue [(first tasks)]) :eligible (set tasks)
     :expected (zipmap cells (range))}))

(defn- sum-roots ^double [^long seed ^long rounds]
  (loop [i rounds total (double seed)]
    (if (zero? i) total
        (recur (dec i) (+ total (Math/sqrt (double (+ i seed))))))))

(defn- fan [width rounds]
  ;; Each writer publishes a unique result and a common positive-value claim.
  ;; The shared destination deliberately exercises equality and duplicate delivery.
  (let [shared (new-node-id)
        activate (fn [[in] [out common] n]
                   (let [v (sum-roots (net/network-cell-strongest n in) rounds)]
                     [(message out v) (message common (pos? v))]))]
    (reduce
     (fn [{:keys [network tasks eligible expected]} x]
       (let [in (new-node-id) out (new-node-id)
             [id n] ((prop/construct-propagator :bench/sum activate [in] [out shared])
                     (-> network (nb/install-cell in x x) (nb/install-cell out)))]
         {:network n :tasks (tq/enqueue tasks id) :eligible (conj eligible id)
          :expected (assoc expected out (sum-roots x rounds))}))
     {:network (nb/install-cell net/empty-net shared) :tasks tq/empty-queue
      :eligible #{} :expected {shared true}}
     (range 1 (inc width)))))

(defn- settled [result]
  (when-not (and (= :completed (:status result)) (empty? (:failures result)))
    (throw (ex-info "runner did not settle cleanly" (dissoc result :network) (:error result))))
  (:network result))

(defn- oracle [{:keys [tasks network expected]}]
  (let [final (settled (sequential/run-network tasks network))]
    (doseq [[id v] expected]
      (when-not (= v (net/network-cell-strongest final id))
        (throw (ex-info "bad fixture" {:cell id :expected v}))))
    final))

(defn- counters [^ThreadMXBean bean ^longs ids]
  (let [cpu (mapv #(.getThreadCpuTime bean (long %)) ids)
        allocation (.getThreadAllocatedBytes bean ids)]
    (when (or (some neg? cpu) (some neg? allocation))
      (throw (ex-info "thread counters unavailable" {})))
    [(reduce + cpu) (reduce + allocation)]))

(defn- sample [read-counters run state expected]
  (let [[cpu bytes] (read-counters)
        start (System/nanoTime)
        result (run state)
        elapsed (- (System/nanoTime) start)
        [cpu' bytes'] (read-counters)]
    ;; Include activation, scheduling, cell delivery and drain, exclude equality checks.
    (when-not (= expected (settled result))
      (throw (ex-info "final immutable networks differ" {})))
    {:wall-ms (/ elapsed 1e6) :cpu-ms (/ (- cpu' cpu) 1e6) :bytes (- bytes' bytes)}))

(defn- summary [xs]
  (let [sorted (vec (sort xs))
        n (count sorted)
        at #(sorted (long (* % (dec n))))]
    {:p25 (at 0.25)
     :median (/ (+ (sorted (quot (dec n) 2)) (sorted (quot n 2))) 2.0)
     :p75 (at 0.75)}))

(defn- measure [label fixture make-run pool workers read-counters pairs reverse?]
  (let [expected (oracle fixture)
        state (select-keys fixture [:network :tasks])
        runs {:serial (fn [{:keys [tasks network]}] (sequential/run-network tasks network))
              :concurrent (make-run pool workers (:eligible fixture))}
        pair (fn [i]
               (let [order (if (= (even? i) reverse?) [:concurrent :serial] [:serial :concurrent])]
                 (into {} (for [k order] [k (sample read-counters (runs k) state expected)]))))]
    (dotimes [i 20] (pair i))
    (let [samples (mapv pair (range pairs))
          stats (into {} (for [k (keys runs)]
                           [k (into {} (for [m [:wall-ms :cpu-ms :bytes]]
                                         [m (summary (map (comp m k) samples))]))]))]
      (prn {:case label :samples samples})
      (prn {:case label :summary stats
            :paired-speedup (summary (map #(/ (:wall-ms (:serial %)) (:wall-ms (:concurrent %))) samples))})
      (flush))))

(defn -main [& [n p rev]]
  (let [workers (parse-long (or n "4")) pairs (parse-long (or p "20"))
        reverse? (Boolean/parseBoolean rev)
        make-run (requiring-resolve 'propagators.infra.experimental.runner.concurrent/runner)
        ^ThreadMXBean bean (ManagementFactory/getThreadMXBean)
        ids (atom [(.getId (Thread/currentThread))])
        factory (Executors/defaultThreadFactory)
        ^ThreadPoolExecutor pool (Executors/newFixedThreadPool
                                  workers
                                  (reify ThreadFactory
                                    (newThread [_ r]
                                      (let [t (.newThread factory r)]
                                        (swap! ids conj (.getId t)) t))))]
    (try
      (.setThreadCpuTimeEnabled bean true)
      (.setThreadAllocatedMemoryEnabled bean true)
      (.prestartAllCoreThreads pool)
      (let [tracked (long-array @ids)]
        (prn {:workers workers :pairs pairs :reverse reverse? :java (System/getProperty "java.version")})
        (doseq [[label fixture] [[:chain-128 (chain 128)] [:fan-32 (fan 32 0)]
                                 [:fan-32-25k (fan 32 25000)] [:fan-32-250k (fan 32 250000)]
                                 [:fan-32-2500k (fan 32 2500000)]]]
          (measure label fixture make-run pool workers #(counters bean tracked) pairs reverse?)))
      (finally
        (.shutdownNow pool)
        (.awaitTermination pool 5 TimeUnit/SECONDS)))))
