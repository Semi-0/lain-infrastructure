(ns budget-tests
  "Each test var has its own hard deadline; aggregate duration is uncapped."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :as t]))

(defn namespaces []
  (->> (file-seq (io/file "test"))
       (filter #(.isFile %))
       (map #(.getPath %))
       (filter #(str/ends-with? % "_test.clj"))
       (map #(-> % (subs 5) (str/replace #"\.clj$" "")
                 (str/replace "_" "-") (str/replace "/" ".") symbol))
       sort vec))

(defn -main [& requested]
  (let [names (if (seq requested) (mapv symbol requested) (namespaces))
        started-at (str (java.time.Instant/now))
        counters (ref t/*initial-report-counters*)
        records (atom [])]
    (doseq [name names] (require name))
    (binding [t/*report-counters* counters]
      (doseq [name names
              var (sort-by #(str (:name (meta %)))
                           (filter #(-> % meta :test) (vals (ns-publics name))))]
        (let [before @counters
              start (System/nanoTime)
              task (future
                     (binding [t/*report-counters* counters]
                       (t/test-vars [var])))
              result (deref task 3000 ::timeout)
              ms (/ (- (System/nanoTime) start) 1e6)
              qualified (str (:ns (meta var)) "/" (:name (meta var)))]
          (if (or (= ::timeout result) (> ms 3000.0))
            (do (future-cancel task)
                (println :deadline-exceeded qualified :ms ms)
                (shutdown-agents)
                (System/exit 2))
            (do (swap! records conj {:test qualified :ms ms
                                     :counts (merge-with - @counters before)})
                (println :test qualified :ms (String/format java.util.Locale/ROOT "%.3f" (object-array [ms]))))))))
    (println :summary @counters :maximum-ms (apply max 0 (map :ms @records)))
    (when-let [path (System/getenv "NET_FACTS_TIMINGS")]
      (spit path (pr-str {:summary @counters :tests @records
                          :started-at started-at :finished-at (str (java.time.Instant/now))
                          :deadline-ms 3000 :namespaces names})))
    (shutdown-agents)
    (if (zero? (+ (:fail @counters) (:error @counters)))
      nil
      (System/exit 1))))
