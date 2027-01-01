(ns propagators.infra.event-test
  (:require [clojure.test :refer [deftest is testing]]
            [propagators.infra.cells.value :as value]
            [propagators.infra.datastructures.event :as event]
            [propagators.infra.ids :as ids]))

(defn- content
  [& facts]
  (reduce event/merge-content value/nothing facts))

(deftest event-content-keeps-source-local-freshness
  (testing "newer facts dominate older facts for the same input/source"
    (let [events (content (event/active-event :slider :widget 1 10)
                          (event/active-event :slider :widget 2 20))]
      (is (= {[:slider :widget] 20}
             (event/active-values events)))))

  (testing "same source/timestamp conflicting values contradict"
    (is (value/contradiction?
         (content (event/active-event :slider :widget 1 10)
                  (event/active-event :slider :widget 1 11)))))

  (testing "different sources with different timestamps remain fresh"
    (let [events (content (event/active-event :left :keyboard 1 10)
                          (event/active-event :right :mouse 7 4))]
      (is (= {[:left :keyboard] 10
              [:right :mouse] 4}
             (event/active-values events)))))

  (testing "source retraction removes the source from strongest projection"
    (let [events (content (event/active-event :slider :widget 1 10)
                          (event/retraction-event :slider :widget 2))]
      (is (= {} (event/active-values events)))
      (is (value/nothing? (event/strongest-value events))))))

(deftest event-contradictions-carry-canonical-evidence
  (let [left (event/active-event :value :left 1 10)
        right (event/active-event :value :right 2 20)
        retracted-right (event/retraction-event :value :right 3)
        conflict-content (content left right)
        contradiction (event/strongest-value conflict-content)
        resolved (event/strongest-value
                  (event/merge-content conflict-content retracted-right))]
    (is (value/contradiction? contradiction))
    (is (= #{{:input-id :value :source :left :timestamp 1}
             {:input-id :value :source :right :timestamp 2}}
           (value/contradiction-provenance contradiction)))
    (is (= [10] (vec (vals (event/active-values resolved)))))))

(deftest structural-event-contradictions-retain-provenance
  (let [left (event/active-event :slider :widget 1 10)
        right (event/active-event :slider :widget 1 11)
        contradiction (event/merge-content left right)]
    (is (value/contradiction? contradiction))
    (is (= #{{:input-id :slider :source :widget :timestamp 1}}
           (value/contradiction-provenance contradiction)))))

(deftest event-composite-timestamps-keep-derived-freshness
  (let [a-id (ids/->NodeId
              (java.util.UUID/fromString
               "019f380b-bb42-7287-a14e-066c48b2376e"))
        c-id (ids/->NodeId
              (java.util.UUID/fromString
               "019f380b-bb42-7287-a14e-066c48b2376f"))
        source "slider-panel-0"
        derived-source [:event/derived :sum #{[a-id source] [c-id source]}]
        older-evidence #{{:input-id a-id :source source :timestamp 3}
                         {:input-id c-id :source source :timestamp 3}}
        newer-evidence #{{:input-id a-id :source source :timestamp 4}
                         {:input-id c-id :source source :timestamp 4}}
        events (content
                (event/event-fact {:input-id :sum
                                   :source derived-source
                                   :timestamp older-evidence
                                   :value 13
                                   :evidence older-evidence})
                (event/event-fact {:input-id :sum
                                   :source derived-source
                                   :timestamp newer-evidence
                                   :value 14
                                   :evidence newer-evidence}))]
    (is (= {[:sum derived-source] 14}
           (event/active-values events)))))

(deftest event-composite-timestamps-ignore-stale-duplicate-evidence
  (let [source :widget
        derived-source [:event/derived :sum #{[:a source] [:b source] [:c source]}]
        active-3 #{{:input-id :a :source source :timestamp 3}
                   {:input-id :b :source source :timestamp 3}
                   {:input-id :c :source source :timestamp 3}}
        stale-retraction #{{:input-id :b :source source :timestamp 2}
                           {:input-id :a :source source :timestamp 4}
                           {:input-id :b :source source :timestamp 3}
                           {:input-id :c :source source :timestamp 3}}
        active-4 #{{:input-id :a :source source :timestamp 4}
                   {:input-id :b :source source :timestamp 4}
                   {:input-id :c :source source :timestamp 4}}
        events (content
                (event/event-fact {:input-id :sum
                                   :source derived-source
                                   :timestamp active-3
                                   :value 75
                                   :evidence active-3})
                (event/event-fact {:input-id :sum
                                   :source derived-source
                                   :timestamp stale-retraction
                                   :source-state event/retracted-state
                                   :evidence stale-retraction})
                (event/event-fact {:input-id :sum
                                   :source derived-source
                                   :timestamp active-4
                                   :value 76
                                   :evidence active-4}))]
    (is (= {[:sum derived-source] 76}
           (event/active-values events)))))

(deftest event-compatibility-is-source-aware
  (testing "same-source mismatched timestamps do not combine"
    (is (false?
         (event/compatible?
          [(content (event/active-event :a :widget 1 10))
           (content (event/active-event :b :widget 2 4))]))))

  (testing "same-source matched timestamps combine"
    (is (true?
         (event/compatible?
          [(content (event/active-event :a :widget 2 10))
           (content (event/active-event :b :widget 2 4))]))))

  (testing "different-source mismatched timestamps combine"
    (is (true?
         (event/compatible?
          [(content (event/active-event :a :keyboard 1 10))
           (content (event/active-event :b :mouse 7 4))]))))

  (testing "combined evidence preserves source timestamps"
      (is (= #{{:input-id :a :source :keyboard :timestamp 1}
	             {:input-id :b :source :mouse :timestamp 7}}
	           (event/combined-evidence
	            [(content (event/active-event :a :keyboard 1 10))
	             (content (event/active-event :b :mouse 7 4))])))))

(deftest event-lift-applies-scalar-functions-to-compatible-events
  (testing "same-source matched timestamps combine"
    (let [left (content (event/active-event :a :widget 2 10))
          right (content (event/active-event :b :widget 2 4))
          lifted (event/lift :sum + [left right] [nil nil])]
      (is (= {[:sum [:event/derived
                     :sum
                     #{[:a :widget] [:b :widget]}]]
              14}
             (event/active-values lifted)))
      (is (= #{{:input-id :a :source :widget :timestamp 2}
               {:input-id :b :source :widget :timestamp 2}}
             (event/evidence lifted)))))

  (testing "same-source mismatched timestamps retract derived output"
    (let [left (content (event/active-event :a :widget 1 10))
          right (content (event/active-event :b :widget 2 4))
          lifted (event/lift :sum + [left right] [nil nil])
          latest (first (event/latest-facts lifted))]
      (is (= {} (event/active-values lifted)))
      (is (= event/retracted-state (event/source-state latest)))))

  (testing "different-source mismatched timestamps combine"
    (let [left (content (event/active-event :a :keyboard 1 10))
          right (content (event/active-event :b :mouse 7 4))
          lifted (event/lift :sum + [left right] [nil nil])]
      (is (= [14] (vec (vals (event/active-values lifted)))))))

  (testing "constants combine with every event tuple"
    (let [events (content (event/active-event :a :widget 3 10))
          lifted (event/lift :plus-one + [events 1] [nil 1])]
      (is (= [11] (vec (vals (event/active-values lifted))))))))

(deftest derived-stamps-have-the-same-order-at-the-terminal-and-in-a-cell
  (let [stamp (fn [t] {:guard #{{:input-id :x :source :x :timestamp t}}
                       :selected #{}})]
    (is (event/later? (stamp 10) (stamp 9)))
    (is (not (event/later? (stamp 9) (stamp 9))))
    (is (not (event/later? (stamp 9) (stamp 10))))
    (is (event/later? 10 9))))

(deftest a-derived-reading-retires-just-the-withdrawn-source
  (let [west (event/active-event :temp :west 1 2)
        east (event/active-event :temp :east 1 2)
        off (event/retraction-event :temp :east 2)
        later (event/active-event :temp :west 3 3)
        inputs (rest (reductions event/merge-content value/nothing [west east off later]))
        updates (mapv #(event/lift :plus-one inc [%] [nil]) inputs)
        result (reduce event/merge-content updates)
        reordered (reduce event/merge-content (reverse updates))]
    (doseq [content [result reordered]]
      (is (= 7 (count (event/facts content))))
      (is (= [4] (mapv event/event-value (event/active-facts content))))
      (is (= #{:west} (set (map :source (event/combined-evidence [content])))))
      (is (= [true false] (sort-by not (map event/active? (event/latest-facts content))))))))

(deftest reselecting-an-arm-keeps-its-source-while-the-evidence-changes
  (let [select (fn [tick n more]
                 (let [guard #{{:input-id :test :source :switch :timestamp tick}}]
                   (event/event-fact {:input-id :arm :source :selection
                                      :timestamp {:guard guard :selected more}
                                      :evidence (into guard more) :value n})))
        x #{{:input-id :value :source :sensor :timestamp 4}}
        before (select 1 7 x)
        after (select 2 42 #{})
        derive (fn [v] (event/lift :double #(* % 2) [(event/lift :inc inc [v] [nil])] [nil]))
        result (event/merge-content (derive before) (derive after))]
    (is (= 2 (count (event/facts result))))
    (is (= [86] (mapv event/event-value (event/active-facts result))))
    (is (= (event/fact-evidence after) (event/combined-evidence [result])))
    (is (= (event/fact-evidence before) (event/combined-evidence [(derive before)])))))

(deftest an-in-flight-join-does-not-poison-its-current-reading
  (let [x #(event/active-event :x :clock % %)
        add #(event/lift :sum + [%1 %2] [nil nil])
        via #(event/lift :derived inc [%] [nil])
        before (add (x 1) (via (x 1)))
        waiting (add (x 2) (via (x 1)))
        after (add (x 2) (via (x 2)))]
    (is (value/nothing? (event/reading (content before waiting))))
    (is (= 5 (event/reading (content before waiting after))))
    (is (= 5 (event/reading (content after waiting before))))
    (is (= #{{:input-id :x :source :clock :timestamp 2}}
           (event/combined-evidence [(content waiting after)])))))

(deftest repeated-joins-have-one-clock-entry-per-source
  (let [cascade (fn [tick]
                  (reduce (fn [node i]
                            (event/lift [:add i] + [node node] [nil nil]))
                          (event/active-event :x :single tick tick)
                          (range 18)))
        newest (cascade 2)
        result (content (cascade 1) newest)]
    (is (= 524288 (event/reading result)))
    (is (= 1 (count (event/stamps (event/latest-facts newest)))))
    (is (= #{:single} (set (map :source (event/combined-evidence [result])))))))

(deftest feedback-with-no-new-evidence-reaches-a-fixed-point
  (let [x (event/active-event :x :clock 1 0)]
    (doseq [feedback [(fn [v] (event/lift :sum + [v 0] [nil 0]))
                      (fn [v] (event/lift :sum + [v v] [nil nil]))]]
      ;; Bound the loop so a regression reports the new facts instead of hanging.
      (let [revisit (fn [v] (event/merge-content v (feedback v)))
            snapshots (take 5 (rest (iterate revisit x)))]
        (is (= [2 2 2 2 2] (mapv #(count (event/facts %)) snapshots)))
        (is (every? #(= 0 (event/reading %)) snapshots))
        (is (every? #(= (event/stamps [x]) (event/stamps (event/latest-facts %)))
                    snapshots))))))

(deftest reconverging-paths-advance-only-as-their-source-advances
  (let [x #(event/active-event :x :clock % %)
        add #(event/lift :sum + [%1 %2] [nil nil])
        stamp #(event/stamps (event/latest-facts %))
        pending (add (x 1) (add (x 2) (x 3)))
        closer (add (add (x 3) (x 2)) (x 2))
        ready (add (x 3) (add (x 3) (x 3)))]
    (is (= (stamp pending) (stamp (add (add (x 3) (x 1)) (x 2)))))
    (is (= (stamp pending) (stamp (add pending pending))))
    (is (event/later? (stamp closer) (stamp pending)))
    (is (event/later? (stamp ready) (stamp closer)))
    (is (value/nothing? (event/reading (content pending closer))))
    (is (= 9 (event/reading (content ready closer pending))))))
