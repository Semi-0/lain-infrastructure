(ns propagators.infra.network-facts.rewrite-test
  (:require [clojure.test :refer [deftest is]]
            [meander.epsilon :as m]
            [propagators.infra.cells.value :as value]
            [propagators.infra.ids :as ids]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.network-facts.export :as e]
            [propagators.infra.network-facts.import :as i]
            [propagators.infra.network-facts.rewrite :as r]
            [propagators.infra.network-facts.support :as h]
            [propagators.infra.stdlib.boundary :as boundary]))

(defn fixture []
  (let [a (ids/new-node-id) b (ids/new-node-id) out (ids/new-node-id)
        [links synced] (boundary/fast-bi-sync (nb/install-cells [a b out]) a b)
        [consumer network] (h/copy-prop synced b out)
        network (assoc network :dict {'answer b})
        [forward backward] links
        facts (into (e/net->facts network)
                    (concat (h/recipe-facts forward :bi-sync-link h/copy-factory [] [a] [b])
                            (h/recipe-facts backward :bi-sync-link h/copy-factory [] [b] [a])
                            (h/recipe-facts consumer :identity h/copy-factory [] [b] [out])))]
    {:a a :b b :out out :links links :consumer consumer :network network :facts facts}))

(defn collapse-link [facts]
  ;; Meander selects recipe triples; indexed joins avoid unordered set permutations.
  (let [index (e/index-facts facts)
        links (sort-by (fn [p] (str (first (:inputs (i/recipe index [:env p])))))
                       (m/search facts #{[[:recipe ?p] :recipe/kind :bi-sync-link]} ?p))]
    (if-let [[p q] (first (for [p links q links
                               :when (not= p q)
                               :let [left (i/recipe index [:env p]) right (i/recipe index [:env q])]
                               :when (and (= (:inputs left) (:outputs right))
                                          (= (:outputs left) (:inputs right)))] [p q]))]
      (let [left (i/recipe index [:env p])]
        (h/contraction facts (first (:outputs left)) (first (:inputs left)) [p q] :collapse-bi-sync))
      nil)))

(defn rebuild [facts rules options]
  (let [rewritten (r/rewrite-facts facts rules options)]
    (assoc rewritten :net (i/facts->net (:facts rewritten)
                                      {:source-facts facts :id-map (:id-map rewritten)}))))

(defn counts [network]
  {:cells (count (filter #(contains? % :content) (vals (:env network))))
   :propagators (count (filter #(contains? % :activate) (vals (:env network))))})

(deftest empty-bi-sync-contraction-and-remapped-external-writes
  (let [{:keys [a b out network facts consumer links]} (fixture)
        rewritten (rebuild facts [collapse-link] {})
        rebuilt (:net rewritten)
        aliases (:id-map rewritten)]
    (is (= {:cells 3 :propagators 3} (counts network)))
    (is (= {:cells 2 :propagators 1} (counts rebuilt)))
    (is (= 1 (count aliases)))
    (doseq [input [a b]]
      (let [original (nb/run-propagators (nb/seed-cell network input 7) (conj links consumer))
            modified (nb/run-propagators (nb/seed-cell rebuilt (get aliases input input) 7) [consumer])]
        (is (= 7 (net/network-cell-strongest original out)))
        (is (= 7 (net/network-cell-strongest modified out)))
        (is (= 7 (net/network-cell-strongest original a)))
        (is (= 7 (net/network-cell-strongest original b)))))
    (is (= (get aliases b b) (get (:dict rebuilt) 'answer)))
    (is (= [] (:report (r/rewrite-facts (:facts rewritten) [collapse-link]))))
    (is (= (:facts rewritten) (:facts (r/rewrite-facts (:facts rewritten) [collapse-link]))))
    (println :bi-sync-before (counts network) :after (counts rebuilt))))

(deftest conflicting-ordinary-values-preserve-contradiction
  (let [{:keys [a b out network facts consumer links]} (fixture)
        {:keys [net id-map]} (rebuild facts [collapse-link] {})
        original (nb/run-propagators (-> network (nb/seed-cell a 1) (nb/seed-cell b 2))
                                    (conj links consumer))
        target (get id-map b b)
        ;; Use the kernel's ordinary merge through a message, not overwriting a cell.
        patch (requiring-resolve 'propagators.infra.network-patch/apply-cell-patch)
        msg (requiring-resolve 'propagators.infra.message/message)
        [_ merged] (patch nil (msg target 2) (nb/seed-cell net target 1))
        modified (nb/run-propagators merged [consumer])]
    (is (value/contradiction? (net/network-cell-strongest original out)))
    (is (value/contradiction? (net/network-cell-strongest modified out)))))

(deftest edge-only-rewrite-exposes-stale-capture-recipe-fixes-it
  (let [a (ids/new-node-id) b (ids/new-node-id) c (ids/new-node-id)
        [p network] (h/copy-prop (nb/install-cells [a b c]) a b)
        graph (-> (:graph network)
                  (update-in [a :outputs] disj p)
                  (update-in [c :outputs] conj p)
                  (assoc-in [p :inputs] #{c}))
        stale (nb/run-propagators (nb/seed-cell (assoc network :graph graph) c 9) [p])
        facts (e/net->facts (assoc network :graph graph))
        original (e/net->facts network)
        recipes (h/recipe-facts p :identity h/copy-factory [] [c] [b])
        rebuilt (i/facts->net (into facts recipes) {:source-facts original :id-map {}})]
    (is (value/nothing? (net/network-cell-strongest stale b)))
    (is (= :missing-recipe
           (h/reason #(i/facts->net facts {:source-facts original :id-map {}}))))
    (is (= 9 (net/network-cell-strongest
              (nb/run-propagators (nb/seed-cell rebuilt c 9) [p]) b)))))

(deftest invalid-contractions-are-atomic
  (let [{:keys [a b facts network]} (fixture)]
    (is (= :alias-cycle (h/reason #(r/normalize-id-map {a b b a}))))
    (is (= :protected-id (h/reason #(rebuild facts [collapse-link] {:protected-ids #{a b}}))))
    (is (= :populated-contraction
           (h/reason #(rebuild (h/replace-value facts [:env a] :cell/content 4)
                              [collapse-link] {}))))
    (is (= :unsupported-opaque-reference
           (h/reason #(rebuild (into facts #{[e/root :net/dictionary-entry [:dict :hidden]]
                                              [[:dict :hidden] :dictionary/key :hidden]
                                              [[:dict :hidden] :dictionary/value {:hidden a :other b}]})
                              [collapse-link] {}))))
    (is (= :populated-contraction
           (h/reason #(rebuild (h/replace-value facts [:env a] :cell/content
                                               [:nothing {:provenance #{:claim}}])
                              [collapse-link] {}))))
    (is (= network (i/facts->net facts)))))

(deftest missing-recipes-invalid-rules-and-evidence-edit
  (let [{:keys [a facts consumer]} (fixture)
        entities (h/entity-closure (e/index-facts facts) [[:recipe consumer]])
        without-recipes (into #{} (remove (fn [[entity attribute _]]
                                            (or (and (= [:env consumer] entity)
                                                     (= :propagator/recipe attribute))
                                                (contains? entities entity)))) facts)]
    (is (= :invalid-rule (h/reason #(r/rewrite-facts facts [42]))))
    (is (= :invalid-proposal (h/reason #(r/rewrite-facts facts [(fn [_] {:rule :bad})]))))
    (is (= :cell-evidence-changed
           (h/reason #(r/validate-rewrite facts (h/replace-value facts [:env a] :cell/strongest 3) {}))))
    (is (= :missing-recipe (h/reason #(rebuild without-recipes [collapse-link] {}))))))
