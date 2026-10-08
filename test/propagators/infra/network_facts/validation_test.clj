(ns propagators.infra.network-facts.validation-test
  (:require [clojure.test :refer [deftest is]]
            [propagators.infra.cells.value :as value]
            [propagators.infra.graph :as graph]
            [propagators.infra.ids :as ids]
            [propagators.infra.message :refer [message]]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.network-facts.export :as e]
            [propagators.infra.network-facts.import :as i]
            [propagators.infra.network-facts.rewrite :as r]
            [propagators.infra.network-facts.rewrite-test :as proof]
            [propagators.infra.network-facts.support :as h]
            [propagators.infra.propagator :as prop]
            [propagators.infra.relationship :as relationship]))

(deftest direct-import-rejects-invalid-aliases-and-stale-references
  (let [{:keys [a b facts]} (proof/fixture)
        result (r/rewrite-facts facts [proof/collapse-link])]
    (is (= :alias-cycle
           (h/reason #(i/facts->net (:facts result) {:source-facts facts :id-map {a b b a}}))))
    (is (= :missing-alias-destination
           (h/reason #(i/facts->net (:facts result)
                                   {:source-facts facts :id-map {b (ids/new-node-id)}}))))
    (let [hidden (into (:facts result) #{[e/root :net/dictionary-entry [:dict :hidden]]
                                        [[:dict :hidden] :dictionary/key :hidden]
                                        [[:dict :hidden] :dictionary/value {:premises #{(first (keys (:id-map result)))}}]})]
      (is (= :retired-reference
             (h/reason #(i/facts->net hidden {:source-facts facts :id-map (:id-map result)})))))))

(deftest parameters-explicitly-remap-hidden-id-dependencies
  (let [{:keys [a b out network facts]} (proof/fixture)
        driver (ids/new-node-id)
        prepared (nb/ensure-cell network driver)
        factory (fn [{:keys [observed]} _ outputs]
                  (fn [_ _ network] [(message (first outputs) (net/network-cell-strongest network observed))]))
        [p installed] ((prop/construct-propagator :hidden (factory {:observed b} [driver] [out])
                                                [driver] [out]) prepared)
        all (into (into facts (e/net->facts installed))
                  (h/recipe-facts p :hidden factory [[:observed b true]] [driver] [out]))
        ;; Replace graph/entity facts from the larger Net, retaining recipe triples.
        source (into (e/net->facts installed)
                     (filter (fn [[entity attribute _]]
                               (or (= :propagator/recipe attribute)
                                   (contains? #{:recipe :port :parameter} (first entity)))) all))
        {:keys [net id-map]} (proof/rebuild source [proof/collapse-link] {})
        id (get id-map b b)
        run (nb/run-propagators (nb/seed-cell net id 17) [p])]
    (is (= 17 (net/network-cell-strongest run out)))
    (is (= id (:observed (:parameters (i/recipe (e/index-facts (:facts (r/rewrite-facts source [proof/collapse-link]))) [:env p])))))))

(deftest ordered-ports-not-adjacency-determine-activation
  (let [a (ids/new-node-id) b (ids/new-node-id) out (ids/new-node-id)
        factory (fn [_ inputs outputs]
                  (fn [_ _ network]
                    [(message (first outputs)
                              (- (net/network-cell-strongest network (first inputs))
                                 (net/network-cell-strongest network (second inputs))))]))
        [p network] ((prop/construct-propagator :subtract (factory {} [a b] [out]) [a b] [out])
                     (nb/install-cells [a b out]))
        source (into (e/net->facts network) (h/recipe-facts p :subtract factory [] [a b] [out]))
        changed (-> source
                    (h/replace-value [:port p :input 0] :port/cell b)
                    (h/replace-value [:port p :input 1] :port/cell a))
        rebuilt (i/facts->net changed {:source-facts source :id-map {}})
        completed (nb/run-propagators (-> rebuilt (nb/seed-cell a 9) (nb/seed-cell b 4)) [p])]
    (is (= (:graph network) (:graph rebuilt)))
    (is (not (identical? (get-in network [:env p :activate]) (get-in rebuilt [:env p :activate]))))
    (is (= -5 (net/network-cell-strongest completed out)))))

(deftest outer-qualified-relationships-remap-and-nested-paths-reject
  (let [{:keys [a b facts network consumer]} (proof/fixture)
        qualify (fn [path] (assoc network :relationship
                                 (relationship/relate {} (relationship/node-key [:outer] consumer)
                                                      (relationship/node-key path b))))
        recipes (filter (fn [[entity attribute _]]
                          (or (= :propagator/recipe attribute)
                              (contains? #{:recipe :parameter :port} (first entity)))) facts)
        source (into (e/net->facts (qualify [:outer])) recipes)
        {:keys [net id-map]} (proof/rebuild source [proof/collapse-link] {})]
    (is (= #{[[:outer] (get id-map b b)]}
           (relationship/children (:relationship net) [[:outer] consumer])))
    (is (= :unsupported-qualified-reference
           (h/reason #(proof/rebuild (into (e/net->facts (qualify [:cell a])) recipes)
                                    [proof/collapse-link] {}))))))

(deftest extra-field-evidence-and-opaque-dictionary-deletion-reject
  (let [a (ids/new-node-id)
        network (-> (nb/install-cell net/empty-net a)
                    (assoc-in [:env a :receipt] {:support :preserved})
                    (assoc :dict {:opaque {:value 1}}))
        facts (e/net->facts network)
        changed (h/replace-value facts [:field [:env a] :receipt] :field/value :lost)
        deleted (into #{} (remove (fn [[entity _ value]]
                                   (or (= [:dict :opaque] entity)
                                       (= [:dict :opaque] value)))) facts)]
    (is (= :opaque-value-changed (h/reason #(i/facts->net changed {:source-facts facts :id-map {}}))))
    (is (= :opaque-value-changed (h/reason #(r/validate-rewrite facts deleted {}))))))

(deftest composed-aliases-and-normalized-destinations
  (let [a (ids/new-node-id) b (ids/new-node-id) c (ids/new-node-id)
        facts (e/net->facts (nb/install-cells [a b c]))
        rule1 #(h/contraction % b a [] :first)
        rule2 #(h/contraction % c b [] :second)
        {:keys [id-map facts]} (r/rewrite-facts facts [rule1 rule2])]
    (is (= {b a c a} id-map))
    (is (= 1 (count (i/members (e/index-facts facts) :net/env-entry))))))

(deftest validation-finishes-before-any-factory-call
  (let [{:keys [facts consumer network a b]} (proof/fixture)
        count* (atom 0)
        index (e/index-facts facts)
        factory (fn [& args] (swap! count* inc) (apply h/copy-factory args))
        changed (h/replace-value facts [:recipe consumer] :recipe/factory factory)
        broken (h/replace-value changed [:port consumer :input 0] :port/cell (ids/new-node-id))]
    (is (not= :accepted (h/reason #(i/facts->net broken {:source-facts facts :id-map {}}))))
    (is (= 0 @count*))))

(deftest opaque-objects-round-trip-but-contraction-rejects-unauditable-references
  (let [{:keys [a b network facts]} (proof/fixture)
        hidden (atom {:captured b})
        extra (assoc network :dict (assoc (:dict network) :hidden hidden))
        exported (into (e/net->facts extra)
                       (filter (fn [[entity attribute _]]
                                 (or (= :propagator/recipe attribute)
                                     (contains? #{:recipe :parameter :port} (first entity)))) facts))]
    (is (identical? hidden (get-in (i/facts->net exported) [:dict :hidden])))
    (is (= :uninspectable-reference
           (h/reason #(proof/rebuild exported [proof/collapse-link] {}))))))

(deftest invalid-factory-result-and-missing-source-reject
  (let [{:keys [facts consumer network]} (proof/fixture)
        changed (h/replace-value facts [:recipe consumer] :recipe/factory (fn [& _] 42))]
    (is (= :invalid-factory-result
           (h/reason #(i/facts->net changed {:source-facts facts :id-map {}}))))
    (is (= :missing-source-facts (h/reason #(i/facts->net facts {}))))
    (is (= network (i/facts->net facts)))))

(deftest foreign-protected-ids-and-ignored-attributes
  (let [a (ids/new-node-id) foreign (ids/new-node-id)
        facts (e/net->facts (nb/install-cell net/empty-net a))]
    (is (= facts (:facts (r/rewrite-facts facts [] {:protected-ids #{foreign}}))))
    (is (= :invalid-entry-attribute
           (h/reason #(i/validate-facts (conj facts [[:env a] :propagator/name :wrong-kind])))))))
