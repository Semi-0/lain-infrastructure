(ns propagators.infra.gur-test
  (:require [clojure.test :refer [deftest is]]
            [propagators.infra.cells.value :as value]
            [propagators.infra.core :as core]
            [propagators.infra.gur :as gur]
            [propagators.infra.message :refer [message]]
            [propagators.infra.network :as net]
            [propagators.infra.network-builder :as nb]
            [propagators.infra.gur.flat :as flat]))

(deftest public-gur-facade-delegates-to-flat-gur
  (is (identical? flat/recursive-declaration
                  gur/recursive-declaration))
  (is (identical? flat/apply-closure-effect
                  gur/apply-closure-effect))
  (is (identical? flat/when-effect
                  gur/when-effect)))

(deftest accumulating-only-operations-are-not-public-defaults
  (is (nil? (ns-resolve 'propagators.infra.gur
                        'p:accumulate-apply-closure)))
  (is (nil? (ns-resolve 'propagators.infra.gur
                        'p:run-accumulated-network))))

(deftest projected-operator-keeps-its-identity-and-original-evidence
  (let [operator-id (gur/stable-node-id [::operator])
        result-id (gur/stable-node-id [::result])
        closure (gur/recursive-closure
                 :inspect-operator
                 (fn [{:keys [operator closure-id]} _ out]
                   [(message out [closure-id (:evidence operator)])]))
        settle (fn [network effects]
                 (let [[tasks updated] (core/eval-activation-result effects network)]
                   (nb/run-propagators updated tasks)))
        pending (settle (gur/vm-net)
                        [(gur/apply-closure-effect operator-id [] result-id :callable)])
        ready (settle pending
                      [(message operator-id {:callable closure :evidence :route})])]
    (is (value/nothing? (net/network-cell-strongest pending result-id)))
    (is (= [operator-id :route] (net/network-cell-strongest ready result-id)))
    (is (flat/frame-declared? ready (gur/application-key operator-id [] result-id)))))
