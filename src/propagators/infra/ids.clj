(ns propagators.infra.ids
  "Sortable, decentralized node ids (RFC-9562 UUID v7)."
  (:require [clj-uuid :as uuid]))

(defrecord NodeId [uuid])

(defn node-id?
  [x]
  (and (map? x)
       (contains? x :uuid)
       (instance? java.util.UUID (:uuid x))))

(defn unwrap-node-id
  "UUID from node id value."
  [id]
  (when (node-id? id)
    (:uuid id)))

(defn new-node-id
  "New time-ordered node id."
  []
  (->NodeId (uuid/v7nc)))

(defn new-node-id-secure
  "Cryptographically random node id."
  []
  (->NodeId (uuid/v7)))

(defn node-instant
  [id]
  (uuid/get-instant (unwrap-node-id id)))

(defn plain-node-id? [x]
  (and (instance? NodeId x) (= 1 (count x)) (nil? (meta x))
       (instance? java.util.UUID (:uuid x))))

(defn default-id-printing? []
  (and *print-readably* *print-namespace-maps* (not *print-dup*) (not *print-meta*)
       (nil? *print-length*) (nil? *print-level*)))

(defn- append-part [^StringBuilder out x]
  (cond
    (or (keyword? x) (and (symbol? x) (nil? (meta x))) (instance? Long x))
    (.append out ^Object x)

    (plain-node-id? x)
    (doto out
      (.append "#propagators.infra.ids.NodeId{:uuid #uuid \"")
      (.append ^Object (:uuid x))
      (.append "\"}"))

    (and (or (instance? clojure.lang.PersistentVector x) (instance? clojure.lang.ArraySeq x))
         (nil? (meta x)))
    (let [vector-form? (vector? x)]
      (.append out (if vector-form? "[" "("))
      (when (reduce (fn [prev part]
                      (when (identical? prev out) (.append out " "))
                      (or (append-part out part) (reduced false)))
                    ::first x)
        (.append out (if vector-form? "]" ")"))))))

(defn derived-id
  "Preserve the UTF-8 pr-str seed, including record tags and sequence delimiters."
  [seed]
  (let [out (StringBuilder. 128)
        text (if (and (default-id-printing?) (append-part out seed))
               (.toString out)
               (pr-str seed))]
    (->NodeId (java.util.UUID/nameUUIDFromBytes (.getBytes ^String text "UTF-8")))))
