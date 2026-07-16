(ns org.replikativ.briefkasten.blob-test
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.blob :as dh-blob]
            [org.replikativ.briefkasten.blob :as blob])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(deftest file-content-store-is-content-addressed
  (let [dir (str (Files/createTempDirectory "briefkasten-blobs-"
                                            (make-array FileAttribute 0)))
        store (blob/file-store dir)
        bytes (.getBytes "same attachment" "UTF-8")]
    (try
      (let [id-1 (blob/put-bytes! store bytes)
            id-2 (blob/put-bytes! store bytes)]
        (testing "the Datahike store-ref pins content"
          (is (= (dh-blob/blob-id bytes) id-1))
          (is (= id-1 id-2)))
        (testing "content can be fetched without a host-specific path datom"
          (is (= (seq bytes) (seq (blob/get-bytes store id-1))))))
      (finally
        (doseq [f (reverse (file-seq (java.io.File. dir)))]
          (.delete f))))))
