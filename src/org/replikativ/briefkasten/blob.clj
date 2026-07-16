(ns org.replikativ.briefkasten.blob
  "Content-addressed storage for raw MIME and decoded attachments.

   Datahike owns reachability through :db.type/store-ref datoms; this namespace
   deliberately keeps bytes outside the database's konserve store so metadata
   replicas do not eagerly copy whole mailboxes. The filesystem backend is the
   local default. A hosted deployment can implement ContentStore over S3 while
   retaining the same content ids and schema."
  (:require [clojure.java.io :as io]
            [datahike.blob :as dh-blob])
  (:import [java.nio.file Files StandardCopyOption]
           [java.nio.file.attribute FileAttribute]))

(defprotocol ContentStore
  (put-bytes! [store bytes] "Store bytes once and return their content UUID.")
  (get-bytes [store content-id] "Return bytes for content-id, or nil.")
  (open-stream [store content-id] "Open an InputStream for content-id, or nil."))

(defrecord FileContentStore [root]
  ContentStore
  (put-bytes! [_ bytes]
    (let [content-id (dh-blob/blob-id bytes)
          target (io/file root (str content-id))]
      (when-not (.exists target)
        (.mkdirs (io/file root))
        (let [tmp (.toFile (Files/createTempFile (.toPath (io/file root))
                                                 ".briefkasten-blob-"
                                                 ".tmp"
                                                 (make-array FileAttribute 0)))]
          (try
            (with-open [out (io/output-stream tmp)]
              (.write out ^bytes bytes))
            (try
              (Files/move (.toPath tmp) (.toPath target)
                          (into-array StandardCopyOption
                                      [StandardCopyOption/ATOMIC_MOVE]))
              (catch java.nio.file.FileAlreadyExistsException _)
              (catch java.nio.file.AtomicMoveNotSupportedException _
                (try
                  (Files/move (.toPath tmp) (.toPath target)
                              (into-array StandardCopyOption []))
                  (catch java.nio.file.FileAlreadyExistsException _))))
            (finally
              (when (.exists tmp) (.delete tmp))))))
      content-id))
  (get-bytes [this content-id]
    (when-let [in (open-stream this content-id)]
      (with-open [in in]
        (.readAllBytes in))))
  (open-stream [_ content-id]
    (let [f (io/file root (str content-id))]
      (when (.exists f)
        (io/input-stream f)))))

(defn file-store
  "Create the default external CAS rooted at path."
  [path]
  (->FileContentStore (io/file path)))
