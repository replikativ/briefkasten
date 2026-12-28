(ns org.replikativ.briefkasten.sync
  "Sync engine: keeps local datahike + scriptum mirror consistent with IMAP.

   Server-authoritative: IMAP is source of truth. All reads go through local
   cache, all mutations go through IMAP first."
  (:require [org.replikativ.briefkasten.store :as store]
            [org.replikativ.briefkasten.imap :as imap]
            [org.replikativ.briefkasten.index :as index]
            [datahike.api :as d]
            [clojure.set :as set]
            [taoensso.trove :as trove]))

;; ============================================================================
;; Change Detection (pure function)
;; ============================================================================

(defn detect-changes
  "Compute the diff between remote and local UID sets.
   Returns {:new #{uids} :deleted #{uids} :existing #{uids}}."
  [remote-uids local-uids]
  {:new      (set/difference remote-uids local-uids)
   :deleted  (set/difference local-uids remote-uids)
   :existing (set/intersection remote-uids local-uids)})

;; ============================================================================
;; Batch Store+Index Helper
;; ============================================================================

(defn- acknowledge! [conn folder-eid uids]
  (when (seq uids)
    (d/transact conn (mapv #(vector :db/retract folder-eid :mail.folder/unindexed %) uids))))

(defn- publish-index! [conn folder-eid writer account-id folder-name messages]
  (index/index-messages! writer account-id folder-name messages)
  (index/commit! writer (str "batch " folder-name))
  (acknowledge! conn folder-eid (map :uid messages)))

(defn ingest-batch!
  "Store new parsed messages with distinct, previously unseen UIDs under one folder writer.
   Messages and their attachments are transacted together in a single
   transaction to reduce overhead."
  [conn folder-eid writer account-id folder-name messages]
  (let [valid (vec (remove :error messages))
        errors (count (filter :error messages))]
    (when (seq valid)
      (store/store-messages-with-attachments!
       conn folder-eid valid
       (mapv #(vector :db/add folder-eid :mail.folder/unindexed (:uid %)) valid))
      (publish-index! conn folder-eid writer account-id folder-name valid))
    {:stored (count valid) :errors errors}))

;; ============================================================================
;; Apply Changes (side-effecting)
;; ============================================================================

(defn- fetch-batch!
  [imap-store folder-name batch data-path content-store]
  (let [expected (set batch)
        messages (imap/fetch-messages imap-store folder-name expected
                                      :data-path data-path :content-store content-store)]
    (when-not (and (= (count expected) (count messages))
                   (= expected (set (map :uid messages)))
                   (not-any? :error messages))
      (throw (ex-info "Incomplete message fetch" {:folder folder-name})))
    messages))

(defn- apply-new-messages!
  "Fetch and store new messages by UID, in batches.
   Fetches and stores one batch at a time to bound memory usage."
  [imap-store conn folder-eid writer account-id folder-name new-uids data-path content-store]
  (when (seq new-uids)
    (let [total (count new-uids)
          batch-size 50
          uid-batches (partition-all batch-size (sort new-uids))]
      (trove/log! {:level :info, :id ::fetch-new
                   :data {:folder folder-name, :count total}
                   :msg (format "[%s] %d new messages to fetch by UID" folder-name total)})
      (loop [remaining uid-batches
             total-stored 0
             total-errors 0]
        (if-let [uid-batch (first remaining)]
          (let [messages (fetch-batch! imap-store folder-name uid-batch data-path content-store)
                {:keys [stored errors]} (ingest-batch!
                                         conn folder-eid writer
                                         account-id folder-name messages)
                done (+ total-stored stored)
                errs (+ total-errors errors)]
            (trove/log! {:level :info, :id ::store-progress
                         :data {:folder folder-name, :done done, :total total}
                         :msg (format "[%s] stored %d/%d (%.0f%%)"
                                      folder-name done total
                                      (* 100.0 (/ done (max 1 total))))})
            (recur (rest remaining) done errs))
          {:fetched total :stored total-stored :errors total-errors})))))

(defn- apply-deletions!
  "Remove locally-cached messages that were deleted on the server."
  [conn folder-eid writer account-id folder-name deleted-uids]
  (when (seq deleted-uids)
    ;; Keep the metadata as a retry record until the deletion is durable.
    (index/delete-messages! writer account-id folder-name deleted-uids)
    (index/commit! writer (str "delete " folder-name))
    (acknowledge! conn folder-eid
                  (set/intersection deleted-uids (set (:mail.folder/unindexed (d/entity @conn folder-eid)))))
    {:retracted (or (store/retract-messages! conn folder-eid deleted-uids) 0)}))

(defn- apply-flag-updates!
  "Sync flag changes from server to local cache."
  [imap-store conn folder-eid folder-name existing-uids]
  (when (seq existing-uids)
    (let [db (d/db conn)
          local-flags (store/get-local-flags db folder-eid)
          remote-flags (imap/fetch-flags imap-store folder-name existing-uids)
          _ (when-not (= existing-uids (set (keys remote-flags)))
              (throw (ex-info "Incomplete flag fetch" {:folder folder-name})))
          changed (into {}
                        (filter (fn [[uid rf]]
                                  (not= rf (get local-flags uid))))
                        remote-flags)]
      (when (seq changed)
        (store/update-flags! conn folder-eid changed))
      {:flags-updated (count changed)})))

;; ============================================================================
;; Sync Operations
;; ============================================================================

(defn initial-sync!
  "Single-pass sync for empty local state: iterate all messages once,
   parse and store in batches. No separate UID fetch needed.
   Downloads full MIME content, saves .eml + attachments to disk.
   Streams batches directly to datahike+scriptum for visible progress."
  [imap-store conn folder-eid writer account-id folder-name data-path content-store]
  (trove/log! {:level :info, :id ::initial-sync
               :data {:folder folder-name}
               :msg (format "[%s] initial sync (full MIME, streaming)..." folder-name)})
  (let [total-stored (atom 0)
        total-errors (atom 0)
        last-uid (volatile! 0)
        batch-fn (fn [parsed-batch]
                   (doseq [{:keys [uid error]} parsed-batch]
                     (when-not (and (nil? error) (pos-int? uid) (< @last-uid uid))
                       (throw (ex-info "Incomplete or unordered message batch" {:folder folder-name})))
                     (vreset! last-uid uid))
                   (let [{:keys [stored errors]} (ingest-batch!
                                                  conn folder-eid writer
                                                  account-id folder-name
                                                  (vec parsed-batch))]
                     (swap! total-stored + stored)
                     (swap! total-errors + errors)
                     (trove/log! {:level :info, :id ::batch-progress
                                  :data {:folder folder-name, :total-stored @total-stored
                                         :batch-stored stored, :batch-errors errors}
                                  :msg (format "[%s] stored %d (batch: %d stored, %d errors)"
                                               folder-name @total-stored stored errors)})))
        fetched (imap/fetch-all-messages imap-store folder-name
                                         :data-path data-path
                                         :content-store content-store
                                         :batch-fn batch-fn)]
    {:type    :initial
     :stored  @total-stored
     :errors  @total-errors
     :fetched fetched}))

(defn full-resync!
  "Full resync: retract all local, re-fetch everything in single pass.
   Called when UIDVALIDITY changes."
  [imap-store conn folder-eid writer account-id folder-name data-path content-store]
  (index/delete-folder! writer account-id folder-name)
  (index/commit! writer (str "reset " folder-name))
  (acknowledge! conn folder-eid (:mail.folder/unindexed (d/entity @conn folder-eid)))
  (let [retracted (store/retract-folder-messages! conn folder-eid)]
    (let [result (initial-sync! imap-store conn folder-eid writer
                                account-id folder-name data-path content-store)]
      (assoc result
             :type :full-resync
             :retracted (or retracted 0)))))

(defn incremental-sync!
  "Incremental sync: two-pass — fetch UIDs to diff, then only fetch changes."
  [imap-store conn folder-eid writer account-id folder-name data-path content-store]
  (let [db (d/db conn)
        local-uids (store/get-local-uids db folder-eid)]
    ;; If local is empty, use single-pass initial sync instead
    (if (empty? local-uids)
      (initial-sync! imap-store conn folder-eid writer account-id folder-name
                     data-path content-store)
      (let [remote-uids (imap/fetch-uids imap-store folder-name)
            _ (when-not (and (set? remote-uids) (every? pos-int? remote-uids)
                             (= (count remote-uids) (:message-count (imap/fetch-folder-state imap-store folder-name))))
                (throw (ex-info "Incomplete UID listing" {:folder folder-name})))
            {:keys [new deleted existing]} (detect-changes remote-uids local-uids)
            _ (trove/log! {:level :info, :id ::incremental-diff
                           :data {:folder folder-name, :new (count new)
                                  :deleted (count deleted), :existing (count existing)}
                           :msg (format "[%s] diff: %d new, %d deleted, %d existing"
                                        folder-name (count new) (count deleted) (count existing))})
            ;; IMAP UIDs are immutable within one UIDVALIDITY. Retry only the
            ;; index write, since the message and its attachments already exist.
            pending (set/intersection existing (set (:mail.folder/unindexed (d/entity db folder-eid))))
            _ (doseq [batch (partition-all 50 pending)]
                (let [messages (fetch-batch! imap-store folder-name batch data-path content-store)]
                  (publish-index! conn folder-eid writer account-id folder-name messages)))
            new-result (apply-new-messages! imap-store conn folder-eid writer
                                            account-id folder-name new data-path content-store)
            del-result (apply-deletions! conn folder-eid writer
                                         account-id folder-name deleted)
            flag-result (apply-flag-updates! imap-store conn folder-eid
                                             folder-name existing)]
        {:type          :incremental
         :new           (or (:stored new-result) 0)
         :deleted       (or (:retracted del-result) 0)
         :flags-updated (or (:flags-updated flag-result) 0)
         :fetch-errors  (or (:errors new-result) 0)}))))

(defn sync-folder!
  "Sync one folder under a single writer. A last-sync timestamp certifies a
   completed sync. Withdraw it before changing either store, including on reset."
  [imap-store conn writer account-id folder-name data-path & [content-store]]
  (let [folder-eid (store/get-or-create-folder! conn account-id folder-name)
        local (store/get-folder-sync-state @conn account-id folder-name)
        {:keys [uidvalidity message-count] :as remote} (imap/fetch-folder-state imap-store folder-name)
        reset? (and (:uidvalidity local) (not= (:uidvalidity local) uidvalidity))]
    (when-not (and (pos-int? uidvalidity) (nat-int? message-count))
      (throw (ex-info "Invalid folder state" {:folder folder-name})))
    (when-let [previous (:last-sync local)]
      (d/transact conn [[:db/retract folder-eid :mail.folder/last-sync previous]]))
    ;; Even a failed first batch belongs to one UID namespace. On a reset
    ;; preserve the old namespace until full-resync! has removed old data.
    (when-not (:uidvalidity local)
      (d/transact conn [[:db/add folder-eid :mail.folder/uidvalidity uidvalidity]]))
    (let [result ((if reset? full-resync! incremental-sync!)
                  imap-store conn folder-eid writer account-id folder-name data-path content-store)]
      (index/commit! writer (str "sync " folder-name))
      (when-not (and (= remote (imap/fetch-folder-state imap-store folder-name))
                     (empty? (:mail.folder/unindexed (d/entity @conn folder-eid)))
                     (= message-count (store/message-count @conn folder-eid)))
        (throw (ex-info "Folder changed during sync. Retry." {:folder folder-name})))
      (store/update-folder-sync-state! conn folder-eid remote)
      (assoc result :folder folder-name))))

(defn sync-account!
  "Sync all folders (or specific folders) for an account.
   Returns a map of folder-name → sync result."
  [imap-store conn writer account-id & {:keys [folders data-path content-store]}]
  (let [folder-names (or folders (imap/list-folders imap-store))]
    (into {}
          (map (fn [fname]
                 (try
                   [fname (sync-folder! imap-store conn writer account-id fname
                                        data-path content-store)]
                   (catch Exception e
                     [fname {:type :error :error (.getMessage e)}]))))
          folder-names)))
