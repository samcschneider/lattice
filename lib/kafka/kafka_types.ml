(** Kafka wire protocol types for 6 pre-flexible APIs.

    All versions chosen to be pre-flexible (no tagged fields / compact encoding):
    - ApiVersions      (key=18, v0)
    - Metadata         (key=3,  v1)
    - Produce          (key=0,  v3)
    - Fetch            (key=1,  v4)
    - ListOffsets      (key=2,  v1)
    - InitProducerId   (key=22, v0)
*)

(* --- Request header (pre-flexible, shared by all requests) --- *)

type request_header = {
  api_key: int;           (* int16 *)
  api_version: int;       (* int16 *)
  correlation_id: int32;
  client_id: string option; (* nullable string *)
}

(* --- ApiVersions (key=18, v0) --- *)

type api_versions_request = unit

type api_version_range = {
  av_api_key: int;        (* int16 *)
  av_min_version: int;    (* int16 *)
  av_max_version: int;    (* int16 *)
}

type api_versions_response = {
  av_error_code: int;     (* int16 *)
  av_api_versions: api_version_range list;
}

(* --- Metadata (key=3, v1) --- *)

type metadata_request = {
  md_topics: string list option;  (* nullable array of topic names *)
}

type partition_metadata = {
  pm_error_code: int;     (* int16 *)
  pm_partition_id: int32;
  pm_leader: int32;       (* node_id of leader broker *)
  pm_replicas: int32 list;
  pm_isr: int32 list;
}

type topic_metadata = {
  tm_error_code: int;     (* int16 *)
  tm_topic: string;
  tm_is_internal: bool;
  tm_partitions: partition_metadata list;
}

type broker_metadata = {
  bm_node_id: int32;
  bm_host: string;
  bm_port: int32;
  bm_rack: string option;  (* nullable string, v1+ *)
}

type metadata_response = {
  md_brokers: broker_metadata list;
  md_controller_id: int32;  (* v1+ *)
  md_topics: topic_metadata list;
}

(* --- Produce (key=0, v3) --- *)

type produce_partition_data = {
  ppd_partition: int32;
  ppd_batch_buf: bytes;  (* buffer containing raw RecordBatch — may be shared *)
  ppd_batch_off: int;    (* offset into ppd_batch_buf *)
  ppd_batch_len: int;    (* length of RecordBatch *)
}

type produce_topic_data = {
  ptd_topic: string;
  ptd_partitions: produce_partition_data list;
}

type produce_request = {
  pr_transactional_id: string option; (* nullable string, v3+ *)
  pr_acks: int;            (* int16: -1=all, 0=none, 1=leader *)
  pr_timeout_ms: int32;
  pr_topics: produce_topic_data list;
}

type produce_partition_response = {
  ppr_partition: int32;
  ppr_error_code: int;     (* int16 *)
  ppr_base_offset: int64;
  ppr_log_append_time: int64;  (* v2+ *)
}

type produce_topic_response = {
  ptr_topic: string;
  ptr_partitions: produce_partition_response list;
}

type produce_response = {
  pr_responses: produce_topic_response list;
  pr_throttle_time_ms: int32;  (* v1+ *)
}

(* --- Fetch (key=1, v4) --- *)

type fetch_partition_request = {
  fpr_partition: int32;
  fpr_fetch_offset: int64;
  fpr_max_bytes: int32;
}

type fetch_topic_request = {
  ftr_topic: string;
  ftr_partitions: fetch_partition_request list;
}

type fetch_request = {
  fr_replica_id: int32;    (* -1 for consumers *)
  fr_max_wait_ms: int32;
  fr_min_bytes: int32;
  fr_max_bytes: int32;     (* v3+ *)
  fr_isolation_level: int; (* int8, v4+ *)
  fr_topics: fetch_topic_request list;
}

type fetch_abort_txn = {
  fat_producer_id: int64;
  fat_first_offset: int64;
}

type fetch_partition_response = {
  fprs_partition: int32;
  fprs_error_code: int;    (* int16 *)
  fprs_high_watermark: int64;
  fprs_last_stable_offset: int64;  (* v4+ *)
  fprs_aborted_transactions: fetch_abort_txn list;  (* v4+ *)
  fprs_record_batches: bytes;  (* raw bytes, may contain multiple RecordBatches *)
}

type fetch_topic_response = {
  ftrs_topic: string;
  ftrs_partitions: fetch_partition_response list;
}

type fetch_response = {
  fr_throttle_time_ms: int32;  (* v1+ *)
  fr_responses: fetch_topic_response list;
}

(* --- ListOffsets (key=2, v1) --- *)

type list_offsets_partition_request = {
  lopr_partition: int32;
  lopr_timestamp: int64;   (* -1 = latest, -2 = earliest *)
}

type list_offsets_topic_request = {
  lotr_topic: string;
  lotr_partitions: list_offsets_partition_request list;
}

type list_offsets_request = {
  lor_replica_id: int32;   (* -1 for consumers *)
  lor_topics: list_offsets_topic_request list;
}

type list_offsets_partition_response = {
  loprs_partition: int32;
  loprs_error_code: int;   (* int16 *)
  loprs_timestamp: int64;
  loprs_offset: int64;
}

type list_offsets_topic_response = {
  lotrs_topic: string;
  lotrs_partitions: list_offsets_partition_response list;
}

type list_offsets_response = {
  lor_responses: list_offsets_topic_response list;
}

(* --- InitProducerId (key=22, v0) --- *)

type init_producer_id_request = {
  ipir_transactional_id: string option; (* nullable string *)
  ipir_transaction_timeout_ms: int32;
}

type init_producer_id_response = {
  ipirs_throttle_time_ms: int32;
  ipirs_error_code: int;   (* int16 *)
  ipirs_producer_id: int64;
  ipirs_producer_epoch: int; (* int16 *)
}

(* --- Unified request/response types --- *)

type request =
  | ApiVersionsReq of api_versions_request
  | MetadataReq of metadata_request
  | ProduceReq of produce_request
  | FetchReq of fetch_request
  | ListOffsetsReq of list_offsets_request
  | InitProducerIdReq of init_producer_id_request

type response =
  | ApiVersionsResp of api_versions_response
  | MetadataResp of metadata_response
  | ProduceResp of produce_response
  | FetchResp of fetch_response
  | ListOffsetsResp of list_offsets_response
  | InitProducerIdResp of init_producer_id_response

(* API key constants *)
let api_key_produce = 0
let api_key_fetch = 1
let api_key_list_offsets = 2
let api_key_metadata = 3
let api_key_api_versions = 18
let api_key_init_producer_id = 22
