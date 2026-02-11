(** Kafka-compatible TCP server for Lattice.

    Listens on a configurable port (default 9092), speaks Kafka wire protocol.
    Routes Produce/Fetch through offset tracker to the sharded store.
    Single-threaded with Unix.select for I/O multiplexing.

    Supported APIs:
    - ApiVersions (v0)  — version negotiation
    - Metadata (v1)     — broker + topic/partition discovery
    - Produce (v3)      — write record batches
    - Fetch (v4)        — read record batches
    - ListOffsets (v1)  — find start/end offsets
    - InitProducerId (v0) — dummy response (no idempotency)
*)

open Kafka_types
module WAL = Wal_store.WALShardStore

(* --- Connection state --- *)

type connection = {
  fd: Unix.file_descr;
  addr: Unix.sockaddr;
  mutable recv_buf: bytes;
  mutable recv_pos: int;
}

(* --- Server state --- *)

type t = {
  config: Kafka_topic_config.t;
  shard_mgr: Wal_store.WALShardManager.t;
  offset_tracker: Kafka_offset_tracker.t;
  hlc_clock: Hlc.clock;
  listener: Unix.file_descr;
  mutable connections: connection list;
  mutable running: bool;
}

let recv_buf_size = 1024 * 1024  (* 1 MB receive buffer per connection *)

let create_connection fd addr = {
  fd;
  addr;
  recv_buf = Bytes.create recv_buf_size;
  recv_pos = 0;
}

(* --- Supported API versions --- *)

let supported_api_versions = [
  { av_api_key = api_key_produce;          av_min_version = 3; av_max_version = 3 };
  { av_api_key = api_key_fetch;            av_min_version = 4; av_max_version = 4 };
  { av_api_key = api_key_list_offsets;     av_min_version = 1; av_max_version = 1 };
  { av_api_key = api_key_metadata;         av_min_version = 1; av_max_version = 1 };
  { av_api_key = api_key_api_versions;     av_min_version = 0; av_max_version = 3 };
  { av_api_key = api_key_init_producer_id; av_min_version = 0; av_max_version = 0 };
]

(* --- Request handlers --- *)

let handle_api_versions _t _req =
  ApiVersionsResp {
    av_error_code = 0;
    av_api_versions = supported_api_versions;
  }

let handle_metadata t (req : metadata_request) =
  let brokers = [
    { bm_node_id = Int32.of_int t.config.node_id;
      bm_host = t.config.host;
      bm_port = Int32.of_int t.config.port;
      bm_rack = None }
  ] in
  let topics =
    match req.md_topics with
    | None ->
      (* All topics *)
      List.map (fun (ti : Kafka_topic_config.topic_info) -> {
        tm_error_code = 0;
        tm_topic = ti.topic_name;
        tm_is_internal = false;
        tm_partitions = List.map (fun (pi : Kafka_topic_config.partition_info) -> {
          pm_error_code = 0;
          pm_partition_id = Int32.of_int pi.partition_id;
          pm_leader = Int32.of_int t.config.node_id;
          pm_replicas = [Int32.of_int t.config.node_id];
          pm_isr = [Int32.of_int t.config.node_id];
        }) ti.partitions
      }) t.config.topics
    | Some topic_names ->
      List.map (fun name ->
        match Kafka_topic_config.find_topic t.config name with
        | Some ti -> {
            tm_error_code = 0;
            tm_topic = ti.topic_name;
            tm_is_internal = false;
            tm_partitions = List.map (fun (pi : Kafka_topic_config.partition_info) -> {
              pm_error_code = 0;
              pm_partition_id = Int32.of_int pi.partition_id;
              pm_leader = Int32.of_int t.config.node_id;
              pm_replicas = [Int32.of_int t.config.node_id];
              pm_isr = [Int32.of_int t.config.node_id];
            }) ti.partitions
          }
        | None -> {
            tm_error_code = 3;  (* UNKNOWN_TOPIC_OR_PARTITION *)
            tm_topic = name;
            tm_is_internal = false;
            tm_partitions = [];
          }
      ) topic_names
  in
  MetadataResp {
    md_brokers = brokers;
    md_controller_id = Int32.of_int t.config.node_id;
    md_topics = topics;
  }

let handle_produce t (req : produce_request) =
  let responses = List.map (fun (td : produce_topic_data) ->
    let partition_responses = List.map (fun (pd : produce_partition_data) ->
      let stream_id = Kafka_topic_config.stream_id_for_partition
        td.ptd_topic (Int32.to_int pd.ppd_partition) in
      let batch_bytes = pd.ppd_record_batch in
      let batch_len = Bytes.length batch_bytes in
      if batch_len < 61 then
        { ppr_partition = pd.ppd_partition;
          ppr_error_code = 87;  (* INVALID_RECORD *)
          ppr_base_offset = -1L;
          ppr_log_append_time = -1L }
      else begin
        try
          let batch = Kafka_record_batch.decode batch_bytes ~off:0 ~len:batch_len in
          (* Build event list for batch append *)
          let payloads = List.map (fun (record : Kafka_record_batch.record) ->
            match record.value with
            | Some v -> v
            | None -> Bytes.empty
          ) batch.records in
          let events = List.map (fun payload -> ("kafka", payload)) payloads in
          (* Append entire batch in a single WAL write *)
          let store = Wal_store.WALShardManager.get_store_for_actor
            t.shard_mgr stream_id in
          let hlcs = WAL.append_batch_hlcs store
            ~stream_id ~events () in
          if hlcs = [] then failwith "append failed";
          (* Register offsets + cache payloads for fast fetch *)
          let base_offset = Kafka_offset_tracker.assign_offsets
            t.offset_tracker ~stream_id ~count:(List.length hlcs) ~hlcs
            ~payloads () in
          let now_ms = Int64.of_float (Unix.gettimeofday () *. 1000.0) in
          { ppr_partition = pd.ppd_partition;
            ppr_error_code = 0;
            ppr_base_offset = base_offset;
            ppr_log_append_time = now_ms }
        with exn ->
          Printf.eprintf "Produce error: %s\n%!" (Printexc.to_string exn);
          { ppr_partition = pd.ppd_partition;
            ppr_error_code = 87;  (* INVALID_RECORD *)
            ppr_base_offset = -1L;
            ppr_log_append_time = -1L }
      end
    ) td.ptd_partitions in
    { ptr_topic = td.ptd_topic;
      ptr_partitions = partition_responses }
  ) req.pr_topics in
  let resp =
    if req.pr_acks = 0 then None  (* acks=0: no response *)
    else Some (ProduceResp { pr_responses = responses; pr_throttle_time_ms = 0l })
  in
  resp

let handle_fetch t (req : fetch_request) =
  let responses = List.map (fun (tr : fetch_topic_request) ->
    let partition_responses = List.map (fun (pr : fetch_partition_request) ->
      let stream_id = Kafka_topic_config.stream_id_for_partition
        tr.ftr_topic (Int32.to_int pr.fpr_partition) in
      let fetch_offset = pr.fpr_fetch_offset in
      let max_bytes = Int32.to_int pr.fpr_max_bytes in
      let log_end = Kafka_offset_tracker.log_end_offset
        t.offset_tracker ~stream_id in
      try
        (* Fast path: read directly from in-memory offset tracker *)
        let limit = max 1 (max_bytes / 256) in
        let records_data = Kafka_offset_tracker.read_range
          t.offset_tracker ~stream_id ~start_offset:fetch_offset ~limit in
        let record_batches =
          if records_data = [] then Bytes.empty
          else begin
            let first = List.hd records_data in
            let first_ts = Hlc.to_int64 first.Kafka_offset_tracker.hlc in
            let records = List.mapi (fun i (r : Kafka_offset_tracker.offset_record) ->
              let ts = Hlc.to_int64 r.hlc in
              Kafka_record_batch.{
                timestamp_delta = Int64.to_int (Int64.sub ts first_ts);
                offset_delta = i;
                key = None;
                value = Some r.payload;
                headers = [];
              }
            ) records_data in
            let last = List.nth records_data (List.length records_data - 1) in
            let last_ts = Hlc.to_int64 last.Kafka_offset_tracker.hlc in
            let batch = Kafka_record_batch.{
              base_offset = first.offset;
              partition_leader_epoch = 0l;
              attributes = 0;
              last_offset_delta = Int32.of_int (List.length records - 1);
              first_timestamp = first_ts;
              max_timestamp = last_ts;
              producer_id = -1L;
              producer_epoch = -1;
              base_sequence = -1l;
              records;
            } in
            Kafka_record_batch.encode batch
          end
        in
        { fprs_partition = pr.fpr_partition;
          fprs_error_code = 0;
          fprs_high_watermark = log_end;
          fprs_last_stable_offset = log_end;
          fprs_aborted_transactions = [];
          fprs_record_batches = record_batches }
      with exn ->
        Printf.eprintf "Fetch error: %s\n%!" (Printexc.to_string exn);
        { fprs_partition = pr.fpr_partition;
          fprs_error_code = 1;  (* OFFSET_OUT_OF_RANGE *)
          fprs_high_watermark = log_end;
          fprs_last_stable_offset = log_end;
          fprs_aborted_transactions = [];
          fprs_record_batches = Bytes.empty }
    ) tr.ftr_partitions in
    { ftrs_topic = tr.ftr_topic;
      ftrs_partitions = partition_responses }
  ) req.fr_topics in
  FetchResp {
    fr_throttle_time_ms = 0l;
    fr_responses = responses;
  }

let handle_list_offsets t (req : list_offsets_request) =
  let responses = List.map (fun (tr : list_offsets_topic_request) ->
    let partition_responses = List.map (fun (pr : list_offsets_partition_request) ->
      let stream_id = Kafka_topic_config.stream_id_for_partition
        tr.lotr_topic (Int32.to_int pr.lopr_partition) in
      let timestamp = pr.lopr_timestamp in
      let (offset, ts) =
        if timestamp = (-1L) then
          (* Latest *)
          let off = Kafka_offset_tracker.log_end_offset t.offset_tracker ~stream_id in
          (off, -1L)
        else if timestamp = (-2L) then
          (* Earliest *)
          let off = Kafka_offset_tracker.log_start_offset t.offset_tracker ~stream_id in
          (off, -2L)
        else
          match Kafka_offset_tracker.offset_for_timestamp
            t.offset_tracker ~stream_id timestamp with
          | Some off -> (off, timestamp)
          | None ->
            let off = Kafka_offset_tracker.log_end_offset t.offset_tracker ~stream_id in
            (off, -1L)
      in
      { loprs_partition = pr.lopr_partition;
        loprs_error_code = 0;
        loprs_timestamp = ts;
        loprs_offset = offset }
    ) tr.lotr_partitions in
    { lotrs_topic = tr.lotr_topic;
      lotrs_partitions = partition_responses }
  ) req.lor_topics in
  ListOffsetsResp { lor_responses = responses }

let handle_init_producer_id _t _req =
  InitProducerIdResp {
    ipirs_throttle_time_ms = 0l;
    ipirs_error_code = 0;
    ipirs_producer_id = 1L;
    ipirs_producer_epoch = 0;
  }

(* --- Request dispatch --- *)

let dispatch t header request =
  ignore header;
  match request with
  | ApiVersionsReq req -> Some (handle_api_versions t req)
  | MetadataReq req -> Some (handle_metadata t req)
  | ProduceReq req -> handle_produce t req
  | FetchReq req -> Some (handle_fetch t req)
  | ListOffsetsReq req -> Some (handle_list_offsets t req)
  | InitProducerIdReq req -> Some (handle_init_producer_id t req)

(* --- Connection I/O --- *)

let rec select_eintr read_fds write_fds except_fds timeout =
  try Unix.select read_fds write_fds except_fds timeout
  with Unix.Unix_error (Unix.EINTR, _, _) ->
    select_eintr read_fds write_fds except_fds timeout

let rec write_full fd buf off len =
  if len <= 0 then ()
  else
    match Unix.write fd buf off len with
    | n -> write_full fd buf (off + n) (len - n)
    | exception Unix.Unix_error (Unix.EINTR, _, _) ->
      write_full fd buf off len
    | exception Unix.Unix_error ((Unix.EAGAIN | Unix.EWOULDBLOCK), _, _) ->
      (* Wait for socket to become writable *)
      ignore (select_eintr [] [fd] [] 0.1);
      write_full fd buf off len

let send_response fd ~api_version correlation_id response =
  let frame = Kafka_codec.encode_framed_response ~api_version correlation_id response in
  write_full fd frame 0 (Bytes.length frame)

let process_request t conn =
  (* Try to read a complete framed message *)
  match Kafka_codec.read_framed conn.recv_buf ~off:0 ~len:conn.recv_pos with
  | None -> false  (* need more data *)
  | Some (payload, consumed) ->
    (* Shift remaining data to front of buffer *)
    let remaining = conn.recv_pos - consumed in
    if remaining > 0 then
      Bytes.blit conn.recv_buf consumed conn.recv_buf 0 remaining;
    conn.recv_pos <- remaining;
    (* Decode and dispatch *)
    let dec = Kafka_codec.Dec.of_bytes payload in
    let header = Kafka_codec.decode_request_header dec in
    (try
      let request = Kafka_codec.decode_request header dec in
      (match dispatch t header request with
       | Some response ->
         send_response conn.fd ~api_version:header.api_version
           header.correlation_id response
       | None -> () (* acks=0 produce, no response *)
      )
    with
    | Kafka_codec.Dec.Short_read ->
      Printf.eprintf "Short read for api_key=%d\n%!" header.api_key
    | Kafka_codec.Dec.Protocol_error msg ->
      Printf.eprintf "Protocol error: %s\n%!" msg
    | exn ->
      Printf.eprintf "Handler error: %s\n%!" (Printexc.to_string exn));
    true  (* processed a message *)

(* --- Server lifecycle --- *)

let create ~config ~shard_mgr ~offset_tracker ~hlc_clock ~port =
  let listener = Unix.socket Unix.PF_INET Unix.SOCK_STREAM 0 in
  Unix.setsockopt listener Unix.SO_REUSEADDR true;
  Unix.bind listener (Unix.ADDR_INET (Unix.inet_addr_any, port));
  Unix.listen listener 128;
  Unix.set_nonblock listener;
  Printf.printf "Kafka server listening on port %d\n%!" port;
  {
    config;
    shard_mgr;
    offset_tracker;
    hlc_clock;
    listener;
    connections = [];
    running = true;
  }

let accept_connections t =
  try
    let (fd, addr) = Unix.accept ~cloexec:true t.listener in
    Unix.set_nonblock fd;
    let conn = create_connection fd addr in
    t.connections <- conn :: t.connections;
    Printf.printf "New Kafka client connection\n%!"
  with Unix.Unix_error (Unix.EWOULDBLOCK, _, _) | Unix.Unix_error (Unix.EAGAIN, _, _) -> ()

let close_connection conn =
  (try Unix.close conn.fd with Unix.Unix_error _ -> ())

let run_once t =
  (* Build fd sets *)
  let read_fds = t.listener :: List.map (fun c -> c.fd) t.connections in
  let (readable, _, _) = select_eintr read_fds [] [] 0.1 in
  (* Accept new connections *)
  if List.mem t.listener readable then
    accept_connections t;
  (* Process data on existing connections *)
  let dead = ref [] in
  List.iter (fun conn ->
    if List.mem conn.fd readable then begin
      let space = Bytes.length conn.recv_buf - conn.recv_pos in
      if space > 0 then begin
        match Unix.read conn.fd conn.recv_buf conn.recv_pos space with
        | 0 ->
          (* Connection closed *)
          dead := conn :: !dead
        | n ->
          conn.recv_pos <- conn.recv_pos + n;
          (* Process as many complete messages as possible *)
          while process_request t conn do () done
        | exception Unix.Unix_error (Unix.EINTR, _, _) -> ()
        | exception Unix.Unix_error (Unix.EWOULDBLOCK, _, _) -> ()
        | exception Unix.Unix_error (Unix.EAGAIN, _, _) -> ()
        | exception Unix.Unix_error _ ->
          dead := conn :: !dead
      end
    end
  ) t.connections;
  (* Clean up dead connections *)
  List.iter close_connection !dead;
  t.connections <- List.filter (fun c -> not (List.mem c !dead)) t.connections

let run t =
  while t.running do
    run_once t
  done;
  (* Cleanup *)
  List.iter close_connection t.connections;
  Unix.close t.listener

let stop t = t.running <- false
