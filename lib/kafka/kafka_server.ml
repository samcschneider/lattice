(** Kafka-compatible TCP server for Lattice — zero-copy mmap design.

    Stores raw RecordBatch blobs in mmap'd segment files (OS page cache).
    On produce: patch baseOffset in the raw bytes, memcpy into mmap'd segment.
    On fetch: blit directly from mmap'd region — zero-copy from page cache.

    Uses io_uring for high-performance async I/O.

    Supported APIs:
    - ApiVersions (v0-v3) — version negotiation
    - Metadata (v1)       — broker + topic/partition discovery
    - Produce (v3)        — write record batches (zero-copy)
    - Fetch (v4)          — read record batches (zero-copy)
    - ListOffsets (v1)    — find start/end offsets
    - InitProducerId (v0) — dummy response (no idempotency)
*)

open Kafka_types

external malloc_trim : unit -> unit = "lattice_malloc_trim"

(* --- io_uring configuration --- *)

let recv_buf_size = 2 * 1024 * 1024    (* 2 MB receive buffer per client *)
let write_buf_size = 16 * 1024 * 1024  (* 16 MB write buffer *)
let max_clients = 16
let ring_depth = 4096

(* --- Client state --- *)

type client = {
  fd: Unix.file_descr;
  read_cs: Cstruct.t;           (* io_uring read target *)
  write_cs: Cstruct.t;          (* io_uring write source *)
  recv_buf: bytes;               (* Kafka codec parsing buffer *)
  mutable recv_pos: int;
  mutable write_total: int;      (* total bytes to write *)
  mutable write_done: int;       (* bytes written so far *)
  buf_idx: int;                  (* pool index for recycling *)
  mutable parked: bool;          (* true when waiting for HW acks *)
}

type op_data =
  | Accept
  | Read of client
  | Write of client

type hw_target = {
  stream_id: string;
  required_offset: int64;      (* HW must reach this *)
}

type pending_produce = {
  client: client;
  response_bytes: bytes;       (* pre-encoded framed response *)
  response_len: int;
  timeout_response_bytes: bytes;  (* pre-encoded timeout response *)
  timeout_response_len: int;
  targets: hw_target list;     (* ALL must be satisfied *)
  deadline: float;
}

type produce_result =
  | ProduceImmediate of response option
  | ProduceDeferred of {
      response_bytes: bytes;
      response_len: int;
      timeout_response_bytes: bytes;
      timeout_response_len: int;
      targets: hw_target list;
      deadline: float;
    }

(* --- Server state --- *)

type t = {
  config: Kafka_topic_config.t;
  offset_tracker: Kafka_offset_tracker.t;
  data_dir: string;
  port: int;
  running: bool Atomic.t;
  segment_mgrs: (string, Kafka_segment.t) Hashtbl.t;  (* stream_id → segment manager *)
  segment_lock: Mutex.t;                               (* protects segment_mgrs *)
  key_indexer: Kafka_key_indexer.t option;
  cluster_state: Kafka_cluster_state.t option;         (* None = standalone mode *)
  high_watermarks: (string, int64) Hashtbl.t;          (* stream_id → HW offset *)
  hw_lock: Mutex.t;                                    (* protects high_watermarks *)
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

(* --- Helper: get or create segment manager --- *)

let get_segment_mgr t stream_id =
  Mutex.lock t.segment_lock;
  Fun.protect ~finally:(fun () -> Mutex.unlock t.segment_lock) (fun () ->
    match Hashtbl.find_opt t.segment_mgrs stream_id with
    | Some s -> s
    | None ->
      let s = Kafka_segment.create ~data_dir:t.data_dir ~stream_id () in
      Hashtbl.replace t.segment_mgrs stream_id s; s
  )

(* --- Request handlers --- *)

let handle_api_versions _t _req =
  ApiVersionsResp {
    av_error_code = 0;
    av_api_versions = supported_api_versions;
  }

let partition_metadata_standalone t (pi : Kafka_topic_config.partition_info) = {
  pm_error_code = 0;
  pm_partition_id = Int32.of_int pi.partition_id;
  pm_leader = Int32.of_int t.config.node_id;
  pm_replicas = [Int32.of_int t.config.node_id];
  pm_isr = [Int32.of_int t.config.node_id];
}

let partition_metadata_cluster cs (pi : Kafka_topic_config.partition_info) topic_name =
  let stream_id = Kafka_topic_config.stream_id_for_partition
    topic_name pi.partition_id in
  match Kafka_cluster_state.get_assignment cs ~stream_id with
  | Some a -> {
      pm_error_code = 0;
      pm_partition_id = Int32.of_int pi.partition_id;
      pm_leader = Int32.of_int a.leader_node_id;
      pm_replicas = List.map Int32.of_int a.replica_node_ids;
      pm_isr = List.map Int32.of_int a.isr_node_ids;
    }
  | None -> {
      pm_error_code = 5;  (* LEADER_NOT_AVAILABLE *)
      pm_partition_id = Int32.of_int pi.partition_id;
      pm_leader = -1l;
      pm_replicas = [];
      pm_isr = [];
    }

let handle_metadata t (req : metadata_request) =
  let (brokers, controller_id) = match t.cluster_state with
  | None ->
      ([{ bm_node_id = Int32.of_int t.config.node_id;
          bm_host = t.config.host;
          bm_port = Int32.of_int t.config.port;
          bm_rack = None }],
       Int32.of_int t.config.node_id)
  | Some cs ->
      let broker_list = Kafka_cluster_state.get_brokers cs in
      let bms = List.map (fun (b : Kafka_cluster_state.broker_info) -> {
        bm_node_id = Int32.of_int b.node_id;
        bm_host = b.host;
        bm_port = Int32.of_int b.kafka_port;
        bm_rack = None;
      }) broker_list in
      let ctrl = Int32.of_int (Kafka_cluster_state.get_controller_id cs) in
      (bms, ctrl)
  in
  let make_partition_meta ti pi = match t.cluster_state with
    | None -> partition_metadata_standalone t pi
    | Some cs -> partition_metadata_cluster cs pi ti.Kafka_topic_config.topic_name
  in
  let topics =
    match req.md_topics with
    | None ->
      List.map (fun (ti : Kafka_topic_config.topic_info) -> {
        tm_error_code = 0;
        tm_topic = ti.topic_name;
        tm_is_internal = false;
        tm_partitions = List.map (make_partition_meta ti) ti.partitions
      }) t.config.topics
    | Some topic_names ->
      List.map (fun name ->
        match Kafka_topic_config.find_topic t.config name with
        | Some ti -> {
            tm_error_code = 0;
            tm_topic = ti.topic_name;
            tm_is_internal = false;
            tm_partitions = List.map (make_partition_meta ti) ti.partitions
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
    md_controller_id = controller_id;
    md_topics = topics;
  }

(** Zero-copy produce: read record_count from header, assign base_offset,
    patch baseOffset bytes [0-7] (before CRC at [17-20], so CRC stays valid),
    memcpy into mmap'd segment. No RecordBatch decode. *)
let is_leader_for t ~stream_id =
  match t.cluster_state with
  | None -> true  (* standalone: always leader *)
  | Some cs -> Kafka_cluster_state.is_leader cs ~stream_id

let handle_produce t ~correlation_id ~api_version (req : produce_request) =
  let targets = ref [] in
  let responses = List.map (fun (td : produce_topic_data) ->
    let partition_responses = List.map (fun (pd : produce_partition_data) ->
      let stream_id = Kafka_topic_config.stream_id_for_partition
        td.ptd_topic (Int32.to_int pd.ppd_partition) in
      (* Leadership check in cluster mode *)
      if not (is_leader_for t ~stream_id) then
        { ppr_partition = pd.ppd_partition;
          ppr_error_code = 6;  (* NOT_LEADER_OR_FOLLOWER *)
          ppr_base_offset = -1L;
          ppr_log_append_time = -1L }
      else
      let batch_buf = pd.ppd_batch_buf in
      let batch_off = pd.ppd_batch_off in
      let batch_len = pd.ppd_batch_len in
      if batch_len < 61 then
        { ppr_partition = pd.ppd_partition;
          ppr_error_code = 87;  (* INVALID_RECORD *)
          ppr_base_offset = -1L;
          ppr_log_append_time = -1L }
      else begin
        try
          (* Read record count from header — no full decode *)
          let record_count = Kafka_record_batch.record_count_raw
            batch_buf ~off:batch_off ~len:batch_len in
          (* Assign sequential offsets (just a counter) *)
          let base_offset = Kafka_offset_tracker.assign_offsets
            t.offset_tracker ~stream_id ~count:record_count in
          (* Append to mmap'd segment (patches baseOffset internally) *)
          let seg_mgr = get_segment_mgr t stream_id in
          Kafka_segment.append_batch seg_mgr batch_buf
            ~off:batch_off ~len:batch_len ~base_offset ~record_count;
          let log_end = Int64.add base_offset (Int64.of_int record_count) in
          if req.pr_acks = -1 && t.cluster_state <> None then
            targets := { stream_id; required_offset = log_end } :: !targets;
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
  if req.pr_acks = 0 then ProduceImmediate None
  else if req.pr_acks = -1 && t.cluster_state <> None && !targets <> [] then begin
    (* acks=-1 with cluster: defer until all ISR replicas ack *)
    let success_resp = ProduceResp { pr_responses = responses; pr_throttle_time_ms = 0l } in
    let response_bytes = Kafka_codec.encode_framed_response
      ~api_version correlation_id success_resp in
    let response_len = Bytes.length response_bytes in
    (* Build timeout response: error_code=7 for partitions that had targets *)
    let target_stream_ids = List.map (fun (tgt : hw_target) -> tgt.stream_id) !targets in
    let timeout_responses = List.map (fun (tr : produce_topic_response) ->
      { ptr_topic = tr.ptr_topic;
        ptr_partitions = List.map (fun (pr : produce_partition_response) ->
          let sid = Kafka_topic_config.stream_id_for_partition
            tr.ptr_topic (Int32.to_int pr.ppr_partition) in
          if List.mem sid target_stream_ids && pr.ppr_error_code = 0 then
            { pr with ppr_error_code = 7 }  (* REQUEST_TIMED_OUT *)
          else pr
        ) tr.ptr_partitions }
    ) responses in
    let timeout_resp = ProduceResp { pr_responses = timeout_responses; pr_throttle_time_ms = 0l } in
    let timeout_response_bytes = Kafka_codec.encode_framed_response
      ~api_version correlation_id timeout_resp in
    let timeout_response_len = Bytes.length timeout_response_bytes in
    let deadline = Unix.gettimeofday () +. (Int32.to_float req.pr_timeout_ms /. 1000.0) in
    ProduceDeferred {
      response_bytes; response_len;
      timeout_response_bytes; timeout_response_len;
      targets = !targets; deadline }
  end else
    ProduceImmediate (Some (ProduceResp { pr_responses = responses; pr_throttle_time_ms = 0l }))

(** Encode a fetch response directly into the write Cstruct.
    Writes batch data straight from ring entries — no intermediate allocation.
    Returns total bytes written. *)
let encode_fetch_response_direct t (req : fetch_request) correlation_id cs cs_off cs_len =
  let p = ref (cs_off + 4) in  (* skip 4-byte size prefix *)
  let limit = cs_off + cs_len in
  ignore req.fr_max_bytes;  (* franz-go tolerates oversized responses *)
  let put_i16 v =
    Cstruct.BE.set_uint16 cs !p v; p := !p + 2 in
  let put_i32 v =
    Cstruct.BE.set_uint32 cs !p v; p := !p + 4 in
  let put_i64 v =
    Cstruct.BE.set_uint64 cs !p v; p := !p + 8 in
  let put_string s =
    let len = String.length s in
    put_i16 len;
    Cstruct.blit_from_string s 0 cs !p len; p := !p + len in
  (* Response header: correlation_id *)
  put_i32 correlation_id;
  (* Throttle time *)
  put_i32 0l;
  (* Topics array *)
  put_i32 (Int32.of_int (List.length req.fr_topics));
  List.iter (fun (tr : fetch_topic_request) ->
    put_string tr.ftr_topic;
    put_i32 (Int32.of_int (List.length tr.ftr_partitions));
    List.iter (fun (pr : fetch_partition_request) ->
      let stream_id = Kafka_topic_config.stream_id_for_partition
        tr.ftr_topic (Int32.to_int pr.fpr_partition) in
      let fetch_offset = pr.fpr_fetch_offset in
      let part_max = Int32.to_int pr.fpr_max_bytes in
      let log_end = Kafka_offset_tracker.log_end_offset
        t.offset_tracker ~stream_id in
      let hw =
        Mutex.lock t.hw_lock;
        let v = match Hashtbl.find_opt t.high_watermarks stream_id with
          | Some hw -> hw
          | None -> log_end  (* standalone: HW = log end *)
        in
        Mutex.unlock t.hw_lock; v
      in
      let error_code = if not (is_leader_for t ~stream_id) then 6 else 0 in
      (* Partition header *)
      put_i32 pr.fpr_partition;       (* partition_id *)
      put_i16 error_code;             (* error_code *)
      put_i64 hw;                     (* high_watermark *)
      put_i64 hw;                     (* last_stable_offset *)
      put_i32 0l;                      (* aborted_transactions count = 0 *)
      (* Record batches: write size placeholder, then blit from mmap'd segments *)
      let size_pos = !p in
      put_i32 0l;  (* placeholder *)
      (* Respect per-partition limit and buffer space *)
      let data_max = min part_max (limit - !p) in
      let data_written =
        if fetch_offset >= log_end || data_max <= 0 then 0
        else
          let seg_mgr = get_segment_mgr t stream_id in
          Kafka_segment.read_batches seg_mgr ~start_offset:fetch_offset
            ~max_bytes:data_max cs !p
      in
      Cstruct.BE.set_uint32 cs size_pos (Int32.of_int data_written);
      p := !p + data_written;
    ) tr.ftr_partitions
  ) req.fr_topics;
  let total = !p - cs_off in
  (* Write size prefix *)
  Cstruct.BE.set_uint32 cs cs_off (Int32.of_int (total - 4));
  total

let handle_list_offsets t (req : list_offsets_request) =
  let responses = List.map (fun (tr : list_offsets_topic_request) ->
    let partition_responses = List.map (fun (pr : list_offsets_partition_request) ->
      let stream_id = Kafka_topic_config.stream_id_for_partition
        tr.lotr_topic (Int32.to_int pr.lopr_partition) in
      let timestamp = pr.lopr_timestamp in
      let (offset, ts) =
        if timestamp = (-1L) then
          let off = Kafka_offset_tracker.log_end_offset t.offset_tracker ~stream_id in
          (off, -1L)
        else if timestamp = (-2L) then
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
  | ProduceReq _ -> assert false  (* handled in process_messages *)
  | FetchReq _ -> Some (FetchResp { fr_throttle_time_ms = 0l; fr_responses = [] })
  | ListOffsetsReq req -> Some (handle_list_offsets t req)
  | InitProducerIdReq req -> Some (handle_init_producer_id t req)

(* --- io_uring event loop (per-domain) --- *)

let create ~config ~offset_tracker ~data_dir ?(enable_key_index=false)
    ?cluster_state ~port () =
  let segment_mgrs = Hashtbl.create 16 in
  let key_indexer =
    if enable_key_index then begin
      Printf.printf "Key indexer enabled — RocksDB at %s/key-index\n%!" data_dir;
      Some (Kafka_key_indexer.create ~data_dir)
    end else
      None
  in
  {
    config;
    offset_tracker;
    data_dir;
    port;
    running = Atomic.make true;
    segment_mgrs;
    segment_lock = Mutex.create ();
    key_indexer;
    cluster_state;
    high_watermarks = Hashtbl.create 64;
    hw_lock = Mutex.create ();
  }

(* Update high watermark for a partition — called after replication acks *)
let update_high_watermark t ~stream_id ~offset =
  Mutex.lock t.hw_lock;
  Fun.protect ~finally:(fun () -> Mutex.unlock t.hw_lock) (fun () ->
    let current = match Hashtbl.find_opt t.high_watermarks stream_id with
      | Some v -> v
      | None -> 0L
    in
    if offset > current then
      Hashtbl.replace t.high_watermarks stream_id offset
  )

let start_key_indexer t =
  match t.key_indexer with
  | Some idx ->
    Kafka_key_indexer.start idx (fun () ->
      Mutex.lock t.segment_lock;
      Fun.protect ~finally:(fun () -> Mutex.unlock t.segment_lock) (fun () ->
        Hashtbl.fold (fun stream_id mgr acc -> (stream_id, mgr) :: acc)
          t.segment_mgrs []))
  | None -> ()

let run_domain t ~domain_id =
  let ring = Uring.create ~queue_depth:ring_depth () in

  (* Each domain creates its own listener with SO_REUSEPORT *)
  let listener = Unix.socket Unix.PF_INET Unix.SOCK_STREAM 0 in
  Unix.setsockopt listener Unix.SO_REUSEADDR true;
  Unix.setsockopt listener Unix.SO_REUSEPORT true;
  Unix.bind listener (Unix.ADDR_INET (Unix.inet_addr_any, t.port));
  Unix.listen listener 4096;

  (* Pre-allocate buffer pools *)
  let read_cstructs = Array.init max_clients (fun _ -> Cstruct.create recv_buf_size) in
  let write_cstructs = Array.init max_clients (fun _ -> Cstruct.create write_buf_size) in
  let recv_bufs = Array.init max_clients (fun _ -> Bytes.create recv_buf_size) in
  let free_bufs = Queue.create () in
  for i = 0 to max_clients - 1 do Queue.add i free_bufs done;

  let pending_acks : pending_produce list ref = ref [] in

  let alloc_client fd =
    if Queue.is_empty free_bufs then None
    else
      let idx = Queue.pop free_bufs in
      Some { fd; read_cs = read_cstructs.(idx);
             write_cs = write_cstructs.(idx);
             recv_buf = recv_bufs.(idx);
             recv_pos = 0; write_total = 0; write_done = 0;
             buf_idx = idx; parked = false }
  in
  let free_client c =
    c.recv_pos <- 0;
    c.parked <- false;
    pending_acks := List.filter (fun p -> p.client != c) !pending_acks;
    Queue.add c.buf_idx free_bufs;
    (try Unix.close c.fd with _ -> ())
  in

  let sockaddr = Uring.Sockaddr.create () in
  let off = Optint.Int63.minus_one in

  let submit_accept () =
    ignore (Uring.accept ring listener sockaddr Accept)
  in
  let submit_read c =
    let remaining = recv_buf_size - c.recv_pos in
    if remaining > 0 then begin
      let sub = Cstruct.sub c.read_cs 0 remaining in
      ignore (Uring.readv ring ~file_offset:off c.fd [sub] (Read c))
    end else begin
      Printf.eprintf "[domain %d] Recv buffer full, closing connection\n%!" domain_id;
      free_client c
    end
  in
  let submit_write c total_len =
    c.write_total <- total_len;
    c.write_done <- 0;
    let sub = Cstruct.sub c.write_cs 0 total_len in
    ignore (Uring.writev ring ~file_offset:off c.fd [sub] (Write c))
  in

  let process_messages c =
    let write_pos = ref 0 in
    let continue = ref true in
    let buf_off = ref 0 in  (* track consumed offset, defer blit *)
    let deferred = ref None in
    while !continue do
      let avail = c.recv_pos - !buf_off in
      match Kafka_codec.read_framed_view c.recv_buf ~off:!buf_off ~len:avail with
      | None -> continue := false
      | Some (payload_off, payload_len, consumed) ->
        buf_off := !buf_off + consumed;
        let dec = Kafka_codec.Dec.create c.recv_buf
          ~off:payload_off ~len:payload_len in
        let header = Kafka_codec.decode_request_header dec in
        (try
          let request = Kafka_codec.decode_request header dec in
          (* Fast path: encode fetch responses directly into write Cstruct *)
          (match request with
           | FetchReq req ->
             let remaining = write_buf_size - !write_pos in
             if remaining > 256 then begin
               let written = encode_fetch_response_direct t req
                 header.correlation_id c.write_cs !write_pos remaining in
               write_pos := !write_pos + written
             end else
               continue := false
           | ProduceReq req ->
             (match handle_produce t ~correlation_id:header.correlation_id
                ~api_version:header.api_version req with
              | ProduceImmediate (Some response) ->
                let written = Kafka_codec.encode_framed_response_into_cstruct
                  ~api_version:header.api_version header.correlation_id response
                  c.write_cs !write_pos write_buf_size in
                if written > 0 then
                  write_pos := !write_pos + written
                else
                  continue := false
              | ProduceImmediate None -> ()
              | ProduceDeferred info ->
                deferred := Some { client = c;
                  response_bytes = info.response_bytes;
                  response_len = info.response_len;
                  timeout_response_bytes = info.timeout_response_bytes;
                  timeout_response_len = info.timeout_response_len;
                  targets = info.targets;
                  deadline = info.deadline };
                continue := false)
           | _ ->
             match dispatch t header request with
             | Some response ->
               let written = Kafka_codec.encode_framed_response_into_cstruct
                 ~api_version:header.api_version header.correlation_id response
                 c.write_cs !write_pos write_buf_size in
               if written > 0 then
                 write_pos := !write_pos + written
               else
                 continue := false
             | None -> ()
          )
        with
        | Kafka_codec.Dec.Short_read ->
          Printf.eprintf "Short read for api_key=%d\n%!" header.api_key
        | Kafka_codec.Dec.Protocol_error msg ->
          Printf.eprintf "Protocol error: %s\n%!" msg
        | exn ->
          Printf.eprintf "Handler error: %s\n%!" (Printexc.to_string exn))
    done;
    (* Deferred blit: shift unconsumed bytes to start of recv_buf *)
    let remaining = c.recv_pos - !buf_off in
    if remaining > 0 && !buf_off > 0 then
      Bytes.blit c.recv_buf !buf_off c.recv_buf 0 remaining;
    c.recv_pos <- remaining;
    (!write_pos, !deferred)
  in

  let process_or_read c =
    let (resp_len, deferred) = process_messages c in
    match deferred with
    | Some pending ->
      pending_acks := pending :: !pending_acks;
      c.parked <- true;
      if resp_len > 0 then submit_write c resp_len
      (* else: client fully parked, no I/O submitted *)
    | None ->
      if resp_len > 0 then
        submit_write c resp_len
      else
        submit_read c
  in

  let check_pending_acks () =
    let now = Unix.gettimeofday () in
    let remaining = ref [] in
    List.iter (fun (p : pending_produce) ->
      (* Only resolve if client's write buffer is available *)
      if p.client.write_done < p.client.write_total then
        remaining := p :: !remaining
      else begin
        let resolved =
          Mutex.lock t.hw_lock;
          let v = List.for_all (fun (target : hw_target) ->
            match Hashtbl.find_opt t.high_watermarks target.stream_id with
            | Some hw -> hw >= target.required_offset
            | None -> false
          ) p.targets in
          Mutex.unlock t.hw_lock; v
        in
        if resolved then begin
          Cstruct.blit_from_bytes p.response_bytes 0
            p.client.write_cs 0 p.response_len;
          p.client.parked <- false;
          submit_write p.client p.response_len
        end else if now >= p.deadline then begin
          Cstruct.blit_from_bytes p.timeout_response_bytes 0
            p.client.write_cs 0 p.timeout_response_len;
          p.client.parked <- false;
          submit_write p.client p.timeout_response_len
        end else
          remaining := p :: !remaining
      end
    ) !pending_acks;
    pending_acks := List.rev !remaining
  in

  let process_completion result data =
    match data with
    | Accept ->
      if result >= 0 then begin
        let client_fd : Unix.file_descr = Obj.magic result in
        Unix.setsockopt client_fd Unix.TCP_NODELAY true;
        match alloc_client client_fd with
        | Some c ->
          Printf.printf "[domain %d] New Kafka client connection\n%!" domain_id;
          submit_read c
        | None ->
          Printf.eprintf "[domain %d] Max clients reached, rejecting\n%!" domain_id;
          Unix.close client_fd
      end;
      submit_accept ()
    | Read c ->
      if result > 0 then begin
        Cstruct.blit_to_bytes c.read_cs 0 c.recv_buf c.recv_pos result;
        c.recv_pos <- c.recv_pos + result;
        process_or_read c
      end else
        free_client c
    | Write c ->
      if result > 0 then begin
        c.write_done <- c.write_done + result;
        if c.write_done >= c.write_total then begin
          if c.parked then ()  (* pending_acks will resolve *)
          else process_or_read c
        end else begin
          let remaining = c.write_total - c.write_done in
          let sub = Cstruct.sub c.write_cs c.write_done remaining in
          ignore (Uring.writev ring ~file_offset:off c.fd [sub] (Write c))
        end
      end else
        free_client c
  in

  submit_accept ();
  ignore (Uring.submit ring);

  while Atomic.get t.running do
    let had_work = ref false in
    (match Uring.wait ~timeout:0.1 ring with
     | Uring.None -> ()
     | Uring.Some { result; data } ->
       had_work := true; process_completion result data);
    let rec drain () =
      match Uring.get_cqe_nonblocking ring with
      | Uring.None -> ()
      | Uring.Some { result; data } ->
        had_work := true; process_completion result data; drain ()
    in
    drain ();
    if !pending_acks <> [] then begin
      check_pending_acks ();
      had_work := true
    end;
    ignore (Uring.submit ring);
    Kafka_offset_tracker.maybe_flush t.offset_tracker;
    if not !had_work then Unix.sleepf 0.001
  done;

  Uring.exit ring;
  Unix.close listener

let run ?(domains=1) t =
  Printf.printf "Kafka server on port %d (io_uring, %d domain%s)\n%!"
    t.port domains (if domains > 1 then "s" else "");
  start_key_indexer t;
  if domains <= 1 then
    run_domain t ~domain_id:0
  else begin
    (* Spawn additional domains *)
    let spawned = Array.init (domains - 1) (fun i ->
      Domain.spawn (fun () -> run_domain t ~domain_id:(i + 1))
    ) in
    (* Run domain 0 on the main domain *)
    run_domain t ~domain_id:0;
    Array.iter Domain.join spawned
  end

let stop t =
  Atomic.set t.running false;
  (match t.key_indexer with
   | Some idx -> Kafka_key_indexer.close idx
   | None -> ());
  Mutex.lock t.segment_lock;
  Fun.protect ~finally:(fun () -> Mutex.unlock t.segment_lock) (fun () ->
    Hashtbl.iter (fun _stream_id seg_mgr ->
      Kafka_segment.close seg_mgr
    ) t.segment_mgrs
  )
