(** Kafka-compatible TCP server for Lattice — zero-copy design.

    Stores raw RecordBatch blobs directly without decoding.
    On produce: patch baseOffset in the raw bytes (before CRC, so no
    recomputation needed), store in per-partition ring buffer.
    On fetch: concatenate raw batch blobs from ring — already in wire format.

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

(* --- Per-partition batch ring buffer --- *)
(* Stores raw RecordBatch blobs for zero-copy produce/fetch.
   Each entry is one RecordBatch with patched baseOffset.
   Binary search by offset for efficient fetch lookups. *)
module BatchRing = struct
  type entry = {
    base_offset: int64;        (* first record offset in this batch *)
    record_count: int;         (* number of records *)
    raw: bytes;                (* complete RecordBatch, baseOffset patched *)
  }

  type t = {
    entries: entry option array;   (* fixed-size ring *)
    capacity: int;
    write_pos: int Atomic.t;      (* next write position, monotonic *)
  }

  let create ~capacity = {
    entries = Array.make capacity None;
    capacity;
    write_pos = Atomic.make 0;
  }

  let push t entry =
    let pos = Atomic.fetch_and_add t.write_pos 1 in
    t.entries.(pos mod t.capacity) <- Some entry

  (** Find first batch index covering [start_offset]. Returns index or [wp] if none. *)
  let find_first t ~start_offset =
    let wp = Atomic.get t.write_pos in
    let ring_start = max 0 (wp - t.capacity) in
    if ring_start >= wp then wp
    else begin
      let lo = ref ring_start in
      let hi = ref (wp - 1) in
      let first_idx = ref wp in
      while !lo <= !hi do
        let mid = !lo + (!hi - !lo) / 2 in
        match t.entries.(mid mod t.capacity) with
        | Some e ->
          let end_off = Int64.add e.base_offset (Int64.of_int e.record_count) in
          if end_off <= start_offset then
            lo := mid + 1
          else begin
            first_idx := mid;
            hi := mid - 1
          end
        | None -> lo := mid + 1
      done;
      !first_idx
    end

  (** Read batches from [start_offset] forward, up to [max_bytes].
      Returns concatenated raw RecordBatch bytes (already in wire format). *)
  let read t ~start_offset ~max_bytes =
    let wp = Atomic.get t.write_pos in
    let first_idx = find_first t ~start_offset in
    if first_idx >= wp then Bytes.empty
    else begin
      let total = ref 0 in
      let last_idx = ref first_idx in
      let i = ref first_idx in
      while !i < wp && !total < max_bytes do
        (match t.entries.(!i mod t.capacity) with
         | Some e ->
           total := !total + Bytes.length e.raw;
           last_idx := !i
         | None -> ());
        incr i
      done;
      let result = Bytes.create !total in
      let pos = ref 0 in
      for j = first_idx to !last_idx do
        match t.entries.(j mod t.capacity) with
        | Some e ->
          let len = Bytes.length e.raw in
          Bytes.blit e.raw 0 result !pos len;
          pos := !pos + len
        | None -> ()
      done;
      result
    end

  (** Write batches directly into a Cstruct at [cs_off], up to [max_bytes].
      Returns total bytes written. Zero-copy: blits from ring entries directly
      without intermediate allocation. *)
  let read_into_cstruct t ~start_offset ~max_bytes cs cs_off =
    let wp = Atomic.get t.write_pos in
    let first_idx = find_first t ~start_offset in
    if first_idx >= wp then 0
    else begin
      let total = ref 0 in
      let i = ref first_idx in
      while !i < wp && !total < max_bytes do
        (match t.entries.(!i mod t.capacity) with
         | Some e ->
           let len = Bytes.length e.raw in
           if !total + len <= max_bytes then begin
             Cstruct.blit_from_bytes e.raw 0 cs (cs_off + !total) len;
             total := !total + len
           end else
             i := wp  (* stop *)
         | None -> ());
        incr i
      done;
      !total
    end
end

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
}

type op_data =
  | Accept
  | Read of client
  | Write of client

(* --- Server state --- *)

(* 128K batches per partition. At ~60 records/batch (256B × 60 ≈ 16KB batch),
   this covers ~8M records per partition (~48M total for 6 partitions).
   Memory: 128K × 16KB × 6 = ~12 GB. Ring evicts oldest when full. *)
let batch_ring_capacity = 128 * 1024

type t = {
  config: Kafka_topic_config.t;
  offset_tracker: Kafka_offset_tracker.t;
  port: int;
  mutable running: bool;
  rings: (string, BatchRing.t) Hashtbl.t;  (* stream_id → batch ring *)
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

(* --- Helper: get or create partition ring --- *)

let get_ring t stream_id =
  match Hashtbl.find_opt t.rings stream_id with
  | Some r -> r
  | None ->
    let r = BatchRing.create ~capacity:batch_ring_capacity in
    Hashtbl.replace t.rings stream_id r; r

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

(** Zero-copy produce: read record_count from header, assign base_offset,
    patch baseOffset bytes [0-7] (before CRC at [17-20], so CRC stays valid),
    store raw blob in BatchRing. No RecordBatch decode. *)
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
          (* Read record count from header — no full decode *)
          let record_count = Kafka_record_batch.record_count_raw
            batch_bytes ~off:0 ~len:batch_len in
          (* Assign sequential offsets (just a counter) *)
          let base_offset = Kafka_offset_tracker.assign_offsets
            t.offset_tracker ~stream_id ~count:record_count in
          (* Patch baseOffset in raw bytes [0-7].
             CRC at [17-20] covers [21..end] only, so this is safe. *)
          Bytes.set_int64_be batch_bytes 0 base_offset;
          (* Store raw batch in ring *)
          let ring = get_ring t stream_id in
          BatchRing.push ring { base_offset; record_count; raw = batch_bytes };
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
      (* Partition header *)
      put_i32 pr.fpr_partition;       (* partition_id *)
      put_i16 0;                       (* error_code *)
      put_i64 log_end;                (* high_watermark *)
      put_i64 log_end;                (* last_stable_offset *)
      put_i32 0l;                      (* aborted_transactions count = 0 *)
      (* Record batches: write size placeholder, then blit directly from ring *)
      let size_pos = !p in
      put_i32 0l;  (* placeholder *)
      (* Respect per-partition limit and buffer space *)
      let data_max = min part_max (limit - !p) in
      let data_written =
        if fetch_offset >= log_end || data_max <= 0 then 0
        else
          let ring = get_ring t stream_id in
          BatchRing.read_into_cstruct ring ~start_offset:fetch_offset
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
  | ProduceReq req -> handle_produce t req
  | FetchReq _ -> Some (FetchResp { fr_throttle_time_ms = 0l; fr_responses = [] })
  | ListOffsetsReq req -> Some (handle_list_offsets t req)
  | InitProducerIdReq req -> Some (handle_init_producer_id t req)

(* --- io_uring event loop (per-domain) --- *)

let create ~config ~offset_tracker ~port =
  {
    config;
    offset_tracker;
    port;
    running = true;
    rings = Hashtbl.create 16;
  }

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

  let alloc_client fd =
    if Queue.is_empty free_bufs then None
    else
      let idx = Queue.pop free_bufs in
      Some { fd; read_cs = read_cstructs.(idx);
             write_cs = write_cstructs.(idx);
             recv_buf = recv_bufs.(idx);
             recv_pos = 0; write_total = 0; write_done = 0;
             buf_idx = idx }
  in
  let free_client c =
    c.recv_pos <- 0;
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
    while !continue do
      match Kafka_codec.read_framed c.recv_buf ~off:0 ~len:c.recv_pos with
      | None -> continue := false
      | Some (payload, consumed) ->
        let remaining = c.recv_pos - consumed in
        if remaining > 0 then
          Bytes.blit c.recv_buf consumed c.recv_buf 0 remaining;
        c.recv_pos <- remaining;
        let dec = Kafka_codec.Dec.of_bytes payload in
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
    !write_pos
  in

  let process_or_read c =
    let resp_len = process_messages c in
    if resp_len > 0 then
      submit_write c resp_len
    else
      submit_read c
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
        if c.write_done >= c.write_total then
          process_or_read c
        else begin
          let remaining = c.write_total - c.write_done in
          let sub = Cstruct.sub c.write_cs c.write_done remaining in
          ignore (Uring.writev ring ~file_offset:off c.fd [sub] (Write c))
        end
      end else
        free_client c
  in

  submit_accept ();
  ignore (Uring.submit ring);

  let idle_ticks = ref 0 in
  let compacted = ref false in

  while t.running do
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
    ignore (Uring.submit ring);
    Kafka_offset_tracker.maybe_flush t.offset_tracker;

    (* Idle GC: after ~10 seconds with no I/O, compact the heap to
       release memory back to the OS.
       Gc.compact() is stop-the-world but acceptable when truly idle. *)
    if !had_work then begin
      idle_ticks := 0;
      compacted := false
    end else begin
      incr idle_ticks;
      if !idle_ticks = 100 && not !compacted then begin  (* 100 × 0.1s = 10s *)
        Gc.compact ();
        malloc_trim ();
        compacted := true
      end
    end
  done;

  Uring.exit ring;
  Unix.close listener

let run ?(domains=1) t =
  Printf.printf "Kafka server on port %d (io_uring, %d domain%s)\n%!"
    t.port domains (if domains > 1 then "s" else "");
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

let stop t = t.running <- false
