(** Async RocksDB key indexer for stream-by-key reads.

    Background thread that reads newly-appended batches from segment managers,
    decodes record keys, and writes key→(segment, offset) index to RocksDB.

    RocksDB key schema:
      key:{stream_id}:{record_key}:{offset_hex}  → {seg_path}\t{file_offset}\t{batch_len}

    Prefix scan on [key:{stream_id}:{record_key}:] returns all records for
    that key, ordered by offset. This is what Kafka cannot do — reading all
    events for a specific entity key from a partition. *)

type per_segment_state = {
  mutable indexed_batch_idx: int;   (* next batch index to process *)
}

type t = {
  db: Rocksdb_ffi.DB.t;
  mutable running: bool;
  mutable thread: Thread.t option;
  (* Per segment path: how far we've indexed *)
  seg_states: (string, per_segment_state) Hashtbl.t;
  lock: Mutex.t;
}

(* --- RocksDB key construction --- *)

let index_key ~stream_id ~record_key ~offset =
  Printf.sprintf "key:%s:%s:%016Lx" stream_id record_key offset

let index_value ~seg_path ~file_offset ~batch_len =
  Printf.sprintf "%s\t%d\t%d" seg_path file_offset batch_len

let parse_index_value v =
  match String.split_on_char '\t' v with
  | [seg_path; off_s; len_s] ->
    Some (seg_path, int_of_string off_s, int_of_string len_s)
  | _ -> None

(* --- Extract keys from a single record batch --- *)

(** Decode a raw RecordBatch and add key index entries to the WriteBatch.
    Skips records with null keys. *)
let index_batch_keys wb ~stream_id ~base_offset ~seg_path ~file_offset ~batch_len buf =
  let batch_len_actual = Bytes.length buf in
  if batch_len_actual < 61 then ()
  else begin
    let record_count = Int32.to_int (Bytes.get_int32_be buf 57) in
    let batch_end = batch_len_actual in
    let p = ref 61 in
    let value = index_value ~seg_path ~file_offset ~batch_len in
    for i = 0 to record_count - 1 do
      if !p < batch_end then begin
        try
          (* Decode just the key from each record — skip value/headers *)
          let (record_len, rp) =
            Kafka_record_batch.decode_signed_varint buf !p (batch_end - !p) in
          let record_end = rp + record_len in
          if record_end > batch_end then
            p := batch_end  (* corrupt, stop *)
          else begin
            let rp = rp + 1 in  (* skip attributes *)
            let (_ts_delta, rp) =
              Kafka_record_batch.decode_signed_varint buf rp (record_end - rp) in
            let (_off_delta, rp) =
              Kafka_record_batch.decode_signed_varint buf rp (record_end - rp) in
            let (key_len, rp) =
              Kafka_record_batch.decode_signed_varint buf rp (record_end - rp) in
            (* Only index records with non-null keys *)
            if key_len >= 0 && rp + key_len <= record_end then begin
              let record_key = Bytes.sub_string buf rp key_len in
              let offset = Int64.add base_offset (Int64.of_int i) in
              let k = index_key ~stream_id ~record_key ~offset in
              Rocksdb_ffi.WriteBatch.put wb ~key:k ~value
            end;
            p := record_end
          end
        with _ ->
          p := batch_end  (* decode error, stop this batch *)
      end
    done
  end

(* --- Per-segment indexing state --- *)

let get_seg_state t seg_path =
  match Hashtbl.find_opt t.seg_states seg_path with
  | Some s -> s
  | None ->
    let s = { indexed_batch_idx = 0 } in
    Hashtbl.replace t.seg_states seg_path s;
    s

(* --- Background indexer thread --- *)

let indexer_loop t (get_segment_mgrs : unit -> (string * Kafka_segment.t) list) =
  Printf.eprintf "[key-indexer] thread started\n%!";
  while t.running do
    let mgrs = get_segment_mgrs () in
    let wb = Rocksdb_ffi.WriteBatch.create () in
    let had_work = ref false in
    let keys_indexed = ref 0 in

    List.iter (fun (stream_id, seg_mgr) ->
      let segments = Kafka_segment.snapshot_segments seg_mgr in
      List.iter (fun (seg_path, batch_count, seg) ->
        Mutex.lock t.lock;
        let state = get_seg_state t seg_path in
        let from_idx = state.indexed_batch_idx in
        Mutex.unlock t.lock;

        if from_idx < batch_count then begin
          had_work := true;
          let next_idx = Kafka_segment.iter_batches_in_segment seg
            ~from_batch_idx:from_idx ~max_batch_count:batch_count
            (fun ~seg_path ~file_offset ~batch_len ~base_offset ~record_count:_ buf ->
              index_batch_keys wb ~stream_id ~base_offset ~seg_path
                ~file_offset ~batch_len buf;
              keys_indexed := !keys_indexed + 1
            )
          in
          Mutex.lock t.lock;
          state.indexed_batch_idx <- next_idx;
          Mutex.unlock t.lock
        end
      ) segments
    ) mgrs;

    (* Flush accumulated index entries *)
    if !had_work then begin
      (try
        Rocksdb_ffi.DB.write t.db wb
      with exn ->
        Printf.eprintf "[key-indexer] RocksDB write error: %s\n%!"
          (Printexc.to_string exn));
    end;
    Rocksdb_ffi.WriteBatch.destroy wb;

    if not !had_work then
      Thread.delay 0.01  (* 10ms idle sleep *)
  done

(* --- Public API --- *)

let start t get_segment_mgrs =
  let thread = Thread.create (fun () ->
    indexer_loop t get_segment_mgrs
  ) () in
  t.thread <- Some thread

let create ~data_dir =
  let db_path = Filename.concat data_dir "key-index" in
  let db = Rocksdb_ffi.DB.open_db ~create_if_missing:true ~sync:false db_path in
  {
    db;
    running = true;
    thread = None;
    seg_states = Hashtbl.create 32;
    lock = Mutex.create ();
  }

(* --- Stream-by-key query --- *)

(** Read all index entries for a given stream_id + record key.
    Returns list of (seg_path, file_offset, batch_len) in offset order. *)
let read_key_locations t ~stream_id ~key ~limit =
  let prefix = Printf.sprintf "key:%s:%s:" stream_id key in
  let iter = Rocksdb_ffi.DB.create_iterator t.db in
  Rocksdb_ffi.Iterator.seek iter prefix;
  let results = ref [] in
  let count = ref 0 in
  let stop = ref false in
  while Rocksdb_ffi.Iterator.is_valid iter && not !stop do
    let k = Rocksdb_ffi.Iterator.key iter in
    if String.length k >= String.length prefix &&
       String.sub k 0 (String.length prefix) = prefix then begin
      let v = Rocksdb_ffi.Iterator.value iter in
      (match parse_index_value v with
       | Some loc -> results := loc :: !results
       | None -> ());
      incr count;
      if !count >= limit then stop := true
      else Rocksdb_ffi.Iterator.next iter
    end else
      stop := true
  done;
  Rocksdb_ffi.Iterator.destroy iter;
  List.rev !results

(* --- Shutdown --- *)

let close t =
  t.running <- false;
  (match t.thread with
   | Some th -> Thread.join th
   | None -> ());
  Rocksdb_ffi.DB.close t.db
