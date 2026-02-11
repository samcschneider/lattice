(** Bidirectional offset ↔ HLC mapping for Kafka compatibility.

    Kafka clients expect sequential int64 offsets per partition.
    Lattice stores events ordered by HLC timestamps.

    This module bridges the two with an in-memory index (fast hot path)
    backed by async RocksDB persistence (crash recovery).

    In-memory structures:
      - offset_to_hlc: (stream_id, offset) → Hlc.t array per stream
      - hlc_to_offset: Hlc.t → (stream_id, offset) hashtable
      - log_end_offset: stream_id → next offset counter

    RocksDB key schema (async persistence):
      offset:{stream_id}:{offset_hex16}         → HLC bytes (8 bytes)
      hlcidx:{stream_id}:{hlc_hex16}            → offset bytes (8 bytes)
      meta:{stream_id}:log_end_offset           → next offset (8 bytes)
      meta:{stream_id}:log_start_offset         → first offset (8 bytes)
*)

(** Per-stream offset state — uses growable arrays for O(1) indexed access *)
type stream_state = {
  mutable end_offset: int64;
  mutable hlcs: Hlc.t array;      (* offset → HLC, indexed by (offset - base) *)
  mutable payloads: bytes array;   (* offset → payload, for fast fetch *)
  mutable capacity: int;
}

type t = {
  db: Rocksdb_ffi.DB.t;
  lock: Mutex.t;
  streams: (string, stream_state) Hashtbl.t;  (* stream_id → state *)
  hlc_to_off: (int64, (string * int64)) Hashtbl.t;  (* hlc_int64 → (stream_id, offset) *)
  mutable dirty: (string * int64 * Hlc.t) list;  (* pending (stream_id, offset, hlc) to persist *)
  mutable dirty_count: int;
}

(* --- Key construction (for RocksDB persistence) --- *)

let offset_key stream_id offset =
  Printf.sprintf "offset:%s:%016Lx" stream_id offset

let hlcidx_key stream_id hlc =
  Printf.sprintf "hlcidx:%s:%s" stream_id (Hlc.to_hex hlc)

let log_end_offset_key stream_id =
  Printf.sprintf "meta:%s:log_end_offset" stream_id

let log_start_offset_key stream_id =
  Printf.sprintf "meta:%s:log_start_offset" stream_id

(* --- int64 <-> string encoding (big-endian, 8 bytes) --- *)

let encode_int64 v =
  let buf = Bytes.create 8 in
  Bytes.set_int64_be buf 0 v;
  Bytes.to_string buf

let decode_int64 s =
  if String.length s < 8 then 0L
  else
    let buf = Bytes.of_string s in
    Bytes.get_int64_be buf 0

let encode_hlc hlc =
  encode_int64 (Hlc.to_int64 hlc)

let decode_hlc s =
  Hlc.of_int64 (decode_int64 s)

(* --- Load existing state from RocksDB on startup --- *)

let load_stream_state db stream_id =
  let end_offset =
    match Rocksdb_ffi.DB.get db ~key:(log_end_offset_key stream_id) with
    | Some s -> decode_int64 s
    | None -> 0L
  in
  let dummy_hlc = Hlc.of_int64 0L in
  let n = Int64.to_int (min end_offset 1000000L) in
  let capacity = max 1024 n in
  let hlcs = Array.make capacity dummy_hlc in
  let payloads = Array.make capacity Bytes.empty in
  (* Load all offset→HLC mappings for this stream *)
  let prefix = Printf.sprintf "offset:%s:" stream_id in
  let iter = Rocksdb_ffi.DB.create_iterator db in
  Rocksdb_ffi.Iterator.seek iter prefix;
  while Rocksdb_ffi.Iterator.is_valid iter do
    let key = Rocksdb_ffi.Iterator.key iter in
    if String.length key > String.length prefix &&
       String.sub key 0 (String.length prefix) = prefix then begin
      let offset_hex = String.sub key (String.length prefix)
        (String.length key - String.length prefix) in
      (try
        let offset = Int64.to_int (Int64.of_string ("0x" ^ offset_hex)) in
        let hlc = decode_hlc (Rocksdb_ffi.Iterator.value iter) in
        if offset < capacity then
          hlcs.(offset) <- hlc
        (* Note: payloads not loaded from RocksDB — only cached for hot path *)
      with _ -> ());
      Rocksdb_ffi.Iterator.next iter
    end else
      (* Past our prefix, stop *)
      Rocksdb_ffi.Iterator.seek iter "offset:\xff"  (* force invalid *)
  done;
  Rocksdb_ffi.Iterator.destroy iter;
  { end_offset; hlcs; payloads; capacity }

(* --- Create / open --- *)

let create ~path =
  let db = Rocksdb_ffi.DB.open_db ~create_if_missing:true ~sync:false path in
  { db;
    lock = Mutex.create ();
    streams = Hashtbl.create 16;
    hlc_to_off = Hashtbl.create 1024;
    dirty = [];
    dirty_count = 0;
  }

let ensure_capacity st needed =
  if needed > st.capacity then begin
    let new_cap = max needed (st.capacity * 2) in
    let dummy_hlc = Hlc.of_int64 0L in
    let new_hlcs = Array.make new_cap dummy_hlc in
    Array.blit st.hlcs 0 new_hlcs 0 st.capacity;
    let new_payloads = Array.make new_cap Bytes.empty in
    Array.blit st.payloads 0 new_payloads 0 st.capacity;
    st.hlcs <- new_hlcs;
    st.payloads <- new_payloads;
    st.capacity <- new_cap
  end

let get_stream t stream_id =
  match Hashtbl.find_opt t.streams stream_id with
  | Some s -> s
  | None ->
    let s = load_stream_state t.db stream_id in
    (* Also populate the reverse index *)
    let n = Int64.to_int (min s.end_offset (Int64.of_int s.capacity)) in
    for i = 0 to n - 1 do
      let hlc = s.hlcs.(i) in
      if Hlc.to_int64 hlc <> 0L then
        Hashtbl.replace t.hlc_to_off (Hlc.to_int64 hlc) (stream_id, Int64.of_int i)
    done;
    Hashtbl.replace t.streams stream_id s;
    s

let flush_dirty t =
  if t.dirty_count = 0 then ()
  else begin
    let batch = Rocksdb_ffi.WriteBatch.create () in
    List.iter (fun (stream_id, offset, hlc) ->
      Rocksdb_ffi.WriteBatch.put batch
        ~key:(offset_key stream_id offset) ~value:(encode_hlc hlc);
      Rocksdb_ffi.WriteBatch.put batch
        ~key:(hlcidx_key stream_id hlc) ~value:(encode_int64 offset)
    ) t.dirty;
    (* Also persist log_end_offset for each dirty stream *)
    let seen_streams = Hashtbl.create 8 in
    List.iter (fun (stream_id, _, _) ->
      if not (Hashtbl.mem seen_streams stream_id) then begin
        Hashtbl.replace seen_streams stream_id ();
        let st = get_stream t stream_id in
        Rocksdb_ffi.WriteBatch.put batch
          ~key:(log_end_offset_key stream_id) ~value:(encode_int64 st.end_offset)
      end
    ) t.dirty;
    Rocksdb_ffi.DB.write t.db batch;
    Rocksdb_ffi.WriteBatch.destroy batch;
    t.dirty <- [];
    t.dirty_count <- 0
  end

let close t =
  flush_dirty t;
  Rocksdb_ffi.DB.close t.db

(* --- Read current offsets (in-memory) --- *)

let log_end_offset t ~stream_id =
  Mutex.lock t.lock;
  let st = get_stream t stream_id in
  let v = st.end_offset in
  Mutex.unlock t.lock;
  v

let log_start_offset _t ~stream_id:_ =
  0L  (* Always 0 for now — we don't compact *)

(* --- Assign offsets for N records (in-memory, fast) --- *)

let assign_offsets t ~stream_id ~count ~hlcs ?(payloads=[]) () =
  Mutex.lock t.lock;
  let st = get_stream t stream_id in
  let base_offset = st.end_offset in
  let base_idx = Int64.to_int base_offset in
  ensure_capacity st (base_idx + count);
  List.iteri (fun i hlc ->
    let idx = base_idx + i in
    st.hlcs.(idx) <- hlc;
    Hashtbl.replace t.hlc_to_off (Hlc.to_int64 hlc) (stream_id, Int64.of_int idx);
    t.dirty <- (stream_id, Int64.of_int idx, hlc) :: t.dirty
  ) hlcs;
  (* Cache payloads for fast fetch *)
  List.iteri (fun i payload ->
    st.payloads.(base_idx + i) <- payload
  ) payloads;
  t.dirty_count <- t.dirty_count + count;
  st.end_offset <- Int64.add base_offset (Int64.of_int count);
  (* Flush to RocksDB periodically *)
  if t.dirty_count >= 1000 then
    flush_dirty t;
  Mutex.unlock t.lock;
  base_offset

(* --- Offset → HLC translation (for Fetch) --- *)

let offset_to_hlc t ~stream_id offset =
  Mutex.lock t.lock;
  let st = get_stream t stream_id in
  let idx = Int64.to_int offset in
  let result =
    if idx >= 0 && idx < Int64.to_int st.end_offset && idx < st.capacity then
      Some st.hlcs.(idx)
    else None
  in
  Mutex.unlock t.lock;
  result

(* --- HLC → Offset translation --- *)

let hlc_to_offset t ~stream_id:_ hlc =
  Mutex.lock t.lock;
  let result =
    match Hashtbl.find_opt t.hlc_to_off (Hlc.to_int64 hlc) with
    | Some (_sid, offset) -> Some offset
    | None -> None
  in
  Mutex.unlock t.lock;
  result

(* --- Read range of records by offset (fast fetch path) --- *)

type offset_record = {
  offset: int64;
  hlc: Hlc.t;
  payload: bytes;
}

let read_range t ~stream_id ~start_offset ~limit =
  Mutex.lock t.lock;
  let st = get_stream t stream_id in
  let start_idx = Int64.to_int start_offset in
  let end_idx = min (Int64.to_int st.end_offset) (min st.capacity (start_idx + limit)) in
  let results = ref [] in
  (* Build list in reverse, then reverse at end *)
  let i = ref (end_idx - 1) in
  while !i >= start_idx do
    let payload = st.payloads.(!i) in
    if payload == Bytes.empty && Bytes.length payload = 0 then begin
      (* No payload cached — stop *)
      i := start_idx - 1
    end else begin
      results := { offset = Int64.of_int !i; hlc = st.hlcs.(!i); payload } :: !results;
      decr i
    end
  done;
  Mutex.unlock t.lock;
  !results  (* already in forward order since we built from back *)

(* --- ListOffsets: find offset for a given timestamp --- *)

let offset_for_timestamp t ~stream_id timestamp_ms =
  if timestamp_ms = (-1L) then
    Some (log_end_offset t ~stream_id)
  else if timestamp_ms = (-2L) then
    Some (log_start_offset t ~stream_id)
  else begin
    (* Linear scan over the stream's offsets to find first with timestamp >= target.
       For benchmark use this is rarely called. *)
    Mutex.lock t.lock;
    let st = get_stream t stream_id in
    let target_wall_ms = timestamp_ms in
    let result = ref None in
    let n = Int64.to_int (min st.end_offset (Int64.of_int st.capacity)) in
    let i = ref 0 in
    while !i < n && !result = None do
      let hlc = st.hlcs.(!i) in
      let wall_ms = Int64.shift_right_logical (Hlc.to_int64 hlc) 16 in
      if wall_ms >= target_wall_ms then
        result := Some (Int64.of_int !i);
      incr i
    done;
    Mutex.unlock t.lock;
    !result
  end

(* --- Periodic flush (call from server event loop) --- *)

let maybe_flush t =
  Mutex.lock t.lock;
  if t.dirty_count > 0 then
    flush_dirty t;
  Mutex.unlock t.lock
