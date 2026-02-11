(** Event Store - Pluggable backends for event sourcing

    Provides:
    - Event store interface
    - In-memory implementation (testing)
    - RocksDB implementation (production) - placeholder for now
*)

(* ============================================
   Event Types
   ============================================ *)

type event_record = {
  sequence: int64;          (* global sequence number *)
  actor_id: string;
  actor_sequence: int64;    (* per-actor sequence number *)
  event_type: string;       (* event type name for schema evolution *)
  payload: bytes;
  timestamp: float;
  metadata: (string * string) list;  (* optional metadata *)
}

type append_result =
  | Appended of { sequence: int64; actor_sequence: int64 }
  | ConcurrencyConflict of { expected: int64; actual: int64 }
  | StoreError of string

type read_result =
  | Events of event_record list
  | ReadError of string

(* ============================================
   Event Store Interface
   ============================================ *)

module type EVENT_STORE = sig
  type t

  (** Create/open the event store *)
  val create : unit -> t

  (** Append an event for an actor.
      expected_sequence is for optimistic concurrency control.
      Pass None to skip the check (append unconditionally). *)
  val append : t
    -> actor_id:string
    -> event_type:string
    -> payload:bytes
    -> ?expected_sequence:int64
    -> ?metadata:(string * string) list
    -> unit
    -> append_result

  (** Append multiple events atomically *)
  val append_batch : t
    -> actor_id:string
    -> events:(string * bytes) list  (* event_type, payload pairs *)
    -> ?expected_sequence:int64
    -> ?metadata:(string * string) list
    -> unit
    -> append_result

  (** Read events for an actor starting from a sequence number *)
  val read_from : t
    -> actor_id:string
    -> from_sequence:int64
    -> ?limit:int
    -> unit
    -> read_result

  (** Read all events for an actor *)
  val read_all : t -> actor_id:string -> read_result

  (** Get the latest sequence number for an actor (None if no events) *)
  val get_latest_sequence : t -> actor_id:string -> int64 option

  (** Get global statistics *)
  val stats : t -> (string * int) list

  (** Close/cleanup the store *)
  val close : t -> unit
end

(* ============================================
   Helper functions for serialization
   ============================================ *)

module EventCodec = struct
  (* Simple length-prefixed encoding for event batches *)

  let encode_string s =
    let len = String.length s in
    let b = Bytes.create (4 + len) in
    Bytes.set_int32_le b 0 (Int32.of_int len);
    Bytes.blit_string s 0 b 4 len;
    b

  let decode_string bytes offset =
    let len = Int32.to_int (Bytes.get_int32_le bytes offset) in
    let s = Bytes.sub_string bytes (offset + 4) len in
    (s, offset + 4 + len)

  let encode_bytes payload =
    let len = Bytes.length payload in
    let b = Bytes.create (4 + len) in
    Bytes.set_int32_le b 0 (Int32.of_int len);
    Bytes.blit payload 0 b 4 len;
    b

  let decode_bytes bytes offset =
    let len = Int32.to_int (Bytes.get_int32_le bytes offset) in
    let payload = Bytes.sub bytes (offset + 4) len in
    (payload, offset + 4 + len)
end

(* ============================================
   In-Memory Event Store (for testing)
   ============================================ *)

module InMemoryStore : EVENT_STORE = struct
  type t = {
    (* actor_id -> list of events (newest first for efficient append) *)
    events: (string, event_record list) Hashtbl.t;
    (* actor_id -> latest sequence *)
    sequences: (string, int64) Hashtbl.t;
    (* global sequence counter *)
    mutable global_sequence: int64;
    (* lock for thread safety *)
    lock: Mutex.t;
  }

  let create () = {
    events = Hashtbl.create 256;
    sequences = Hashtbl.create 256;
    global_sequence = 0L;
    lock = Mutex.create ();
  }

  let with_lock t f =
    Mutex.lock t.lock;
    match f () with
    | result -> Mutex.unlock t.lock; result
    | exception e -> Mutex.unlock t.lock; raise e

  let append t ~actor_id ~event_type ~payload ?expected_sequence
             ?(metadata=[]) () =
    with_lock t (fun () ->
      let current_seq = Hashtbl.find_opt t.sequences actor_id
                        |> Option.value ~default:0L in

      (* Check optimistic concurrency if requested *)
      match expected_sequence with
      | Some expected when expected <> current_seq ->
          ConcurrencyConflict { expected; actual = current_seq }
      | _ ->
          let actor_seq = Int64.add current_seq 1L in
          t.global_sequence <- Int64.add t.global_sequence 1L;

          let record = {
            sequence = t.global_sequence;
            actor_id;
            actor_sequence = actor_seq;
            event_type;
            payload;
            timestamp = Unix.gettimeofday ();
            metadata;
          } in

          let existing = Hashtbl.find_opt t.events actor_id
                         |> Option.value ~default:[] in
          Hashtbl.replace t.events actor_id (record :: existing);
          Hashtbl.replace t.sequences actor_id actor_seq;

          Appended { sequence = t.global_sequence; actor_sequence = actor_seq }
    )

  let append_batch t ~actor_id ~events ?expected_sequence
                   ?(metadata=[]) () =
    with_lock t (fun () ->
      let current_seq = Hashtbl.find_opt t.sequences actor_id
                        |> Option.value ~default:0L in

      match expected_sequence with
      | Some expected when expected <> current_seq ->
          ConcurrencyConflict { expected; actual = current_seq }
      | _ ->
          let existing = Hashtbl.find_opt t.events actor_id
                         |> Option.value ~default:[] in

          let rec append_all events_list actor_seq acc =
            match events_list with
            | [] -> (actor_seq, acc)
            | (event_type, payload) :: rest ->
                let actor_seq = Int64.add actor_seq 1L in
                t.global_sequence <- Int64.add t.global_sequence 1L;
                let record = {
                  sequence = t.global_sequence;
                  actor_id;
                  actor_sequence = actor_seq;
                  event_type;
                  payload;
                  timestamp = Unix.gettimeofday ();
                  metadata;
                } in
                append_all rest actor_seq (record :: acc)
          in

          let (final_seq, new_records) = append_all events current_seq [] in
          Hashtbl.replace t.events actor_id (new_records @ existing);
          Hashtbl.replace t.sequences actor_id final_seq;

          Appended {
            sequence = t.global_sequence;
            actor_sequence = final_seq
          }
    )

  let read_from t ~actor_id ~from_sequence ?limit () =
    with_lock t (fun () ->
      match Hashtbl.find_opt t.events actor_id with
      | None -> Events []
      | Some events ->
          (* Events are stored newest-first, so reverse for reading *)
          let all_events = List.rev events in
          let filtered = List.filter
            (fun e -> e.actor_sequence >= from_sequence) all_events in
          let limited = match limit with
            | None -> filtered
            | Some n ->
                let rec take n lst = match n, lst with
                  | 0, _ -> []
                  | _, [] -> []
                  | n, x :: xs -> x :: take (n - 1) xs
                in take n filtered
          in
          Events limited
    )

  let read_all t ~actor_id =
    read_from t ~actor_id ~from_sequence:1L ()

  let get_latest_sequence t ~actor_id =
    with_lock t (fun () ->
      Hashtbl.find_opt t.sequences actor_id
    )

  let stats t =
    with_lock t (fun () ->
      let actor_count = Hashtbl.length t.events in
      let event_count = Hashtbl.fold
        (fun _ events acc -> acc + List.length events) t.events 0 in
      [
        ("actors", actor_count);
        ("events", event_count);
        ("global_sequence", Int64.to_int t.global_sequence);
      ]
    )

  let close _t = ()
end

(* ============================================
   RocksDB Event Store
   ============================================ *)

(* Uses direct ctypes FFI bindings to RocksDB C API.
   Works with RocksDB 8.x and later.

   Key schema:
     - events:{actor_id}:{sequence:016x} -> serialized event record
     - seqno:{actor_id} -> int64 (latest sequence for actor)
     - global:sequence -> int64 (global sequence counter)
*)

module RocksDBStore : EVENT_STORE = struct
  type t = {
    db: Rocksdb_ffi.DB.t;
    path: string;
    mutable global_sequence: int64;
    lock: Mutex.t;
  }

  (* Key construction *)
  let event_key actor_id seq =
    Printf.sprintf "events:%s:%016Lx" actor_id seq

  let seqno_key actor_id =
    Printf.sprintf "seqno:%s" actor_id

  let global_seqno_key = "global:sequence"

  (* Serialization for event records *)
  let serialize_event_record r =
    let event_type_bytes = EventCodec.encode_string r.event_type in
    let payload_bytes = EventCodec.encode_bytes r.payload in
    let actor_id_bytes = EventCodec.encode_string r.actor_id in
    let meta_count = List.length r.metadata in
    let meta_size = List.fold_left (fun acc (k, v) ->
      acc + 4 + String.length k + 4 + String.length v
    ) 0 r.metadata in
    let total_size = 8 + 8 + 8 + 4 +
      Bytes.length actor_id_bytes +
      Bytes.length event_type_bytes +
      Bytes.length payload_bytes +
      meta_size in
    let buf = Bytes.create total_size in
    let offset = ref 0 in
    Bytes.set_int64_le buf !offset r.sequence;
    offset := !offset + 8;
    Bytes.set_int64_le buf !offset r.actor_sequence;
    offset := !offset + 8;
    Bytes.set_int64_le buf !offset (Int64.bits_of_float r.timestamp);
    offset := !offset + 8;
    Bytes.set_int32_le buf !offset (Int32.of_int meta_count);
    offset := !offset + 4;
    Bytes.blit actor_id_bytes 0 buf !offset (Bytes.length actor_id_bytes);
    offset := !offset + Bytes.length actor_id_bytes;
    Bytes.blit event_type_bytes 0 buf !offset (Bytes.length event_type_bytes);
    offset := !offset + Bytes.length event_type_bytes;
    Bytes.blit payload_bytes 0 buf !offset (Bytes.length payload_bytes);
    offset := !offset + Bytes.length payload_bytes;
    List.iter (fun (k, v) ->
      let kb = EventCodec.encode_string k in
      let vb = EventCodec.encode_string v in
      Bytes.blit kb 0 buf !offset (Bytes.length kb);
      offset := !offset + Bytes.length kb;
      Bytes.blit vb 0 buf !offset (Bytes.length vb);
      offset := !offset + Bytes.length vb
    ) r.metadata;
    Bytes.to_string buf

  let deserialize_event_record s =
    let buf = Bytes.of_string s in
    let offset = ref 0 in
    let sequence = Bytes.get_int64_le buf !offset in
    offset := !offset + 8;
    let actor_sequence = Bytes.get_int64_le buf !offset in
    offset := !offset + 8;
    let timestamp = Int64.float_of_bits (Bytes.get_int64_le buf !offset) in
    offset := !offset + 8;
    let meta_count = Int32.to_int (Bytes.get_int32_le buf !offset) in
    offset := !offset + 4;
    let (actor_id, new_offset) = EventCodec.decode_string buf !offset in
    offset := new_offset;
    let (event_type, new_offset) = EventCodec.decode_string buf !offset in
    offset := new_offset;
    let (payload, new_offset) = EventCodec.decode_bytes buf !offset in
    offset := new_offset;
    let metadata = List.init meta_count (fun _ ->
      let (k, new_offset) = EventCodec.decode_string buf !offset in
      offset := new_offset;
      let (v, new_offset) = EventCodec.decode_string buf !offset in
      offset := new_offset;
      (k, v)
    ) in
    { sequence; actor_id; actor_sequence; event_type; payload; timestamp; metadata }

  let serialize_int64 n =
    let buf = Bytes.create 8 in
    Bytes.set_int64_le buf 0 n;
    Bytes.to_string buf

  let deserialize_int64 s =
    Bytes.get_int64_le (Bytes.of_string s) 0

  let with_lock t f =
    Mutex.lock t.lock;
    match f () with
    | result -> Mutex.unlock t.lock; result
    | exception e -> Mutex.unlock t.lock; raise e

  let create () =
    let path = Printf.sprintf "/tmp/event-store-%d" (Unix.getpid ()) in
    let db = Rocksdb_ffi.DB.open_db ~create_if_missing:true path in
    let global_sequence = match Rocksdb_ffi.DB.get db ~key:global_seqno_key with
      | Some s -> deserialize_int64 s
      | None -> 0L
    in
    { db; path; global_sequence; lock = Mutex.create () }

  let get_actor_sequence t actor_id =
    match Rocksdb_ffi.DB.get t.db ~key:(seqno_key actor_id) with
    | Some s -> Some (deserialize_int64 s)
    | None -> None

  let append t ~actor_id ~event_type ~payload ?expected_sequence
             ?(metadata=[]) () =
    with_lock t (fun () ->
      let current_seq = get_actor_sequence t actor_id
                        |> Option.value ~default:0L in
      match expected_sequence with
      | Some expected when expected <> current_seq ->
          ConcurrencyConflict { expected; actual = current_seq }
      | _ ->
          let actor_seq = Int64.add current_seq 1L in
          t.global_sequence <- Int64.add t.global_sequence 1L;
          let record = {
            sequence = t.global_sequence;
            actor_id;
            actor_sequence = actor_seq;
            event_type;
            payload;
            timestamp = Unix.gettimeofday ();
            metadata;
          } in
          let batch = Rocksdb_ffi.WriteBatch.create () in
          Rocksdb_ffi.WriteBatch.put batch
            ~key:(event_key actor_id actor_seq)
            ~value:(serialize_event_record record);
          Rocksdb_ffi.WriteBatch.put batch
            ~key:(seqno_key actor_id)
            ~value:(serialize_int64 actor_seq);
          Rocksdb_ffi.WriteBatch.put batch
            ~key:global_seqno_key
            ~value:(serialize_int64 t.global_sequence);
          Rocksdb_ffi.DB.write t.db batch;
          Rocksdb_ffi.WriteBatch.destroy batch;
          Appended { sequence = t.global_sequence; actor_sequence = actor_seq }
    )

  let append_batch t ~actor_id ~events ?expected_sequence
                   ?(metadata=[]) () =
    with_lock t (fun () ->
      let current_seq = get_actor_sequence t actor_id
                        |> Option.value ~default:0L in
      match expected_sequence with
      | Some expected when expected <> current_seq ->
          ConcurrencyConflict { expected; actual = current_seq }
      | _ ->
          if events = [] then
            Appended { sequence = t.global_sequence; actor_sequence = current_seq }
          else begin
            let batch = Rocksdb_ffi.WriteBatch.create () in
            let final_actor_seq = List.fold_left (fun actor_seq (event_type, payload) ->
              let actor_seq = Int64.add actor_seq 1L in
              t.global_sequence <- Int64.add t.global_sequence 1L;
              let record = {
                sequence = t.global_sequence;
                actor_id;
                actor_sequence = actor_seq;
                event_type;
                payload;
                timestamp = Unix.gettimeofday ();
                metadata;
              } in
              Rocksdb_ffi.WriteBatch.put batch
                ~key:(event_key actor_id actor_seq)
                ~value:(serialize_event_record record);
              actor_seq
            ) current_seq events in
            Rocksdb_ffi.WriteBatch.put batch
              ~key:(seqno_key actor_id)
              ~value:(serialize_int64 final_actor_seq);
            Rocksdb_ffi.WriteBatch.put batch
              ~key:global_seqno_key
              ~value:(serialize_int64 t.global_sequence);
            Rocksdb_ffi.DB.write t.db batch;
            Rocksdb_ffi.WriteBatch.destroy batch;
            Appended {
              sequence = t.global_sequence;
              actor_sequence = final_actor_seq
            }
          end
    )

  let read_from t ~actor_id ~from_sequence ?limit () =
    with_lock t (fun () ->
      try
        let prefix = Printf.sprintf "events:%s:" actor_id in
        let start_key = event_key actor_id from_sequence in
        let results = ref [] in
        let count = ref 0 in
        let should_stop = ref false in
        let iter = Rocksdb_ffi.DB.create_iterator t.db in
        Rocksdb_ffi.Iterator.seek iter start_key;
        while Rocksdb_ffi.Iterator.is_valid iter && not !should_stop do
          let key = Rocksdb_ffi.Iterator.key iter in
          if String.length key >= String.length prefix &&
             String.sub key 0 (String.length prefix) = prefix then begin
            let value = Rocksdb_ffi.Iterator.value iter in
            let record = deserialize_event_record value in
            results := record :: !results;
            count := !count + 1;
            (match limit with
             | Some n when !count >= n -> should_stop := true
             | _ -> ());
            if not !should_stop then Rocksdb_ffi.Iterator.next iter
          end else
            should_stop := true
        done;
        Rocksdb_ffi.Iterator.destroy iter;
        Events (List.rev !results)
      with e ->
        ReadError (Printexc.to_string e)
    )

  let read_all t ~actor_id =
    read_from t ~actor_id ~from_sequence:1L ()

  let get_latest_sequence t ~actor_id =
    with_lock t (fun () ->
      get_actor_sequence t actor_id
    )

  let stats t =
    with_lock t (fun () ->
      let actors = Hashtbl.create 64 in
      let event_count = ref 0 in
      let iter = Rocksdb_ffi.DB.create_iterator t.db in
      Rocksdb_ffi.Iterator.seek_to_first iter;
      while Rocksdb_ffi.Iterator.is_valid iter do
        let key = Rocksdb_ffi.Iterator.key iter in
        if String.length key > 7 && String.sub key 0 7 = "events:" then begin
          incr event_count;
          let rest = String.sub key 7 (String.length key - 7) in
          (match String.index_opt rest ':' with
           | Some idx ->
               let actor_id = String.sub rest 0 idx in
               Hashtbl.replace actors actor_id ()
           | None -> ())
        end;
        Rocksdb_ffi.Iterator.next iter
      done;
      Rocksdb_ffi.Iterator.destroy iter;
      [
        ("backend", 1);  (* 1 = RocksDB *)
        ("actors", Hashtbl.length actors);
        ("events", !event_count);
        ("global_sequence", Int64.to_int t.global_sequence);
      ]
    )

  let close t =
    Rocksdb_ffi.DB.close t.db
end

(* ============================================
   Event Store Factory
   ============================================ *)

type backend = InMemory | RocksDB

let create_store = function
  | InMemory -> (module InMemoryStore : EVENT_STORE)
  | RocksDB -> (module RocksDBStore : EVENT_STORE)
