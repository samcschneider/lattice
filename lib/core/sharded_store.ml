(** Sharded Event Store for distributed actor systems

    Architecture:
    - Events organized by shard (hash of actor_id)
    - Each stream has HLC-ordered events (no global sequence)
    - Single node owns writes for a shard (single-writer principle)
    - Async replication to follower nodes for redundancy

    Key schema per shard's RocksDB:
    - stream:{actor_id}:{hlc_hex} -> event payload
    - meta:{actor_id}:head -> latest HLC for stream
    - meta:{actor_id}:snapshot -> latest snapshot HLC
    - shard:info -> shard metadata (id, role, peers)
*)

module Hlc = Hlc

(* ============================================
   Types
   ============================================ *)

type node_id = int
type shard_id = int

type shard_role =
  | Primary      (* Accepts writes, replicates to followers *)
  | Follower     (* Receives replicated events, can serve reads *)
  | Recovering   (* Catching up from another node *)

type event_record = {
  stream_id: string;        (* actor_id *)
  hlc: Hlc.t;               (* hybrid logical clock timestamp *)
  event_type: string;
  payload: bytes;
  metadata: (string * string) list;
}

type append_result =
  | Appended of { hlc: Hlc.t }
  | NotPrimary of { primary_node: node_id }
  | StreamConflict of { expected_hlc: Hlc.t; actual_hlc: Hlc.t }
  | StoreError of string

type read_result =
  | Events of event_record list
  | ReadError of string

type replication_entry = {
  stream_id: string;
  hlc: Hlc.t;
  event_type: string;
  payload: bytes;
  metadata: (string * string) list;
}

(* ============================================
   Durability configuration
   ============================================ *)

type ack_level =
  | AckOne       (* Leader only - fastest, least durable *)
  | AckMajority  (* Majority of replicas - balanced *)
  | AckAll       (* All replicas - slowest, most durable *)

type durability_level =
  | Paranoid     (* fsync + batch=1 + acks=all *)
  | Strong       (* fsync + batch=100 + acks=majority *)
  | Default      (* fsync + batch=100 + acks=one *)
  | Throughput   (* no fsync + batch=1000 + acks=majority *)
  | Unsafe       (* no fsync + batch=1000 + acks=one *)

type durability_config = {
  fsync: bool;              (* fsync after each batch *)
  batch_size: int;          (* max events per batch before flush *)
  batch_timeout_ms: int;    (* max wait time for batch to fill *)
  ack_level: ack_level;     (* replication acknowledgment level *)
  min_replicas: int;        (* min replicas for ack=all *)
}

let durability_of_level = function
  | Paranoid -> {
      fsync = true;
      batch_size = 1;
      batch_timeout_ms = 0;
      ack_level = AckAll;
      min_replicas = 3;
    }
  | Strong -> {
      fsync = true;
      batch_size = 100;
      batch_timeout_ms = 10;
      ack_level = AckMajority;
      min_replicas = 2;
    }
  | Default -> {
      fsync = true;
      batch_size = 100;
      batch_timeout_ms = 10;
      ack_level = AckOne;
      min_replicas = 1;
    }
  | Throughput -> {
      fsync = false;
      batch_size = 1000;
      batch_timeout_ms = 5;
      ack_level = AckMajority;
      min_replicas = 2;
    }
  | Unsafe -> {
      fsync = false;
      batch_size = 1000;
      batch_timeout_ms = 5;
      ack_level = AckOne;
      min_replicas = 1;
    }

let string_of_durability_level = function
  | Paranoid -> "Paranoid"
  | Strong -> "Strong"
  | Default -> "Default"
  | Throughput -> "Throughput"
  | Unsafe -> "Unsafe"

(* ============================================
   Shard configuration
   ============================================ *)

module ShardConfig = struct
  type t = {
    total_shards: int;          (* power of 2, e.g., 256, 1024 *)
    replication_factor: int;    (* number of copies, e.g., 3 *)
  }

  let default = {
    total_shards = 256;
    replication_factor = 3;
  }

  (* Hash actor_id to shard *)
  let shard_for_actor config actor_id =
    let hash = Hashtbl.hash actor_id in
    hash land (config.total_shards - 1)
end

(* ============================================
   Shard Store Interface
   ============================================ *)

module type SHARD_STORE = sig
  type t

  val open_shard : path:string -> shard_id:shard_id -> node_id:node_id
    -> ?durability:durability_level -> unit -> t

  (** Append event to a stream (only if primary) *)
  val append : t
    -> stream_id:string
    -> event_type:string
    -> payload:bytes
    -> ?expected_hlc:Hlc.t option  (* optimistic concurrency *)
    -> ?metadata:(string * string) list
    -> unit
    -> append_result

  (** Append batch of events atomically *)
  val append_batch : t
    -> stream_id:string
    -> events:(string * bytes) list
    -> ?expected_hlc:Hlc.t option
    -> ?metadata:(string * string) list
    -> unit
    -> append_result

  (** Bulk append events for multiple streams in a single write *)
  val bulk_append : t
    -> stream_events:(string * (string * bytes) list) list
    -> ?metadata:(string * string) list
    -> unit
    -> append_result

  (** Read events from a stream starting after given HLC *)
  val read_stream : t
    -> stream_id:string
    -> ?after_hlc:Hlc.t
    -> ?limit:int
    -> unit
    -> read_result

  (** Get the latest HLC for a stream *)
  val get_stream_head : t -> stream_id:string -> Hlc.t option

  (** Apply replicated event from primary (used by followers) *)
  val apply_replication : t -> replication_entry -> (unit, string) result

  (** Get events for replication (used by primary) *)
  val get_replication_batch : t
    -> stream_id:string
    -> after_hlc:Hlc.t
    -> limit:int
    -> replication_entry list

  (** Shard management *)
  val get_role : t -> shard_role
  val set_role : t -> shard_role -> unit
  val get_shard_id : t -> shard_id
  val get_node_id : t -> node_id
  val get_durability : t -> durability_config

  val close : t -> unit
end

(* ============================================
   RocksDB-backed Shard Store
   ============================================ *)

module RocksDBShardStore : SHARD_STORE = struct
  type t = {
    db: Rocksdb_ffi.DB.t;
    shard_id: shard_id;
    node_id: node_id;
    mutable role: shard_role;
    clock: Hlc.clock;
    durability: durability_config;
    lock: Mutex.t;
  }

  (* Key construction *)
  let stream_key stream_id hlc =
    Printf.sprintf "stream:%s:%s" stream_id (Hlc.to_hex hlc)

  let head_key stream_id =
    Printf.sprintf "meta:%s:head" stream_id

  let _snapshot_key stream_id =
    Printf.sprintf "meta:%s:snapshot" stream_id

  (* Serialization *)
  let serialize_event r =
    let buf = Buffer.create 256 in
    (* event_type length + data *)
    Buffer.add_int32_le buf (Int32.of_int (String.length r.event_type));
    Buffer.add_string buf r.event_type;
    (* payload length + data *)
    Buffer.add_int32_le buf (Int32.of_int (Bytes.length r.payload));
    Buffer.add_bytes buf r.payload;
    (* metadata count *)
    Buffer.add_int32_le buf (Int32.of_int (List.length r.metadata));
    List.iter (fun (k, v) ->
      Buffer.add_int32_le buf (Int32.of_int (String.length k));
      Buffer.add_string buf k;
      Buffer.add_int32_le buf (Int32.of_int (String.length v));
      Buffer.add_string buf v;
    ) r.metadata;
    Buffer.contents buf

  let deserialize_event ~stream_id ~hlc data : event_record =
    let pos = ref 0 in
    let read_int32 () =
      let v = Bytes.get_int32_le (Bytes.of_string data) !pos in
      pos := !pos + 4;
      Int32.to_int v
    in
    let read_string len =
      let s = String.sub data !pos len in
      pos := !pos + len;
      s
    in
    let event_type_len = read_int32 () in
    let event_type = read_string event_type_len in
    let payload_len = read_int32 () in
    let payload = Bytes.of_string (read_string payload_len) in
    let meta_count = read_int32 () in
    let metadata = List.init meta_count (fun _ ->
      let k_len = read_int32 () in
      let k = read_string k_len in
      let v_len = read_int32 () in
      let v = read_string v_len in
      (k, v)
    ) in
    { stream_id; hlc; event_type; payload; metadata }

  let serialize_hlc hlc =
    let buf = Bytes.create 8 in
    Bytes.set_int64_le buf 0 (Hlc.to_int64 hlc);
    Bytes.to_string buf

  let deserialize_hlc ~node_id data =
    Hlc.of_int64 ~node_id (Bytes.get_int64_le (Bytes.of_string data) 0)

  let with_lock t f =
    Mutex.lock t.lock;
    match f () with
    | result -> Mutex.unlock t.lock; result
    | exception e -> Mutex.unlock t.lock; raise e

  let open_shard ~path ~shard_id ~node_id ?(durability=Default) () =
    let config = durability_of_level durability in
    let db = Rocksdb_ffi.DB.open_db ~create_if_missing:true ~sync:config.fsync path in
    let clock = Hlc.create_clock ~node_id () in
    {
      db;
      shard_id;
      node_id;
      role = Primary;  (* default, should be set by cluster manager *)
      clock;
      durability = config;
      lock = Mutex.create ();
    }

  let get_durability t = t.durability

  let get_stream_head_internal t stream_id =
    match Rocksdb_ffi.DB.get t.db ~key:(head_key stream_id) with
    | Some data -> Some (deserialize_hlc ~node_id:t.node_id data)
    | None -> None

  let get_stream_head t ~stream_id =
    with_lock t (fun () -> get_stream_head_internal t stream_id)

  let append t ~stream_id ~event_type ~payload
             ?(expected_hlc=None) ?(metadata=[]) () =
    with_lock t (fun () ->
      (* Check we're primary *)
      match t.role with
      | Follower | Recovering ->
          NotPrimary { primary_node = -1 }  (* caller should look up actual primary *)
      | Primary ->
          (* Check optimistic concurrency *)
          let current_head = get_stream_head_internal t stream_id in
          (match expected_hlc, current_head with
           | Some expected, Some actual when not (Hlc.equal expected actual) ->
               StreamConflict { expected_hlc = expected; actual_hlc = actual }
           | Some expected, None when not (Hlc.equal expected (Hlc.of_int64 0L)) ->
               StreamConflict { expected_hlc = expected;
                               actual_hlc = Hlc.of_int64 0L }
           | _ ->
               (* Generate HLC timestamp *)
               let hlc = Hlc.tick t.clock in
               let record = { stream_id; hlc; event_type; payload; metadata } in

               (* Write atomically *)
               let batch = Rocksdb_ffi.WriteBatch.create () in
               Rocksdb_ffi.WriteBatch.put batch
                 ~key:(stream_key stream_id hlc)
                 ~value:(serialize_event record);
               Rocksdb_ffi.WriteBatch.put batch
                 ~key:(head_key stream_id)
                 ~value:(serialize_hlc hlc);
               Rocksdb_ffi.DB.write t.db batch;
               Rocksdb_ffi.WriteBatch.destroy batch;

               Appended { hlc })
    )

  let append_batch t ~stream_id ~events ?(expected_hlc=None) ?(metadata=[]) () =
    with_lock t (fun () ->
      match t.role with
      | Follower | Recovering ->
          NotPrimary { primary_node = -1 }
      | Primary ->
          let current_head = get_stream_head_internal t stream_id in
          (match expected_hlc, current_head with
           | Some expected, Some actual when not (Hlc.equal expected actual) ->
               StreamConflict { expected_hlc = expected; actual_hlc = actual }
           | Some expected, None when not (Hlc.equal expected (Hlc.of_int64 0L)) ->
               StreamConflict { expected_hlc = expected;
                               actual_hlc = Hlc.of_int64 0L }
           | _ ->
               if events = [] then
                 Appended { hlc = Option.value current_head
                              ~default:(Hlc.of_int64 0L) }
               else begin
                 let batch = Rocksdb_ffi.WriteBatch.create () in
                 let final_hlc = List.fold_left (fun _prev_hlc (event_type, payload) ->
                   let hlc = Hlc.tick t.clock in
                   let record = { stream_id; hlc; event_type; payload; metadata } in
                   Rocksdb_ffi.WriteBatch.put batch
                     ~key:(stream_key stream_id hlc)
                     ~value:(serialize_event record);
                   hlc
                 ) (Hlc.of_int64 0L) events in

                 Rocksdb_ffi.WriteBatch.put batch
                   ~key:(head_key stream_id)
                   ~value:(serialize_hlc final_hlc);
                 Rocksdb_ffi.DB.write t.db batch;
                 Rocksdb_ffi.WriteBatch.destroy batch;

                 Appended { hlc = final_hlc }
               end)
    )

  (** Bulk append events for multiple streams in a single RocksDB write.
      Takes a list of (stream_id, events) pairs and writes them all atomically.
      Does NOT update stream heads - caller is responsible for that if needed.
      This is optimized for high-throughput scenarios like counter increments. *)
  let bulk_append t ~stream_events ?(metadata=[]) () =
    with_lock t (fun () ->
      match t.role with
      | Follower | Recovering ->
          NotPrimary { primary_node = -1 }
      | Primary ->
          if stream_events = [] then
            Appended { hlc = Hlc.of_int64 0L }
          else begin
            let batch = Rocksdb_ffi.WriteBatch.create () in
            let final_hlc = ref (Hlc.of_int64 0L) in

            List.iter (fun (stream_id, events) ->
              List.iter (fun (event_type, payload) ->
                let hlc = Hlc.tick t.clock in
                let record = { stream_id; hlc; event_type; payload; metadata } in
                Rocksdb_ffi.WriteBatch.put batch
                  ~key:(stream_key stream_id hlc)
                  ~value:(serialize_event record);
                final_hlc := hlc
              ) events
            ) stream_events;

            Rocksdb_ffi.DB.write t.db batch;
            Rocksdb_ffi.WriteBatch.destroy batch;

            Appended { hlc = !final_hlc }
          end
    )

  let read_stream t ~stream_id ?after_hlc ?(limit=1000) () =
    with_lock t (fun () ->
      try
        let prefix = Printf.sprintf "stream:%s:" stream_id in
        let start_key = match after_hlc with
          | Some hlc ->
              (* Start just after the given HLC *)
              let next_hlc = { hlc with Hlc.logical = hlc.Hlc.logical + 1 } in
              stream_key stream_id next_hlc
          | None ->
              prefix
        in

        let results = ref [] in
        let count = ref 0 in
        let iter = Rocksdb_ffi.DB.create_iterator t.db in
        Rocksdb_ffi.Iterator.seek iter start_key;

        while Rocksdb_ffi.Iterator.is_valid iter && !count < limit do
          let key = Rocksdb_ffi.Iterator.key iter in
          if String.length key >= String.length prefix &&
             String.sub key 0 (String.length prefix) = prefix then begin
            (* Extract HLC from key *)
            let hlc_hex = String.sub key (String.length prefix)
                            (String.length key - String.length prefix) in
            let hlc = Hlc.of_hex ~node_id:t.node_id hlc_hex in
            let value = Rocksdb_ffi.Iterator.value iter in
            let record = deserialize_event ~stream_id ~hlc value in
            results := record :: !results;
            incr count;
            Rocksdb_ffi.Iterator.next iter
          end else begin
            (* Past our prefix, stop *)
            Rocksdb_ffi.Iterator.destroy iter;
            raise Exit
          end
        done;
        Rocksdb_ffi.Iterator.destroy iter;
        Events (List.rev !results)
      with
      | Exit -> Events (List.rev [])
      | e -> ReadError (Printexc.to_string e)
    )

  let apply_replication t entry =
    with_lock t (fun () ->
      (* Update clock with remote timestamp *)
      let _ = Hlc.receive t.clock entry.hlc in

      let record = {
        stream_id = entry.stream_id;
        hlc = entry.hlc;
        event_type = entry.event_type;
        payload = entry.payload;
        metadata = entry.metadata;
      } in

      let batch = Rocksdb_ffi.WriteBatch.create () in
      Rocksdb_ffi.WriteBatch.put batch
        ~key:(stream_key entry.stream_id entry.hlc)
        ~value:(serialize_event record);

      (* Update head if this is newer *)
      let current_head = get_stream_head_internal t entry.stream_id in
      let should_update = match current_head with
        | None -> true
        | Some h -> Hlc.gt entry.hlc h
      in
      if should_update then
        Rocksdb_ffi.WriteBatch.put batch
          ~key:(head_key entry.stream_id)
          ~value:(serialize_hlc entry.hlc);

      Rocksdb_ffi.DB.write t.db batch;
      Rocksdb_ffi.WriteBatch.destroy batch;
      Ok ()
    )

  let get_replication_batch t ~stream_id ~after_hlc ~limit : replication_entry list =
    match read_stream t ~stream_id ~after_hlc ~limit () with
    | Events records ->
        List.map (fun (r : event_record) : replication_entry -> {
          stream_id = r.stream_id;
          hlc = r.hlc;
          event_type = r.event_type;
          payload = r.payload;
          metadata = r.metadata;
        }) records
    | ReadError _ -> []

  let get_role t = t.role
  let set_role t role = t.role <- role
  let get_shard_id t = t.shard_id
  let get_node_id t = t.node_id

  let close t = Rocksdb_ffi.DB.close t.db
end

(* ============================================
   Cluster-aware Store Manager
   ============================================ *)

module ShardManager = struct
  type t = {
    node_id: node_id;
    config: ShardConfig.t;
    shards: (shard_id, (module SHARD_STORE with type t = RocksDBShardStore.t) * RocksDBShardStore.t) Hashtbl.t;
    base_path: string;
    durability: durability_level;
    lock: Mutex.t;
  }

  let rec mkdir_p path =
    if not (Sys.file_exists path) then begin
      mkdir_p (Filename.dirname path);
      Unix.mkdir path 0o755
    end

  let create ~node_id ~base_path ?(config=ShardConfig.default) ?(durability=Default) () =
    mkdir_p base_path;
    {
      node_id;
      config;
      shards = Hashtbl.create 64;
      base_path;
      durability;
      lock = Mutex.create ();
    }

  let get_or_open_shard t shard_id =
    Mutex.lock t.lock;
    let result =
      match Hashtbl.find_opt t.shards shard_id with
      | Some (m, s) -> (m, s)
      | None ->
          let path = Printf.sprintf "%s/shard-%04d" t.base_path shard_id in
          mkdir_p (Filename.dirname path);
          let store = RocksDBShardStore.open_shard
            ~path ~shard_id ~node_id:t.node_id ~durability:t.durability () in
          let m = (module RocksDBShardStore : SHARD_STORE
                    with type t = RocksDBShardStore.t) in
          Hashtbl.replace t.shards shard_id (m, store);
          (m, store)
    in
    Mutex.unlock t.lock;
    result

  let shard_for_actor t actor_id =
    ShardConfig.shard_for_actor t.config actor_id

  let get_store_for_actor t actor_id =
    let shard_id = shard_for_actor t actor_id in
    get_or_open_shard t shard_id

  let close_all t =
    Mutex.lock t.lock;
    Hashtbl.iter (fun _ (_, store) ->
      RocksDBShardStore.close store
    ) t.shards;
    Hashtbl.clear t.shards;
    Mutex.unlock t.lock
end
