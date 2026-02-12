(** WAL Store - SHARD_STORE implementation with WAL-first architecture

    Write path:
      1. Check role (must be Primary)
      2. Tick HLC clock
      3. Write to WAL (blocks until sync)
      4. Add to memory buffer
      5. Return Appended { hlc }
      6. [Background] Flush buffer to RocksDB periodically

    Read path:
      1. Get flushed_up_to HLC from buffer
      2. If after_hlc < flushed_up_to: read from RocksDB
      3. Read unflushed events from memory buffer
      4. Merge by HLC, deduplicate
      5. Return combined result

    Recovery:
      1. Open RocksDB, read checkpoint HLC
      2. Scan WAL directory for segments
      3. Replay segments after checkpoint
      4. Rebuild memory buffer
      5. Resume normal operation
*)

open Sharded_store

module WALShardStore = struct
  type t = {
    db: Rocksdb_ffi.DB.t;
    shard_id: shard_id;
    node_id: node_id;
    mutable role: shard_role;
    clock: Hlc.clock;
    durability: durability_config;
    wal_writer: Wal_writer.t;
    buffer: Wal_buffer.t;
    base_path: string;
    lock: Mutex.t;
    mutable flush_thread: Thread.t option;
    mutable running: bool;
  }

  (* Key construction (same as RocksDBShardStore) *)
  let stream_key stream_id hlc =
    Printf.sprintf "stream:%s:%s" stream_id (Hlc.to_hex hlc)

  let head_key stream_id =
    Printf.sprintf "meta:%s:head" stream_id

  let checkpoint_key = "wal:checkpoint"

  (* Serialization (same as RocksDBShardStore) *)
  let serialize_event (r : event_record) =
    let buf = Buffer.create 256 in
    Buffer.add_int32_le buf (Int32.of_int (String.length r.event_type));
    Buffer.add_string buf r.event_type;
    Buffer.add_int32_le buf (Int32.of_int (Bytes.length r.payload));
    Buffer.add_bytes buf r.payload;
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

  (* Create directory if needed *)
  let rec mkdir_p path =
    if not (Sys.file_exists path) then begin
      mkdir_p (Filename.dirname path);
      try Unix.mkdir path 0o755 with Unix.Unix_error (Unix.EEXIST, _, _) -> ()
    end

  (* Convert durability level to WAL writer config *)
  let wal_config_of_durability d =
    let sync_mode = if d.fsync then Wal_segment.Fsync else Wal_segment.None_ in
    {
      Wal_writer.segment_max_bytes = Int64.mul (Int64.mul 64L 1024L) 1024L;
      batch_max_events = d.batch_size;
      batch_max_wait_ms = d.batch_timeout_ms;
      sync_mode;
    }

  (* Background flush thread — flushes continuously when buffer has data,
     sleeps briefly when idle. *)
  let flush_thread_fn t =
    let batch_size = 50000 in

    while t.running do
      if Wal_buffer.is_empty t.buffer then
        Thread.delay 0.05  (* 50ms idle sleep *)
      else begin
        let to_flush = Wal_buffer.drain_up_to t.buffer ~limit:batch_size in
        if to_flush = [] then Thread.delay 0.01
        else begin
          (* Build WriteBatch without holding the WAL store lock — all
             inputs (to_flush) are local and RocksDB is thread-safe. *)
          let batch = Rocksdb_ffi.WriteBatch.create () in
          let max_hlc = ref None in

          (* Track max HLC per stream for head updates *)
          let stream_heads = Hashtbl.create 16 in
          List.iter (fun (ev : Wal_buffer.buffered_event) ->
            let record = Wal_entry.to_event_record ev.entry in
            (* Write event to RocksDB *)
            Rocksdb_ffi.WriteBatch.put batch
              ~key:(stream_key record.stream_id record.hlc)
              ~value:(serialize_event record);
            (* Track max HLC per stream *)
            let cur_max = Hashtbl.find_opt stream_heads record.stream_id in
            (match cur_max with
             | None -> Hashtbl.replace stream_heads record.stream_id record.hlc
             | Some prev when Hlc.gt record.hlc prev ->
                 Hashtbl.replace stream_heads record.stream_id record.hlc
             | Some _ -> ());
            (* Track global max HLC *)
            max_hlc := match !max_hlc with
              | None -> Some record.hlc
              | Some prev when Hlc.gt record.hlc prev -> Some record.hlc
              | Some _ -> !max_hlc
          ) to_flush;
          (* Write head keys with max HLC per stream *)
          Hashtbl.iter (fun stream_id hlc ->
            Rocksdb_ffi.WriteBatch.put batch
              ~key:(head_key stream_id)
              ~value:(serialize_hlc hlc)
          ) stream_heads;

          (* Update checkpoint with max HLC *)
          (match !max_hlc with
           | Some hlc ->
               Rocksdb_ffi.WriteBatch.put batch
                 ~key:checkpoint_key
                 ~value:(serialize_hlc hlc)
           | None -> ());

          (* RocksDB is internally thread-safe — no need for t.lock here.
             The flush thread only touches t.db; the produce path only
             touches t.wal_writer and t.clock. Holding t.lock here would
             block the produce path for the duration of each RocksDB write. *)
          Rocksdb_ffi.DB.write t.db batch;
          Rocksdb_ffi.WriteBatch.destroy batch;

          (* Mark as flushed in buffer (uses buffer's own lock) *)
          (match !max_hlc with
           | Some hlc -> ignore (Wal_buffer.mark_flushed t.buffer ~up_to_hlc:hlc)
           | None -> ())
        end
      end
    done

  (* Get checkpoint HLC from RocksDB *)
  let get_checkpoint t =
    match Rocksdb_ffi.DB.get t.db ~key:checkpoint_key with
    | Some data -> Some (deserialize_hlc ~node_id:t.node_id data)
    | None -> None

  (* Recovery: replay WAL from checkpoint *)
  let recover t =
    let checkpoint = get_checkpoint t in
    Wal_writer.iter_from ~node_id:t.node_id t.wal_writer
      ~after_hlc:(Option.value checkpoint ~default:(Hlc.of_int64 0L))
      (fun entry offset ->
        Wal_buffer.add t.buffer ~entry ~wal_offset:offset;
        true  (* continue *)
      )

  let open_shard ~path ~shard_id ~node_id ?(durability=Default) () =
    let config = durability_of_level durability in
    mkdir_p path;

    (* Open RocksDB *)
    let db_path = Filename.concat path "db" in
    mkdir_p db_path;
    let db = Rocksdb_ffi.DB.open_db ~create_if_missing:true ~sync:false db_path in

    (* Create WAL writer *)
    let wal_path = Filename.concat path "wal" in
    let wal_config = wal_config_of_durability config in
    let wal_writer = Wal_writer.recover ~dir:wal_path ~shard_id ~config:wal_config () in

    let clock = Hlc.create_clock ~node_id () in

    let t = {
      db;
      shard_id;
      node_id;
      role = Primary;
      clock;
      durability = config;
      wal_writer;
      buffer = Wal_buffer.create ();
      base_path = path;
      lock = Mutex.create ();
      flush_thread = None;
      running = true;
    } in

    (* Recover from WAL *)
    recover t;

    (* Start background flush thread *)
    t.flush_thread <- Some (Thread.create flush_thread_fn t);

    t

  let get_durability t = t.durability

  let get_wal_writer t = t.wal_writer [@@ocaml.warning "-32"]

  let get_shard_id t = t.shard_id [@@ocaml.warning "-32"]

  let get_stream_head_internal t stream_id =
    (* Check buffer first *)
    match Wal_buffer.get_stream_head t.buffer ~stream_id with
    | Some hlc -> Some hlc
    | None ->
        (* Fall back to RocksDB *)
        match Rocksdb_ffi.DB.get t.db ~key:(head_key stream_id) with
        | Some data -> Some (deserialize_hlc ~node_id:t.node_id data)
        | None -> None

  let get_stream_head t ~stream_id =
    with_lock t (fun () -> get_stream_head_internal t stream_id)

  let append t ~stream_id ~event_type ~payload
             ?(expected_hlc=None) ?(metadata=[]) () =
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
               (* Tick clock *)
               let hlc = Hlc.tick t.clock in

               (* Create WAL entry *)
               let entry : Wal_entry.t = {
                 hlc;
                 flags = Wal_entry.Flags.single;
                 stream_id;
                 event_type;
                 payload;
                 metadata;
               } in

               (* Write to WAL (blocks until synced) *)
               let wal_offset = Wal_writer.write t.wal_writer entry in

               (* Add to memory buffer *)
               Wal_buffer.add t.buffer ~entry ~wal_offset;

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
                 let num_events = List.length events in

                 (* Create WAL entries with batch flags *)
                 let entries = List.mapi (fun i (event_type, payload) ->
                   let hlc = Hlc.tick t.clock in
                   let flags =
                     if num_events = 1 then Wal_entry.Flags.single
                     else if i = 0 then Wal_entry.Flags.batch_start
                     else if i = num_events - 1 then Wal_entry.Flags.batch_end
                     else Wal_entry.Flags.normal
                   in
                   ({ Wal_entry.hlc; flags; stream_id; event_type; payload; metadata } : Wal_entry.t)
                 ) events in

                 (* Write batch to WAL *)
                 let offsets = Wal_writer.write_batch t.wal_writer entries in

                 (* Add to memory buffer - use batch add for efficiency *)
                 let pairs = List.map2 (fun entry offset -> (entry, offset)) entries offsets in
                 Wal_buffer.add_batch t.buffer pairs;

                 let final_hlc = (List.hd (List.rev entries)).hlc in
                 Appended { hlc = final_hlc }
               end)
    )

  (** Append batch returning all individual HLCs (for Kafka offset tracking).
      ~queue_only:true skips the by_stream buffer index — use when caller
      has a separate read cache (e.g., ring buffer). *)
  let append_batch_hlcs t ~stream_id ~events ?(metadata=[]) ?(queue_only=false) () =
    with_lock t (fun () ->
      match t.role with
      | Follower | Recovering -> []
      | Primary ->
          if events = [] then []
          else begin
            let num_events = List.length events in
            let entries = List.mapi (fun i (event_type, payload) ->
              let hlc = Hlc.tick t.clock in
              let flags =
                if num_events = 1 then Wal_entry.Flags.single
                else if i = 0 then Wal_entry.Flags.batch_start
                else if i = num_events - 1 then Wal_entry.Flags.batch_end
                else Wal_entry.Flags.normal
              in
              ({ Wal_entry.hlc; flags; stream_id; event_type; payload; metadata } : Wal_entry.t)
            ) events in
            let offsets = Wal_writer.write_batch t.wal_writer entries in
            let pairs = List.map2 (fun entry offset -> (entry, offset)) entries offsets in
            if queue_only then
              Wal_buffer.add_batch_queue_only t.buffer pairs
            else
              Wal_buffer.add_batch t.buffer pairs;
            List.map (fun (e : Wal_entry.t) -> e.hlc) entries
          end)

  (** Bulk append events for multiple streams in a single WAL write.
      Uses Wal_writer.write_batch for efficient batching. *)
  let bulk_append t ~stream_events ?(metadata=[]) () =
    with_lock t (fun () ->
      match t.role with
      | Follower | Recovering ->
          NotPrimary { primary_node = -1 }
      | Primary ->
          if stream_events = [] then
            Appended { hlc = Hlc.of_int64 0L }
          else begin
            (* Build all entries first *)
            let entries = List.concat_map (fun (stream_id, events) ->
              List.map (fun (event_type, payload) ->
                let hlc = Hlc.tick t.clock in
                { Wal_entry.hlc; flags = Wal_entry.Flags.single;
                  stream_id; event_type; payload; metadata }
              ) events
            ) stream_events in

            (* Write all entries in one batch to WAL *)
            let offsets = Wal_writer.write_batch t.wal_writer entries in

            (* Add to buffer *)
            Wal_buffer.add_batch t.buffer (List.combine entries offsets);

            (* Return final HLC *)
            let final_hlc = (List.hd (List.rev entries)).hlc in
            Appended { hlc = final_hlc }
          end
    )

  let read_stream t ~stream_id ?after_hlc ?(limit=1000) () =
    with_lock t (fun () ->
      try
        let flushed_up_to = Wal_buffer.flushed_up_to t.buffer in

        (* Determine what to read from RocksDB vs buffer *)
        let need_rocks = match after_hlc, flushed_up_to with
          | None, _ -> true
          | Some _, None -> true  (* nothing flushed yet, but might have old data *)
          | Some after, Some flushed -> Hlc.lt after flushed
        in

        (* Read from RocksDB if needed *)
        let rocks_events =
          if need_rocks then begin
            let prefix = Printf.sprintf "stream:%s:" stream_id in
            let start_key = match after_hlc with
              | Some hlc ->
                  let next_hlc = { hlc with Hlc.logical = hlc.Hlc.logical + 1 } in
                  stream_key stream_id next_hlc
              | None -> prefix
            in

            let results = ref [] in
            let count = ref 0 in
            let iter = Rocksdb_ffi.DB.create_iterator t.db in
            Rocksdb_ffi.Iterator.seek iter start_key;

            let done_iterating = ref false in
            while Rocksdb_ffi.Iterator.is_valid iter && !count < limit && not !done_iterating do
              let key = Rocksdb_ffi.Iterator.key iter in
              if String.length key >= String.length prefix &&
                 String.sub key 0 (String.length prefix) = prefix then begin
                let hlc_hex = String.sub key (String.length prefix)
                                (String.length key - String.length prefix) in
                let hlc = Hlc.of_hex ~node_id:t.node_id hlc_hex in
                (* Only include if before or equal to flushed_up_to (to avoid duplicates) *)
                (* Compare packed int64 to ignore node_id differences *)
                let include_it = match flushed_up_to with
                  | None -> true
                  | Some flushed -> Hlc.to_int64 hlc <= Hlc.to_int64 flushed
                in
                if include_it then begin
                  let value = Rocksdb_ffi.Iterator.value iter in
                  let record = deserialize_event ~stream_id ~hlc value in
                  results := record :: !results;
                  incr count
                end;
                Rocksdb_ffi.Iterator.next iter
              end else begin
                (* Prefix no longer matches, done with this stream *)
                done_iterating := true
              end
            done;
            Rocksdb_ffi.Iterator.destroy iter;
            List.rev !results
          end else []
        in

        (* Read from buffer *)
        let remaining_limit = limit - List.length rocks_events in
        let buffer_events : event_record list =
          if remaining_limit > 0 then
            Wal_buffer.query_stream t.buffer ~stream_id ?after_hlc ~limit:remaining_limit ()
          else []
        in

        (* Merge and deduplicate by HLC *)
        let all_events : event_record list = rocks_events @ buffer_events in
        let seen = Hashtbl.create 64 in
        let deduped : event_record list = List.filter (fun (e : event_record) ->
          let key = Hlc.to_int64 e.hlc in
          if Hashtbl.mem seen key then false
          else begin
            Hashtbl.add seen key ();
            true
          end
        ) all_events in

        (* Sort by HLC and limit *)
        let sorted : event_record list = List.sort (fun (a : event_record) (b : event_record) ->
          Hlc.compare a.hlc b.hlc
        ) deduped in
        let limited : event_record list =
          let rec take n acc = function
            | [] -> List.rev acc
            | _ when n <= 0 -> List.rev acc
            | x :: xs -> take (n - 1) (x :: acc) xs
          in
          take limit [] sorted
        in

        Events limited
      with
      | Exit -> Events []
      | e -> ReadError (Printexc.to_string e)
    )

  let apply_replication t entry =
    with_lock t (fun () ->
      (* Update clock with remote timestamp *)
      let _ = Hlc.receive t.clock entry.hlc in

      (* Create WAL entry *)
      let wal_entry : Wal_entry.t = {
        hlc = entry.hlc;
        flags = Wal_entry.Flags.single;
        stream_id = entry.stream_id;
        event_type = entry.event_type;
        payload = entry.payload;
        metadata = entry.metadata;
      } in

      (* Write to WAL *)
      let wal_offset = Wal_writer.write t.wal_writer wal_entry in

      (* Add to buffer *)
      Wal_buffer.add t.buffer ~entry:wal_entry ~wal_offset;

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

  (** Fast batch read by exact HLC keys — bypasses prefix scan/merge/dedup.
      Returns payloads in the same order as the input HLCs.
      Checks buffer first, then RocksDB for misses, all under one lock
      to avoid race with the flush thread. *)
  let read_payloads_by_hlcs t ~stream_id (hlcs : Hlc.t array) : bytes array =
    let n = Array.length hlcs in
    let results = Array.make n Bytes.empty in
    if n = 0 then results
    else begin
      (* Phase 1: Check buffer first (before flush can drain it) *)
      let hlc_keys = Array.map Hlc.to_int64 hlcs in
      Wal_buffer.lookup_payloads_by_hlc t.buffer ~stream_id hlc_keys results;
      (* Phase 2: RocksDB for any misses *)
      let has_misses = ref false in
      for i = 0 to n - 1 do
        if results.(i) == Bytes.empty && Bytes.length results.(i) = 0 then
          has_misses := true
      done;
      if !has_misses then
        with_lock t (fun () ->
          (* Use iterator for efficient sequential scan instead of individual gets.
             The HLCs are in monotonically increasing order, so we can seek once
             and iterate forward, matching by key. *)
          let iter = Rocksdb_ffi.DB.create_iterator t.db in
          (* Build wanted set for O(1) lookup *)
          let wanted = Hashtbl.create n in
          for i = 0 to n - 1 do
            if results.(i) == Bytes.empty && Bytes.length results.(i) = 0 then
              Hashtbl.replace wanted (stream_key stream_id hlcs.(i)) i
          done;
          let first_key = stream_key stream_id hlcs.(0) in
          let prefix = Printf.sprintf "stream:%s:" stream_id in
          let prefix_len = String.length prefix in
          Rocksdb_ffi.Iterator.seek iter first_key;
          while Rocksdb_ffi.Iterator.is_valid iter do
            let key = Rocksdb_ffi.Iterator.key iter in
            if String.length key >= prefix_len &&
               String.sub key 0 prefix_len = prefix then begin
              (match Hashtbl.find_opt wanted key with
               | Some idx ->
                 let data = Rocksdb_ffi.Iterator.value iter in
                 let record = deserialize_event ~stream_id ~hlc:hlcs.(idx) data in
                 results.(idx) <- record.payload;
                 Hashtbl.remove wanted key
               | None -> ());
              if Hashtbl.length wanted = 0 then
                Rocksdb_ffi.Iterator.seek iter "stream:\xff"  (* force past all stream keys *)
              else
                Rocksdb_ffi.Iterator.next iter
            end else
              Rocksdb_ffi.Iterator.seek iter "stream:\xff"
          done;
          Rocksdb_ffi.Iterator.destroy iter
        );
      results
    end

  let get_role t = t.role
  let set_role t role = t.role <- role
  let get_shard_id t = t.shard_id
  let get_node_id t = t.node_id

  let close t =
    (* Stop flush thread *)
    t.running <- false;
    (match t.flush_thread with
     | Some thread -> Thread.join thread
     | None -> ());

    (* Final flush *)
    Wal_writer.flush t.wal_writer;

    (* Close WAL writer *)
    Wal_writer.close t.wal_writer;

    (* Close RocksDB *)
    Rocksdb_ffi.DB.close t.db
end

(** WAL-based Shard Manager - uses WALShardStore for WAL-first architecture *)
module WALShardManager = struct
  type t = {
    node_id: node_id;
    config: ShardConfig.t;
    shards: (shard_id, WALShardStore.t) Hashtbl.t;
    base_path: string;
    durability: durability_level;
    lock: Mutex.t;
  }

  let rec mkdir_p path =
    if not (Sys.file_exists path) then begin
      mkdir_p (Filename.dirname path);
      try Unix.mkdir path 0o755 with Unix.Unix_error (Unix.EEXIST, _, _) -> ()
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
      | Some s -> s
      | None ->
          let path = Printf.sprintf "%s/shard-%04d" t.base_path shard_id in
          mkdir_p path;
          let store = WALShardStore.open_shard
            ~path ~shard_id ~node_id:t.node_id ~durability:t.durability () in
          Hashtbl.replace t.shards shard_id store;
          store
    in
    Mutex.unlock t.lock;
    result

  let shard_for_actor t actor_id =
    ShardConfig.shard_for_actor t.config actor_id

  let get_store_for_actor t actor_id =
    let shard_id = shard_for_actor t actor_id in
    get_or_open_shard t shard_id

  let get_open_shards t =
    Mutex.lock t.lock;
    let shards = Hashtbl.fold (fun shard_id store acc ->
      (shard_id, store) :: acc
    ) t.shards [] in
    Mutex.unlock t.lock;
    shards
  [@@ocaml.warning "-32"]

  let close_all t =
    Mutex.lock t.lock;
    Hashtbl.iter (fun _ store ->
      WALShardStore.close store
    ) t.shards;
    Hashtbl.clear t.shards;
    Mutex.unlock t.lock
end
