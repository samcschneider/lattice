(* WAL Replication Test

   Tests event writing on a primary and replication to a follower.
*)

open Sharded_store

let () =
  Printf.printf "╔══════════════════════════════════════════════════════════════╗\n%!";
  Printf.printf "║              WAL Replication Test                            ║\n%!";
  Printf.printf "╚══════════════════════════════════════════════════════════════╝\n%!";

  (* Clean up *)
  let _ = Sys.command "rm -rf /tmp/wal-primary /tmp/wal-follower" in

  (* Create primary store (node 1) *)
  Printf.printf "\n=== Creating primary store (node 1, shard 0) ===\n%!";
  let primary = Wal_store.WALShardStore.open_shard
    ~path:"/tmp/wal-primary"
    ~shard_id:0
    ~node_id:1
    ~durability:Default
    () in
  Printf.printf "Primary store opened\n%!";

  (* Create follower store (node 2) *)
  Printf.printf "\n=== Creating follower store (node 2, shard 0) ===\n%!";
  let follower = Wal_store.WALShardStore.open_shard
    ~path:"/tmp/wal-follower"
    ~shard_id:0
    ~node_id:2
    ~durability:Default
    () in
  (* Set as follower *)
  Wal_store.WALShardStore.set_role follower Follower;
  Printf.printf "Follower store opened\n%!";

  (* Write events to primary *)
  Printf.printf "\n=== Writing events to primary ===\n%!";
  let stream_id = "order-123" in
  let num_events = 10 in

  for i = 1 to num_events do
    let event_type = Printf.sprintf "OrderEvent%d" i in
    let payload = Bytes.of_string (Printf.sprintf "{\"item\":%d,\"qty\":%d}" i (i * 10)) in
    match Wal_store.WALShardStore.append primary
      ~stream_id
      ~event_type
      ~payload
      () with
    | Appended { hlc } ->
        Printf.printf "  Wrote event %d: type=%s hlc=%s\n%!"
          i event_type (Hlc.to_hex hlc)
    | NotPrimary _ ->
        Printf.printf "  Error: not primary!\n%!"
    | StreamConflict _ ->
        Printf.printf "  Error: stream conflict!\n%!"
    | StoreError msg ->
        Printf.printf "  Error: %s\n%!" msg
  done;

  (* Read events from primary to verify *)
  Printf.printf "\n=== Reading events from primary ===\n%!";
  let primary_events = match Wal_store.WALShardStore.read_stream primary ~stream_id () with
    | Events events -> events
    | ReadError msg -> Printf.printf "  Read error: %s\n%!" msg; []
  in
  Printf.printf "  Read %d events from primary\n%!" (List.length primary_events);

  (* Simulate replication: read from primary, apply to follower *)
  Printf.printf "\n=== Replicating events to follower ===\n%!";

  let repl_receiver = Wal_replication.Receiver.create ~node_id:2 () in

  (* Register the stores *)
  Wal_replication.Receiver.register_shard repl_receiver ~shard_id:0 ~store:follower;

  (* Create WAL entries for the replication message *)
  let wal_entries = List.map (fun (ev : event_record) : Wal_entry.t ->
    { hlc = ev.hlc;
      flags = Wal_entry.Flags.single;
      stream_id = ev.stream_id;
      event_type = ev.event_type;
      payload = ev.payload;
      metadata = ev.metadata;
    }
  ) primary_events in

  (* Send replication message *)
  let repl_msg = Wal_replication.ReplicateEntries {
    shard_id = 0;
    entries = wal_entries;
    first_offset = 0L;
  } in

  (* Encode and decode (simulate network) *)
  let encoded = Wal_replication.Proto.encode_message repl_msg in
  Printf.printf "  Encoded replication message: %d bytes\n%!" (String.length encoded);

  let decoded = Wal_replication.Proto.decode_message ~node_id:1 encoded in

  (* Apply on follower *)
  let response = Wal_replication.Receiver.handle_message repl_receiver decoded in

  (* Debug: Check buffer immediately after replication *)
  Printf.printf "  Checking follower right after replication...\n%!";
  let head_after = Wal_store.WALShardStore.get_stream_head follower ~stream_id in
  Printf.printf "    Stream head after repl: %s\n%!"
    (match head_after with Some h -> Hlc.to_hex h | None -> "NONE");
  let events_after = Wal_store.WALShardStore.read_stream follower ~stream_id () in
  (match events_after with
   | Events evs -> Printf.printf "    Events after repl: %d\n%!" (List.length evs)
   | ReadError e -> Printf.printf "    Read error after repl: %s\n%!" e);

  (match response with
   | Some (Wal_replication.ReplicationAck { shard_id; last_hlc; success; error }) ->
       Printf.printf "  Replication ack: shard=%d success=%b last_hlc=%s\n%!"
         shard_id success (Hlc.to_hex last_hlc);
       (match error with
        | Some e -> Printf.printf "  Error: %s\n%!" e
        | None -> ())
   | Some (Wal_replication.ReplicationNack { shard_id; reason; _ }) ->
       Printf.printf "  Replication nack: shard=%d reason=%s\n%!" shard_id reason
   | _ ->
       Printf.printf "  Unexpected response\n%!");

  (* Wait for flush *)
  Printf.printf "\n=== Waiting for flush to complete ===\n%!";
  Thread.delay 2.5;  (* Longer wait to ensure flush completes *)

  (* Check if RocksDB was written to by looking at the db directory *)
  Printf.printf "  Checking if RocksDB file exists...\n%!";
  let db_path = "/tmp/wal-follower/db" in
  if Sys.file_exists db_path then
    Printf.printf "    DB path exists: %s\n%!" db_path
  else
    Printf.printf "    DB path does NOT exist: %s\n%!" db_path;

  (* Debug: Check follower stream head - before flush wait *)
  Printf.printf "\n=== Debug: Checking follower state (after flush wait) ===\n%!";
  let follower_head = Wal_store.WALShardStore.get_stream_head follower ~stream_id in
  Printf.printf "  Follower stream head: %s\n%!"
    (match follower_head with Some h -> Hlc.to_hex h | None -> "NONE");

  (* Check both stores for comparison *)
  Printf.printf "  Primary stream head: %s\n%!"
    (match Wal_store.WALShardStore.get_stream_head primary ~stream_id with
     | Some h -> Hlc.to_hex h | None -> "NONE");
  Printf.printf "  Primary read: %d events\n%!"
    (match Wal_store.WALShardStore.read_stream primary ~stream_id () with
     | Events evs -> List.length evs | ReadError _ -> -1);

  (* Immediate read attempt *)
  Printf.printf "  Immediate read attempt...\n%!";
  let imm_read = Wal_store.WALShardStore.read_stream follower ~stream_id () in
  (match imm_read with
   | Events evs -> Printf.printf "  Immediate read: %d events\n%!" (List.length evs)
   | ReadError e -> Printf.printf "  Immediate read error: %s\n%!" e);

  (* Debug: Try direct buffer query via test entrypoint *)
  Printf.printf "  Trying alternative read with after_hlc=None, limit=100...\n%!";
  let alt_read = Wal_store.WALShardStore.read_stream follower ~stream_id ~limit:100 () in
  (match alt_read with
   | Events evs -> Printf.printf "  Alternative read: %d events\n%!" (List.length evs)
   | ReadError e -> Printf.printf "  Alternative read error: %s\n%!" e);

  (* Debug: Check read with explicit after_hlc *)
  let zero_hlc = Hlc.of_int64 ~node_id:1 0L in
  Printf.printf "  Trying read with after_hlc=0...\n%!";
  let after_read = Wal_store.WALShardStore.read_stream follower ~stream_id ~after_hlc:zero_hlc ~limit:100 () in
  (match after_read with
   | Events evs -> Printf.printf "  After-read: %d events\n%!" (List.length evs)
   | ReadError e -> Printf.printf "  After-read error: %s\n%!" e);

  (* Read events from follower *)
  Printf.printf "\n=== Reading events from follower ===\n%!";
  let follower_events = match Wal_store.WALShardStore.read_stream follower ~stream_id () with
    | Events events -> events
    | ReadError msg -> Printf.printf "  Read error: %s\n%!" msg; []
  in
  Printf.printf "  Read %d events from follower\n%!" (List.length follower_events);

  (* Verify *)
  Printf.printf "\n=== Verification ===\n%!";
  let primary_count = List.length primary_events in
  let follower_count = List.length follower_events in
  Printf.printf "  Primary events:  %d\n%!" primary_count;
  Printf.printf "  Follower events: %d\n%!" follower_count;

  if primary_count = follower_count && primary_count = num_events then begin
    Printf.printf "  ✓ Event counts match!\n%!";

    (* Compare HLCs *)
    let primary_hlcs = List.map (fun (e : event_record) -> Hlc.to_hex e.hlc) primary_events in
    let follower_hlcs = List.map (fun (e : event_record) -> Hlc.to_hex e.hlc) follower_events in
    if primary_hlcs = follower_hlcs then
      Printf.printf "  ✓ All HLCs match!\n%!"
    else
      Printf.printf "  ✗ HLCs don't match\n%!"
  end else
    Printf.printf "  ✗ Event counts don't match\n%!";

  (* Clean up *)
  Printf.printf "\n=== Cleanup ===\n%!";
  Wal_store.WALShardStore.close primary;
  Wal_store.WALShardStore.close follower;
  Printf.printf "Stores closed\n%!";

  let _ = Sys.command "rm -rf /tmp/wal-primary /tmp/wal-follower" in

  Printf.printf "\n╔══════════════════════════════════════════════════════════════╗\n%!";
  Printf.printf "║              Test Complete                                   ║\n%!";
  Printf.printf "╚══════════════════════════════════════════════════════════════╝\n%!"
