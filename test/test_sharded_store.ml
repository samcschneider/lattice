(* Sharded Store Test *)

open Sharded_store

let test_hlc () =
  Printf.printf "\n=== HLC Tests ===\n%!";

  (* Test basic tick *)
  let clock = Hlc.create_clock ~node_id:1 () in
  let t1 = Hlc.tick clock in
  let t2 = Hlc.tick clock in
  let t3 = Hlc.tick clock in

  Printf.printf "t1: %s\n%!" (Hlc.to_string t1);
  Printf.printf "t2: %s\n%!" (Hlc.to_string t2);
  Printf.printf "t3: %s\n%!" (Hlc.to_string t3);

  (* Verify ordering *)
  assert (Hlc.lt t1 t2);
  assert (Hlc.lt t2 t3);
  Printf.printf "Ordering verified: t1 < t2 < t3\n%!";

  (* Test hex encoding/decoding *)
  let hex = Hlc.to_hex t2 in
  let t2' = Hlc.of_hex ~node_id:1 hex in
  Printf.printf "Hex roundtrip: %s -> %s -> %s\n%!"
    (Hlc.to_string t2) hex (Hlc.to_string t2');
  assert (Hlc.equal t2 t2');
  Printf.printf "Hex roundtrip verified\n%!";

  (* Test receive (simulating message from another node) *)
  let clock2 = Hlc.create_clock ~node_id:2 () in
  let remote_ts = Hlc.tick clock2 in
  Printf.printf "Remote timestamp: %s\n%!" (Hlc.to_string remote_ts);

  let t4 = Hlc.receive clock remote_ts in
  Printf.printf "After receive: %s\n%!" (Hlc.to_string t4);
  assert (Hlc.gt t4 t3);
  assert (Hlc.ge t4 remote_ts);
  Printf.printf "Receive ordering verified\n%!";

  Printf.printf "HLC tests passed!\n%!"

let test_shard_store () =
  Printf.printf "\n=== Shard Store Tests ===\n%!";

  (* Create a shard store *)
  let path = Printf.sprintf "/tmp/shard-test-%d" (Unix.getpid ()) in
  let store = RocksDBShardStore.open_shard ~path ~shard_id:0 ~node_id:1 ~durability:Default () in

  Printf.printf "Opened shard %d on node %d at %s\n%!"
    (RocksDBShardStore.get_shard_id store)
    (RocksDBShardStore.get_node_id store)
    path;

  (* Append some events *)
  let stream_id = "actor-123" in

  let result = RocksDBShardStore.append store
    ~stream_id
    ~event_type:"created"
    ~payload:(Bytes.of_string "initial state")
    () in
  (match result with
  | Appended { hlc } ->
      Printf.printf "Appended 'created': %s\n%!" (Hlc.to_string hlc)
  | _ -> failwith "append failed");

  let result = RocksDBShardStore.append store
    ~stream_id
    ~event_type:"updated"
    ~payload:(Bytes.of_string "new state")
    ~metadata:[("user", "alice"); ("reason", "test")]
    () in
  (match result with
  | Appended { hlc } ->
      Printf.printf "Appended 'updated': %s\n%!" (Hlc.to_string hlc)
  | _ -> failwith "append failed");

  (* Append batch *)
  let result = RocksDBShardStore.append_batch store
    ~stream_id
    ~events:[
      ("incremented", Bytes.of_string "delta=10");
      ("incremented", Bytes.of_string "delta=20");
      ("decremented", Bytes.of_string "delta=5");
    ]
    () in
  (match result with
  | Appended { hlc } ->
      Printf.printf "Appended batch (3 events), final HLC: %s\n%!" (Hlc.to_string hlc)
  | _ -> failwith "batch append failed");

  (* Read all events *)
  Printf.printf "\nReading all events:\n%!";
  (match RocksDBShardStore.read_stream store ~stream_id () with
  | Events records ->
      List.iter (fun (r : event_record) ->
        Printf.printf "  [%s] %s: %s\n%!"
          (Hlc.to_string r.hlc)
          r.event_type
          (Bytes.to_string r.payload)
      ) records;
      Printf.printf "Total: %d events\n%!" (List.length records)
  | ReadError msg ->
      failwith (Printf.sprintf "read failed: %s" msg));

  (* Get stream head *)
  (match RocksDBShardStore.get_stream_head store ~stream_id with
  | Some hlc -> Printf.printf "Stream head: %s\n%!" (Hlc.to_string hlc)
  | None -> failwith "no stream head");

  (* Test optimistic concurrency *)
  Printf.printf "\nTesting optimistic concurrency...\n%!";
  let wrong_hlc = Hlc.of_int64 12345L in
  let result = RocksDBShardStore.append store
    ~stream_id
    ~event_type:"should_fail"
    ~payload:(Bytes.of_string "test")
    ~expected_hlc:(Some wrong_hlc)
    () in
  (match result with
  | StreamConflict { expected_hlc; actual_hlc } ->
      Printf.printf "Correctly detected conflict: expected=%s actual=%s\n%!"
        (Hlc.to_string expected_hlc) (Hlc.to_string actual_hlc)
  | _ -> failwith "should have detected conflict");

  (* Test persistence: close and reopen *)
  Printf.printf "\nTesting persistence...\n%!";
  RocksDBShardStore.close store;

  let store2 = RocksDBShardStore.open_shard ~path ~shard_id:0 ~node_id:1 ~durability:Default () in
  (match RocksDBShardStore.read_stream store2 ~stream_id () with
  | Events records ->
      Printf.printf "After reopen: %d events recovered\n%!" (List.length records)
  | ReadError msg ->
      failwith (Printf.sprintf "read after reopen failed: %s" msg));

  RocksDBShardStore.close store2;
  Printf.printf "Shard store tests passed!\n%!"

let test_shard_manager () =
  Printf.printf "\n=== Shard Manager Tests ===\n%!";

  let base_path = Printf.sprintf "/tmp/shard-manager-test-%d" (Unix.getpid ()) in
  let manager = ShardManager.create ~node_id:1 ~base_path () in

  (* Test shard assignment *)
  let actors = ["user-1"; "user-2"; "user-3"; "order-100"; "order-200"] in
  List.iter (fun actor_id ->
    let shard = ShardManager.shard_for_actor manager actor_id in
    Printf.printf "Actor '%s' -> shard %d\n%!" actor_id shard
  ) actors;

  (* Get store for actor and write *)
  let actor_id = "user-42" in
  let (_, store) = ShardManager.get_store_for_actor manager actor_id in
  let result = RocksDBShardStore.append store
    ~stream_id:actor_id
    ~event_type:"user_created"
    ~payload:(Bytes.of_string "{\"name\":\"Alice\"}")
    () in
  (match result with
  | Appended { hlc } ->
      Printf.printf "Wrote to actor '%s': %s\n%!" actor_id (Hlc.to_string hlc)
  | _ -> failwith "write failed");

  ShardManager.close_all manager;
  Printf.printf "Shard manager tests passed!\n%!"

let test_replication () =
  Printf.printf "\n=== Replication Tests ===\n%!";

  (* Simulate two nodes *)
  let path1 = Printf.sprintf "/tmp/shard-repl-primary-%d" (Unix.getpid ()) in
  let path2 = Printf.sprintf "/tmp/shard-repl-follower-%d" (Unix.getpid ()) in

  let primary = RocksDBShardStore.open_shard ~path:path1 ~shard_id:0 ~node_id:1 ~durability:Default () in
  let follower = RocksDBShardStore.open_shard ~path:path2 ~shard_id:0 ~node_id:2 ~durability:Default () in

  RocksDBShardStore.set_role follower Follower;

  (* Write to primary *)
  let stream_id = "replicated-actor" in
  for i = 1 to 5 do
    let _ = RocksDBShardStore.append primary
      ~stream_id
      ~event_type:"event"
      ~payload:(Bytes.of_string (Printf.sprintf "event-%d" i))
      () in
    ()
  done;
  Printf.printf "Wrote 5 events to primary\n%!";

  (* Follower should reject writes *)
  let result = RocksDBShardStore.append follower
    ~stream_id
    ~event_type:"should_fail"
    ~payload:(Bytes.of_string "test")
    () in
  (match result with
  | NotPrimary _ -> Printf.printf "Follower correctly rejected write\n%!"
  | _ -> failwith "follower should reject writes");

  (* Get replication batch from primary *)
  let batch = RocksDBShardStore.get_replication_batch primary
    ~stream_id
    ~after_hlc:(Hlc.of_int64 0L)
    ~limit:100 in
  Printf.printf "Got %d events for replication\n%!" (List.length batch);

  (* Apply to follower *)
  List.iter (fun entry ->
    match RocksDBShardStore.apply_replication follower entry with
    | Ok () -> ()
    | Error msg -> failwith (Printf.sprintf "replication failed: %s" msg)
  ) batch;
  Printf.printf "Applied %d events to follower\n%!" (List.length batch);

  (* Verify follower has the data *)
  (match RocksDBShardStore.read_stream follower ~stream_id () with
  | Events records ->
      Printf.printf "Follower has %d events\n%!" (List.length records);
      assert (List.length records = 5)
  | ReadError msg ->
      failwith (Printf.sprintf "follower read failed: %s" msg));

  RocksDBShardStore.close primary;
  RocksDBShardStore.close follower;
  Printf.printf "Replication tests passed!\n%!"

let () =
  Printf.printf "======================================\n%!";
  Printf.printf "Sharded Store Tests\n%!";
  Printf.printf "======================================\n%!";

  test_hlc ();
  test_shard_store ();
  test_shard_manager ();
  test_replication ();

  Printf.printf "\n======================================\n%!";
  Printf.printf "All sharded store tests passed!\n%!";
  Printf.printf "======================================\n%!"
