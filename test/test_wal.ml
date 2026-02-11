(** Unit tests for WAL-first event store implementation *)

let test_dir = Printf.sprintf "/tmp/wal-test-%d" (Unix.getpid ())

let setup () =
  (* Clean up any existing test directory *)
  let _ = Sys.command (Printf.sprintf "rm -rf %s" test_dir) in
  Unix.mkdir test_dir 0o755

let teardown () =
  let _ = Sys.command (Printf.sprintf "rm -rf %s" test_dir) in
  ()

(* ============================================
   WAL Entry Tests
   ============================================ *)

let test_entry_encode_decode () =
  Printf.printf "Testing WAL entry encode/decode... ";

  let entry : Wal_entry.t = {
    hlc = Hlc.create ~node_id:1;
    flags = Wal_entry.Flags.single;
    stream_id = "actor-123";
    event_type = "UserCreated";
    payload = Bytes.of_string "{\"name\":\"Alice\"}";
    metadata = [("source", "api"); ("version", "1")];
  } in

  let encoded = Wal_entry.encode entry in
  let decoded = Wal_entry.decode ~node_id:1 encoded ~offset:0 in

  match decoded with
  | Wal_entry.Ok (result, consumed) ->
      assert (consumed = Bytes.length encoded);
      assert (result.stream_id = entry.stream_id);
      assert (result.event_type = entry.event_type);
      assert (result.payload = entry.payload);
      assert (result.flags = entry.flags);
      assert (List.length result.metadata = List.length entry.metadata);
      Printf.printf "PASS\n"
  | Wal_entry.Incomplete ->
      Printf.printf "FAIL: incomplete\n";
      assert false
  | Wal_entry.Corrupted msg ->
      Printf.printf "FAIL: corrupted: %s\n" msg;
      assert false

let test_entry_crc_corruption () =
  Printf.printf "Testing WAL entry CRC corruption detection... ";

  let entry : Wal_entry.t = {
    hlc = Hlc.create ~node_id:1;
    flags = Wal_entry.Flags.single;
    stream_id = "actor-456";
    event_type = "TestEvent";
    payload = Bytes.of_string "test payload";
    metadata = [];
  } in

  let encoded = Wal_entry.encode entry in

  (* Corrupt a byte in the payload area *)
  Bytes.set encoded 20 (Char.chr ((Char.code (Bytes.get encoded 20)) lxor 0xFF));

  match Wal_entry.decode ~node_id:1 encoded ~offset:0 with
  | Wal_entry.Corrupted _ ->
      Printf.printf "PASS\n"
  | Wal_entry.Ok _ ->
      Printf.printf "FAIL: should have detected corruption\n";
      assert false
  | Wal_entry.Incomplete ->
      Printf.printf "FAIL: incomplete\n";
      assert false

(* ============================================
   WAL Segment Tests
   ============================================ *)

let test_segment_create_append () =
  Printf.printf "Testing WAL segment create and append... ";
  setup ();

  let first_hlc = Hlc.create ~node_id:1 in
  let seg = Wal_segment.create ~dir:test_dir ~shard_id:0 ~first_hlc in

  let entry1 : Wal_entry.t = {
    hlc = first_hlc;
    flags = Wal_entry.Flags.single;
    stream_id = "stream1";
    event_type = "Event1";
    payload = Bytes.of_string "payload1";
    metadata = [];
  } in

  let offset1 = Wal_segment.append seg entry1 in
  assert (offset1 = 0L);

  let hlc2 = { first_hlc with Hlc.logical = first_hlc.Hlc.logical + 1 } in
  let entry2 : Wal_entry.t = {
    hlc = hlc2;
    flags = Wal_entry.Flags.single;
    stream_id = "stream1";
    event_type = "Event2";
    payload = Bytes.of_string "payload2";
    metadata = [];
  } in

  let offset2 = Wal_segment.append seg entry2 in
  assert (offset2 > offset1);

  Wal_segment.seal seg;
  assert (Wal_segment.is_sealed seg);

  teardown ();
  Printf.printf "PASS\n"

let test_segment_iter () =
  Printf.printf "Testing WAL segment iteration... ";
  setup ();

  let first_hlc = Hlc.create ~node_id:1 in
  let seg = Wal_segment.create ~dir:test_dir ~shard_id:0 ~first_hlc in

  (* Write several entries *)
  for i = 0 to 9 do
    let hlc = { first_hlc with Hlc.logical = first_hlc.Hlc.logical + i } in
    let entry : Wal_entry.t = {
      hlc;
      flags = Wal_entry.Flags.single;
      stream_id = "stream1";
      event_type = Printf.sprintf "Event%d" i;
      payload = Bytes.of_string (Printf.sprintf "payload%d" i);
      metadata = [];
    } in
    let _ = Wal_segment.append seg entry in
    ()
  done;

  Wal_segment.seal seg;

  (* Re-open and iterate *)
  let seg2 = Wal_segment.open_for_read ~path:(Wal_segment.path seg) in
  let count = ref 0 in
  Wal_segment.iter ~node_id:1 seg2 (fun entry _offset ->
    assert (entry.Wal_entry.event_type = Printf.sprintf "Event%d" !count);
    incr count;
    true
  );
  assert (!count = 10);

  Wal_segment.close seg2;
  teardown ();
  Printf.printf "PASS\n"

(* ============================================
   WAL Writer Tests
   ============================================ *)

let test_writer_write_and_read () =
  Printf.printf "Testing WAL writer write and read... ";
  setup ();

  let config = {
    Wal_writer.segment_max_bytes = Int64.mul 1024L 1024L;  (* 1MB for test *)
    batch_max_events = 10;
    batch_max_wait_ms = 100;
    sync_mode = Wal_segment.Fdatasync;
  } in

  let writer = Wal_writer.create ~dir:test_dir ~shard_id:0 ~config () in

  let hlc1 = Hlc.create ~node_id:1 in
  let entry1 : Wal_entry.t = {
    hlc = hlc1;
    flags = Wal_entry.Flags.single;
    stream_id = "stream1";
    event_type = "Event1";
    payload = Bytes.of_string "test payload";
    metadata = [];
  } in

  let _ = Wal_writer.write writer entry1 in

  (* Read back *)
  let found = ref false in
  Wal_writer.iter_all ~node_id:1 writer (fun entry _offset ->
    if entry.Wal_entry.event_type = "Event1" then
      found := true;
    true
  );
  assert !found;

  Wal_writer.close writer;
  teardown ();
  Printf.printf "PASS\n"

(* ============================================
   WAL Buffer Tests
   ============================================ *)

let test_buffer_add_query () =
  Printf.printf "Testing WAL buffer add and query... ";

  let buffer = Wal_buffer.create () in

  let hlc1 = Hlc.create ~node_id:1 in
  let entry1 : Wal_entry.t = {
    hlc = hlc1;
    flags = Wal_entry.Flags.single;
    stream_id = "stream1";
    event_type = "Event1";
    payload = Bytes.of_string "payload1";
    metadata = [];
  } in

  Wal_buffer.add buffer ~entry:entry1 ~wal_offset:0L;

  let hlc2 = { hlc1 with Hlc.logical = hlc1.Hlc.logical + 1 } in
  let entry2 : Wal_entry.t = {
    hlc = hlc2;
    flags = Wal_entry.Flags.single;
    stream_id = "stream1";
    event_type = "Event2";
    payload = Bytes.of_string "payload2";
    metadata = [];
  } in

  Wal_buffer.add buffer ~entry:entry2 ~wal_offset:100L;

  (* Query all *)
  let events = Wal_buffer.query_stream buffer ~stream_id:"stream1" () in
  assert (List.length events = 2);

  (* Query after hlc1 *)
  let events2 = Wal_buffer.query_stream buffer ~stream_id:"stream1" ~after_hlc:hlc1 () in
  assert (List.length events2 = 1);
  assert ((List.hd events2).Sharded_store.event_type = "Event2");

  Printf.printf "PASS\n"

let test_buffer_flush () =
  Printf.printf "Testing WAL buffer flush marking... ";

  let buffer = Wal_buffer.create () in

  let hlc1 = Hlc.create ~node_id:1 in
  for i = 0 to 4 do
    let hlc = { hlc1 with Hlc.logical = hlc1.Hlc.logical + i } in
    let entry : Wal_entry.t = {
      hlc;
      flags = Wal_entry.Flags.single;
      stream_id = "stream1";
      event_type = Printf.sprintf "Event%d" i;
      payload = Bytes.of_string "";
      metadata = [];
    } in
    Wal_buffer.add buffer ~entry ~wal_offset:(Int64.of_int (i * 100))
  done;

  assert (Wal_buffer.count buffer = 5);

  (* Mark first 3 as flushed *)
  let hlc_cutoff = { hlc1 with Hlc.logical = hlc1.Hlc.logical + 2 } in
  let removed = Wal_buffer.mark_flushed buffer ~up_to_hlc:hlc_cutoff in
  assert (removed = 3);
  assert (Wal_buffer.count buffer = 2);

  Printf.printf "PASS\n"

(* ============================================
   WAL Store Integration Tests
   ============================================ *)

let test_store_basic_operations () =
  Printf.printf "Testing WAL store basic operations... ";
  setup ();

  let store_path = Filename.concat test_dir "store" in
  let store = Wal_store.WALShardStore.open_shard
    ~path:store_path ~shard_id:0 ~node_id:1
    ~durability:Sharded_store.Default () in

  (* Append an event *)
  let result = Wal_store.WALShardStore.append store
    ~stream_id:"actor1"
    ~event_type:"Created"
    ~payload:(Bytes.of_string "{\"name\":\"test\"}")
    ~metadata:[("source", "test")]
    () in

  let hlc1 = match result with
    | Sharded_store.Appended { hlc } -> hlc
    | _ -> failwith "Expected Appended"
  in

  (* Append another event *)
  let result2 = Wal_store.WALShardStore.append store
    ~stream_id:"actor1"
    ~event_type:"Updated"
    ~payload:(Bytes.of_string "{\"name\":\"test2\"}")
    () in

  let _hlc2 = match result2 with
    | Sharded_store.Appended { hlc } -> hlc
    | _ -> failwith "Expected Appended"
  in

  (* Read events *)
  let read_result = Wal_store.WALShardStore.read_stream store
    ~stream_id:"actor1" () in

  (match read_result with
   | Sharded_store.Events events ->
       assert (List.length events = 2);
       assert ((List.hd events).Sharded_store.event_type = "Created")
   | Sharded_store.ReadError e ->
       failwith ("Read error: " ^ e));

  (* Read after first event *)
  let read_result2 = Wal_store.WALShardStore.read_stream store
    ~stream_id:"actor1" ~after_hlc:hlc1 () in

  (match read_result2 with
   | Sharded_store.Events events ->
       assert (List.length events = 1);
       assert ((List.hd events).Sharded_store.event_type = "Updated")
   | Sharded_store.ReadError e ->
       failwith ("Read error: " ^ e));

  Wal_store.WALShardStore.close store;
  teardown ();
  Printf.printf "PASS\n"

let test_store_batch_append () =
  Printf.printf "Testing WAL store batch append... ";
  setup ();

  let store_path = Filename.concat test_dir "store" in
  let store = Wal_store.WALShardStore.open_shard
    ~path:store_path ~shard_id:0 ~node_id:1 () in

  let events = [
    ("Event1", Bytes.of_string "payload1");
    ("Event2", Bytes.of_string "payload2");
    ("Event3", Bytes.of_string "payload3");
  ] in

  let result = Wal_store.WALShardStore.append_batch store
    ~stream_id:"actor1" ~events () in

  (match result with
   | Sharded_store.Appended _ -> ()
   | _ -> failwith "Expected Appended");

  let read_result = Wal_store.WALShardStore.read_stream store
    ~stream_id:"actor1" () in

  (match read_result with
   | Sharded_store.Events events ->
       assert (List.length events = 3)
   | Sharded_store.ReadError e ->
       failwith ("Read error: " ^ e));

  Wal_store.WALShardStore.close store;
  teardown ();
  Printf.printf "PASS\n"

let test_store_recovery () =
  Printf.printf "Testing WAL store recovery... ";
  setup ();

  let store_path = Filename.concat test_dir "store" in

  (* First session: write some events *)
  let store1 = Wal_store.WALShardStore.open_shard
    ~path:store_path ~shard_id:0 ~node_id:1 () in

  for i = 0 to 4 do
    let _ = Wal_store.WALShardStore.append store1
      ~stream_id:"actor1"
      ~event_type:(Printf.sprintf "Event%d" i)
      ~payload:(Bytes.of_string (Printf.sprintf "payload%d" i))
      () in
    ()
  done;

  Wal_store.WALShardStore.close store1;

  (* Second session: recover and verify *)
  let store2 = Wal_store.WALShardStore.open_shard
    ~path:store_path ~shard_id:0 ~node_id:1 () in

  let read_result = Wal_store.WALShardStore.read_stream store2
    ~stream_id:"actor1" () in

  (match read_result with
   | Sharded_store.Events events ->
       assert (List.length events = 5);
       (* Verify order *)
       List.iteri (fun i (event : Sharded_store.event_record) ->
         assert (event.event_type = Printf.sprintf "Event%d" i)
       ) events
   | Sharded_store.ReadError e ->
       failwith ("Read error: " ^ e));

  Wal_store.WALShardStore.close store2;
  teardown ();
  Printf.printf "PASS\n"

let test_store_optimistic_concurrency () =
  Printf.printf "Testing WAL store optimistic concurrency... ";
  setup ();

  let store_path = Filename.concat test_dir "store" in
  let store = Wal_store.WALShardStore.open_shard
    ~path:store_path ~shard_id:0 ~node_id:1 () in

  (* First append *)
  let result1 = Wal_store.WALShardStore.append store
    ~stream_id:"actor1"
    ~event_type:"Event1"
    ~payload:(Bytes.of_string "payload1")
    () in

  let hlc1 = match result1 with
    | Sharded_store.Appended { hlc } -> hlc
    | _ -> failwith "Expected Appended"
  in

  (* Append with correct expected HLC *)
  let result2 = Wal_store.WALShardStore.append store
    ~stream_id:"actor1"
    ~event_type:"Event2"
    ~payload:(Bytes.of_string "payload2")
    ~expected_hlc:(Some hlc1)
    () in

  (match result2 with
   | Sharded_store.Appended _ -> ()
   | _ -> failwith "Expected Appended with correct HLC");

  (* Append with wrong expected HLC (should fail) *)
  let result3 = Wal_store.WALShardStore.append store
    ~stream_id:"actor1"
    ~event_type:"Event3"
    ~payload:(Bytes.of_string "payload3")
    ~expected_hlc:(Some hlc1)  (* old HLC *)
    () in

  (match result3 with
   | Sharded_store.StreamConflict _ -> ()
   | _ -> failwith "Expected StreamConflict");

  Wal_store.WALShardStore.close store;
  teardown ();
  Printf.printf "PASS\n"

(* ============================================
   Main
   ============================================ *)

let () =
  Printf.printf "\n=== WAL Implementation Tests ===\n\n";

  Printf.printf "--- Entry Tests ---\n";
  test_entry_encode_decode ();
  test_entry_crc_corruption ();

  Printf.printf "\n--- Segment Tests ---\n";
  test_segment_create_append ();
  test_segment_iter ();

  Printf.printf "\n--- Writer Tests ---\n";
  test_writer_write_and_read ();

  Printf.printf "\n--- Buffer Tests ---\n";
  test_buffer_add_query ();
  test_buffer_flush ();

  Printf.printf "\n--- Store Integration Tests ---\n";
  test_store_basic_operations ();
  test_store_batch_append ();
  test_store_recovery ();
  test_store_optimistic_concurrency ();

  Printf.printf "\n=== All tests passed! ===\n"
