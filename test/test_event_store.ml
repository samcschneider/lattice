(** Test Event Store - WAL Integration *)

module ES = Context_event_bus_store
module EE = Event_envelope

(** Get test database connection *)
let get_test_conn () =
  let config = {
    Pg_target.host = "localhost";
    port = 5433;
    user = "postgres";
    password = "postgres";
    database = "projections";
  } in
  Pg_target.connect config

(** Test topic for this test run *)
let test_topic = EE.make_topic ~context:"test_events" ~name:"test_topic"

(** Setup: Clean up any existing test data *)
let setup conn =
  Printf.printf "Setting up test environment...\n%!";
  ES.drop_topic_table conn ~topic:test_topic;
  Printf.printf "  Setup complete\n%!"

(** Test table creation *)
let test_table_creation conn =
  Printf.printf "Testing table creation...\n%!";

  (* Table should not exist initially (after cleanup) *)
  assert (not (ES.topic_exists conn ~topic:test_topic));

  (* Ensure table creates it *)
  ES.ensure_topic_table conn ~topic:test_topic;
  assert (ES.topic_exists conn ~topic:test_topic);

  Printf.printf "  Table creation: PASS\n%!"

(** Test basic append and read *)
let test_append_and_read conn =
  Printf.printf "Testing append and read...\n%!";

  let envelope = EE.create_envelope
    ~source:"test/actor/1"
    ~type_:"TestEvent"
    ~version:"1.0"
    ~data:"{\"value\": 42}"
    ()
  in

  let result = ES.append conn ~topic:test_topic ~envelope in
  assert (result.seq > 0L);
  Printf.printf "  Appended event with seq=%Ld\n%!" result.seq;

  (* Read back *)
  let events = ES.read_from conn ~topic:test_topic ~from_pos:result.seq ~limit:10 in
  assert (List.length events = 1);
  let stored = List.hd events in
  assert (stored.seq = result.seq);
  assert (stored.envelope.EE.type_ = "TestEvent");
  assert (stored.envelope.EE.source = "test/actor/1");

  Printf.printf "  Append and read: PASS\n%!"

(** Test multiple events and ordering *)
let test_multiple_events conn =
  Printf.printf "Testing multiple events...\n%!";

  let clock = Hlc.create_clock ~node_id:1 () in

  (* Append 5 events *)
  let seqs = List.init 5 (fun i ->
    let time = Hlc.tick clock in
    let envelope = EE.create_envelope
      ~source:"test/actor/multi"
      ~type_:(Printf.sprintf "Event%d" i)
      ~version:"1.0"
      ~data:(Printf.sprintf "{\"index\": %d}" i)
      ~time
      ()
    in
    let result = ES.append conn ~topic:test_topic ~envelope in
    result.seq
  ) in

  (* All sequence numbers should be unique and increasing *)
  let sorted_seqs = List.sort Int64.compare seqs in
  assert (seqs = sorted_seqs);

  (* Read all events *)
  let first_seq = List.hd seqs in
  let events = ES.read_from conn ~topic:test_topic ~from_pos:first_seq ~limit:10 in
  assert (List.length events >= 5);

  Printf.printf "  Multiple events: PASS\n%!"

(** Test batch append *)
let test_batch_append conn =
  Printf.printf "Testing batch append...\n%!";

  let clock = Hlc.create_clock ~node_id:2 () in
  let envelopes = List.init 3 (fun i ->
    let time = Hlc.tick clock in
    EE.create_envelope
      ~source:"test/batch"
      ~type_:"BatchEvent"
      ~version:"1.0"
      ~data:(Printf.sprintf "{\"batch_index\": %d}" i)
      ~time
      ()
  ) in

  let results = ES.append_batch conn ~topic:test_topic ~envelopes in
  assert (List.length results = 3);

  (* All should have increasing sequence numbers *)
  let seqs = List.map (fun r -> r.ES.seq) results in
  let sorted = List.sort Int64.compare seqs in
  assert (seqs = sorted);

  Printf.printf "  Batch append: PASS\n%!"

(** Test read_after *)
let test_read_after conn =
  Printf.printf "Testing read_after...\n%!";

  (* Get current position *)
  let start_pos = ES.current_position conn ~topic:test_topic in

  (* Append 3 events *)
  List.iter (fun i ->
    let envelope = EE.create_envelope
      ~source:"test/after"
      ~type_:"AfterEvent"
      ~version:"1.0"
      ~data:(Printf.sprintf "{\"n\": %d}" i)
      ()
    in
    let _ = ES.append conn ~topic:test_topic ~envelope in
    ()
  ) [1; 2; 3];

  (* Read after start position *)
  let events = ES.read_after conn ~topic:test_topic ~after_pos:start_pos ~limit:10 in
  assert (List.length events >= 3);
  List.iter (fun (e : ES.stored_event) -> assert (Int64.compare e.seq start_pos > 0)) events;

  Printf.printf "  read_after: PASS\n%!"

(** Test read_by_type *)
let test_read_by_type conn =
  Printf.printf "Testing read_by_type...\n%!";

  let start_pos = ES.current_position conn ~topic:test_topic in

  (* Append events of different types *)
  let types = ["TypeA"; "TypeB"; "TypeA"; "TypeC"; "TypeA"] in
  List.iter (fun t ->
    let envelope = EE.create_envelope
      ~source:"test/types"
      ~type_:t
      ~version:"1.0"
      ~data:"{}"
      ()
    in
    let _ = ES.append conn ~topic:test_topic ~envelope in
    ()
  ) types;

  (* Read only TypeA events *)
  let type_a_events = ES.read_by_type conn
    ~topic:test_topic
    ~event_types:["TypeA"]
    ~from_pos:(Int64.add start_pos 1L)
    ~limit:10
  in
  assert (List.length type_a_events = 3);
  List.iter (fun e -> assert (e.ES.envelope.EE.type_ = "TypeA")) type_a_events;

  Printf.printf "  read_by_type: PASS\n%!"

(** Test current_position *)
let test_current_position conn =
  Printf.printf "Testing current_position...\n%!";

  let pos1 = ES.current_position conn ~topic:test_topic in

  let envelope = EE.create_envelope
    ~source:"test/pos"
    ~type_:"PosEvent"
    ~version:"1.0"
    ~data:"{}"
    ()
  in
  let result = ES.append conn ~topic:test_topic ~envelope in

  let pos2 = ES.current_position conn ~topic:test_topic in
  assert (pos2 = result.seq);
  assert (pos2 > pos1);

  Printf.printf "  current_position: PASS\n%!"

(** Test get_by_seq and get_by_id *)
let test_get_single conn =
  Printf.printf "Testing get_by_seq and get_by_id...\n%!";

  let envelope = EE.create_envelope
    ~source:"test/single"
    ~type_:"SingleEvent"
    ~version:"1.0"
    ~data:"{\"unique\": true}"
    ()
  in
  let result = ES.append conn ~topic:test_topic ~envelope in

  (* Get by seq *)
  let by_seq = ES.get_by_seq conn ~topic:test_topic ~seq:result.seq in
  assert (Option.is_some by_seq);
  let e = Option.get by_seq in
  assert (e.envelope.EE.type_ = "SingleEvent");

  (* Get by id *)
  let by_id = ES.get_by_id conn ~topic:test_topic ~event_id:envelope.EE.id in
  assert (Option.is_some by_id);
  let e2 = Option.get by_id in
  assert (e2.seq = result.seq);

  Printf.printf "  get_by_seq and get_by_id: PASS\n%!"

(** Test get_latest *)
let test_get_latest conn =
  Printf.printf "Testing get_latest...\n%!";

  let envelope = EE.create_envelope
    ~source:"test/latest"
    ~type_:"LatestEvent"
    ~version:"1.0"
    ~data:"{\"final\": true}"
    ()
  in
  let result = ES.append conn ~topic:test_topic ~envelope in

  let latest = ES.get_latest conn ~topic:test_topic in
  assert (Option.is_some latest);
  let e = Option.get latest in
  assert (e.seq = result.seq);
  assert (e.envelope.EE.type_ = "LatestEvent");

  Printf.printf "  get_latest: PASS\n%!"

(** Test event_count *)
let test_event_count conn =
  Printf.printf "Testing event_count...\n%!";

  let count1 = ES.event_count conn ~topic:test_topic in

  let envelope = EE.create_envelope
    ~source:"test/count"
    ~type_:"CountEvent"
    ~version:"1.0"
    ~data:"{}"
    ()
  in
  let _ = ES.append conn ~topic:test_topic ~envelope in

  let count2 = ES.event_count conn ~topic:test_topic in
  assert (count2 = Int64.add count1 1L);

  Printf.printf "  event_count: PASS\n%!"

(** Test list_topics_in_context *)
let test_list_topics conn =
  Printf.printf "Testing list_topics_in_context...\n%!";

  (* Create another topic in same context *)
  let topic2 = EE.make_topic ~context:"test_events" ~name:"another_topic" in
  ES.ensure_topic_table conn ~topic:topic2;

  let topics = ES.list_topics_in_context conn ~context_name:"test_events" in
  assert (List.length topics >= 2);

  (* Clean up *)
  ES.drop_topic_table conn ~topic:topic2;

  Printf.printf "  list_topics_in_context: PASS\n%!"

(** Test get_topic_stats *)
let test_topic_stats conn =
  Printf.printf "Testing get_topic_stats...\n%!";

  let stats = ES.get_topic_stats conn ~topic:test_topic in
  assert (Option.is_some stats);
  let s = Option.get stats in
  assert (s.event_count > 0L);
  assert (Option.is_some s.first_seq);
  assert (Option.is_some s.last_seq);

  Printf.printf "  get_topic_stats: PASS\n%!"

(** Test publish convenience function *)
let test_publish conn =
  Printf.printf "Testing publish convenience function...\n%!";

  let result = ES.publish conn
    ~topic:test_topic
    ~source:"test/publish"
    ~event_type:"PublishedEvent"
    ~version:"1.0"
    ~data:"{\"convenient\": true}"
    ~metadata:[("key", "value")]
    ()
  in

  assert (result.seq > 0L);

  let event = ES.get_by_seq conn ~topic:test_topic ~seq:result.seq in
  assert (Option.is_some event);
  let e = Option.get event in
  assert (e.envelope.EE.type_ = "PublishedEvent");
  assert (EE.get_metadata e.envelope "key" = Some "value");

  Printf.printf "  publish: PASS\n%!"

(** Cleanup *)
let cleanup conn =
  Printf.printf "Cleaning up...\n%!";
  ES.drop_topic_table conn ~topic:test_topic;
  Printf.printf "  Cleanup complete\n%!"

(** Main test runner *)
let () =
  Printf.printf "=== Event Store Tests ===\n\n%!";

  let conn = get_test_conn () in

  (try
    setup conn;
    test_table_creation conn;
    test_append_and_read conn;
    test_multiple_events conn;
    test_batch_append conn;
    test_read_after conn;
    test_read_by_type conn;
    test_current_position conn;
    test_get_single conn;
    test_get_latest conn;
    test_event_count conn;
    test_list_topics conn;
    test_topic_stats conn;
    test_publish conn;
    cleanup conn;
  with e ->
    Printf.printf "Test failed with exception: %s\n%!" (Printexc.to_string e);
    cleanup conn;
    Pg_target.disconnect conn;
    exit 1);

  Pg_target.disconnect conn;
  Printf.printf "\n=== All Event Store Tests Passed ===\n%!"
