(** Test Topic Changefeed *)

module TC = Topic_changefeed
module EE = Event_envelope
module ES = Context_event_bus_store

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

(** Test context *)
let test_context = "test_changefeed"
let test_topic = EE.make_topic ~context:test_context ~name:"orders"

(** Setup *)
let setup conn =
  Printf.printf "Setting up test environment...\n%!";
  ES.drop_topic_table conn ~topic:test_topic;
  ES.ensure_topic_table conn ~topic:test_topic;
  Printf.printf "  Setup complete\n%!"

(** Test basic polling *)
let test_basic_poll conn =
  Printf.printf "Testing basic polling...\n%!";

  (* Create changefeed starting from beginning *)
  let feed = TC.create ~topic:test_topic ~start:TC.Beginning () in
  TC.init conn feed;

  (* Publish some events *)
  for i = 1 to 5 do
    let envelope = EE.create_envelope
      ~source:(Printf.sprintf "orders/order-%d" i)
      ~type_:"OrderCreated"
      ~version:"1.0"
      ~data:(Printf.sprintf {|{"order_id": "ord-%d"}|} i)
      ()
    in
    let _ = ES.append conn ~topic:test_topic ~envelope in
    ()
  done;

  (* Poll for events *)
  let events = TC.poll conn feed in
  assert (List.length events = 5);
  Printf.printf "  Polled %d events\n%!" (List.length events);

  (* Verify first event *)
  let first = List.hd events in
  assert (first.seq = 1L);
  assert (first.envelope.EE.type_ = "OrderCreated");

  (* Commit and poll again - should be empty *)
  TC.commit_batch feed events;
  let events2 = TC.poll conn feed in
  assert (List.length events2 = 0);
  Printf.printf "  After commit, polled %d events (expected 0)\n%!" (List.length events2);

  TC.close feed;
  Printf.printf "  Basic polling: PASS\n%!"

(** Test starting position *)
let test_start_position conn =
  Printf.printf "Testing start positions...\n%!";

  (* Add more events *)
  for i = 6 to 10 do
    let envelope = EE.create_envelope
      ~source:(Printf.sprintf "orders/order-%d" i)
      ~type_:"OrderCreated"
      ~version:"1.0"
      ~data:(Printf.sprintf {|{"order_id": "ord-%d"}|} i)
      ()
    in
    let _ = ES.append conn ~topic:test_topic ~envelope in
    ()
  done;

  (* Test Beginning - should get all 10 *)
  let feed1 = TC.create ~topic:test_topic ~start:TC.Beginning () in
  TC.init conn feed1;
  let events1 = TC.poll conn feed1 in
  assert (List.length events1 = 10);
  Printf.printf "  Beginning: got %d events\n%!" (List.length events1);
  TC.close feed1;

  (* Test AtPosition - start from position 5 *)
  let feed2 = TC.create ~topic:test_topic ~start:(TC.AtPosition 5L) () in
  TC.init conn feed2;
  let events2 = TC.poll conn feed2 in
  assert (List.length events2 = 5);  (* Events 6-10 *)
  Printf.printf "  AtPosition(5): got %d events\n%!" (List.length events2);
  TC.close feed2;

  (* Test Latest - should get none (no new events) *)
  let feed3 = TC.create ~topic:test_topic ~start:TC.Latest () in
  TC.init conn feed3;
  let events3 = TC.poll conn feed3 in
  assert (List.length events3 = 0);
  Printf.printf "  Latest: got %d events\n%!" (List.length events3);
  TC.close feed3;

  Printf.printf "  Start positions: PASS\n%!"

(** Test lag calculation *)
let test_lag conn =
  Printf.printf "Testing lag calculation...\n%!";

  let feed = TC.create ~topic:test_topic ~start:TC.Beginning () in
  TC.init conn feed;

  (* Initial lag should be 10 *)
  let initial_lag = TC.lag conn feed in
  assert (initial_lag = 10L);
  Printf.printf "  Initial lag: %Ld\n%!" initial_lag;

  (* Poll and commit half *)
  let events = TC.poll conn feed in
  let first_five = List.filteri (fun i _ -> i < 5) events in
  List.iter (fun e -> TC.commit feed ~position:e.TC.seq) first_five;

  let mid_lag = TC.lag conn feed in
  assert (mid_lag = 5L);
  Printf.printf "  After 5 commits, lag: %Ld\n%!" mid_lag;

  (* Commit remaining *)
  TC.commit_batch feed events;
  let final_lag = TC.lag conn feed in
  assert (final_lag = 0L);
  Printf.printf "  After all commits, lag: %Ld\n%!" final_lag;

  assert (TC.is_caught_up conn feed);
  Printf.printf "  is_caught_up: true\n%!";

  TC.close feed;
  Printf.printf "  Lag calculation: PASS\n%!"

(** Test multi-topic changefeed *)
let test_multi_topic conn =
  Printf.printf "Testing multi-topic changefeed...\n%!";

  (* Create second topic *)
  let topic2 = EE.make_topic ~context:test_context ~name:"shipments" in
  ES.ensure_topic_table conn ~topic:topic2;

  (* Add events to both topics *)
  for i = 1 to 3 do
    let envelope = EE.create_envelope
      ~source:(Printf.sprintf "shipments/ship-%d" i)
      ~type_:"ShipmentCreated"
      ~version:"1.0"
      ~data:(Printf.sprintf {|{"shipment_id": "ship-%d"}|} i)
      ()
    in
    let _ = ES.append conn ~topic:topic2 ~envelope in
    ()
  done;

  (* Create multi-topic feed *)
  let mt = TC.create_multi ~topics:[test_topic; topic2] ~start:TC.Beginning () in
  TC.init_multi conn mt;

  (* Poll should get events from both topics *)
  let events = TC.poll_multi conn mt in
  Printf.printf "  Multi-topic poll: got %d events\n%!" (List.length events);
  (* Should have 10 from orders + 3 from shipments = 13 *)
  assert (List.length events = 13);

  (* Verify we have both event types *)
  let order_events = List.filter (fun e ->
    e.TC.event.envelope.EE.type_ = "OrderCreated"
  ) events in
  let shipment_events = List.filter (fun e ->
    e.TC.event.envelope.EE.type_ = "ShipmentCreated"
  ) events in
  assert (List.length order_events = 10);
  assert (List.length shipment_events = 3);
  Printf.printf "  OrderCreated: %d, ShipmentCreated: %d\n%!"
    (List.length order_events) (List.length shipment_events);

  TC.close_multi mt;

  (* Cleanup second topic *)
  ES.drop_topic_table conn ~topic:topic2;

  Printf.printf "  Multi-topic changefeed: PASS\n%!"

(** Test blocking poll *)
let test_blocking_poll conn =
  Printf.printf "Testing blocking poll...\n%!";

  let feed = TC.create ~topic:test_topic ~start:TC.Latest ~poll_interval_ms:50 () in
  TC.init conn feed;

  (* Should timeout with no events *)
  let start = Unix.gettimeofday () in
  let events = TC.poll_blocking conn feed ~timeout_ms:200 in
  let elapsed = Unix.gettimeofday () -. start in
  assert (List.length events = 0);
  assert (elapsed >= 0.15);  (* Should have waited *)
  Printf.printf "  Blocking poll with timeout: elapsed %.2fs\n%!" elapsed;

  (* Add event and poll again *)
  let envelope = EE.create_envelope
    ~source:"orders/order-new"
    ~type_:"OrderCreated"
    ~version:"1.0"
    ~data:{|{"order_id": "ord-new"}|}
    ()
  in
  let _ = ES.append conn ~topic:test_topic ~envelope in

  let start2 = Unix.gettimeofday () in
  let events2 = TC.poll_blocking conn feed ~timeout_ms:1000 in
  let elapsed2 = Unix.gettimeofday () -. start2 in
  assert (List.length events2 = 1);
  Printf.printf "  Blocking poll with event: got %d, elapsed %.2fs\n%!"
    (List.length events2) elapsed2;

  TC.close feed;
  Printf.printf "  Blocking poll: PASS\n%!"

(** Test notify trigger creation *)
let test_notify_trigger conn =
  Printf.printf "Testing NOTIFY trigger...\n%!";

  (* Create trigger *)
  let created = TC.create_notify_trigger conn ~topic:test_topic in
  assert created;
  Printf.printf "  Created notify trigger\n%!";

  (* Verify trigger exists *)
  let table_name = EE.topic_table_name test_topic in
  let sql = Printf.sprintf
    "SELECT 1 FROM pg_trigger WHERE tgname = '%s_notify_trigger'"
    table_name
  in
  let result = Pg_target.query conn sql [] in
  assert (List.length result > 0);
  Printf.printf "  Trigger exists in pg_trigger\n%!";

  (* Drop trigger *)
  TC.drop_notify_trigger conn ~topic:test_topic;
  Printf.printf "  Dropped notify trigger\n%!";

  Printf.printf "  NOTIFY trigger: PASS\n%!"

(** Cleanup *)
let cleanup conn =
  Printf.printf "Cleaning up...\n%!";
  ES.drop_topic_table conn ~topic:test_topic;
  let sql = Printf.sprintf "DROP SCHEMA IF EXISTS %s CASCADE"
    (Pg_target.escape_identifier test_context) in
  (try Pg_target.execute conn sql [] with _ -> ());
  Printf.printf "  Cleanup complete\n%!"

(** Main test runner *)
let () =
  Printf.printf "=== Topic Changefeed Tests ===\n\n%!";

  let conn = get_test_conn () in

  (try
    setup conn;
    test_basic_poll conn;
    test_start_position conn;
    test_lag conn;
    test_multi_topic conn;
    test_blocking_poll conn;
    test_notify_trigger conn;
    cleanup conn;
  with e ->
    Printf.printf "Test failed with exception: %s\n%!" (Printexc.to_string e);
    Printf.printf "Backtrace:\n%s\n%!" (Printexc.get_backtrace ());
    cleanup conn;
    Pg_target.disconnect conn;
    exit 1);

  Pg_target.disconnect conn;
  Printf.printf "\n=== All Topic Changefeed Tests Passed ===\n%!"
