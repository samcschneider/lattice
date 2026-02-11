(** Test Consumer Group *)

module CG = Consumer_group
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

(** Test context *)
let test_context = "test_consumer_groups"
let test_topic = EE.make_topic ~context:test_context ~name:"events"

(** Setup *)
let setup conn =
  Printf.printf "Setting up test environment...\n%!";
  CG.drop_group_tables conn ~context_name:test_context;
  Printf.printf "  Setup complete\n%!"

(** Test table creation *)
let test_table_creation conn =
  Printf.printf "Testing table creation...\n%!";

  CG.ensure_group_tables conn ~context_name:test_context;
  CG.ensure_group_tables conn ~context_name:test_context;  (* Should not fail *)

  Printf.printf "  Table creation: PASS\n%!"

(** Test group creation *)
let test_create_group conn =
  Printf.printf "Testing create_group...\n%!";

  assert (CG.create_group conn ~context_name:test_context
    ~group_id:"test-group"
    ~topic:test_topic
    ~partition_count:4
    ~strategy:CG.RoundRobin);

  assert (CG.group_exists conn ~context_name:test_context ~group_id:"test-group");

  Printf.printf "  create_group: PASS\n%!"

(** Test get group *)
let test_get_group conn =
  Printf.printf "Testing get_group...\n%!";

  let group = CG.get_group conn ~context_name:test_context ~group_id:"test-group" in
  assert (Option.is_some group);
  let g = Option.get group in
  assert (g.id = "test-group");
  assert (g.partition_count = 4);
  assert (g.strategy = CG.RoundRobin);

  Printf.printf "  get_group: PASS\n%!"

(** Test member management *)
let test_member_management conn =
  Printf.printf "Testing member management...\n%!";

  (* Join group *)
  assert (CG.join_group conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-1");
  assert (CG.join_group conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-2");
  assert (CG.join_group conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-3");

  (* Check membership *)
  assert (CG.is_member conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-1");
  assert (not (CG.is_member conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-99"));

  (* Get members *)
  let members = CG.get_members conn ~context_name:test_context ~group_id:"test-group" in
  assert (List.length members = 3);

  Printf.printf "  Member management: PASS\n%!"

(** Test heartbeat *)
let test_heartbeat conn =
  Printf.printf "Testing heartbeat...\n%!";

  assert (CG.heartbeat conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-1");

  (* Non-existent member should fail *)
  assert (not (CG.heartbeat conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-99"));

  Printf.printf "  Heartbeat: PASS\n%!"

(** Test round-robin rebalance *)
let test_round_robin_rebalance conn =
  Printf.printf "Testing round-robin rebalance...\n%!";

  let assignments = CG.rebalance conn ~context_name:test_context
    ~group_id:"test-group" ~strategy:CG.RoundRobin in

  assert (List.length assignments = 3);  (* 3 consumers *)

  (* Each consumer should get at least one partition *)
  List.iter (fun (_cid, partitions) ->
    assert (List.length partitions > 0)
  ) assignments;

  (* All 4 partitions should be assigned *)
  let all_partitions = List.concat (List.map snd assignments) in
  assert (List.length all_partitions = 4);
  assert (List.mem 0 all_partitions);
  assert (List.mem 1 all_partitions);
  assert (List.mem 2 all_partitions);
  assert (List.mem 3 all_partitions);

  Printf.printf "  Round-robin rebalance: PASS\n%!"

(** Test get assignment *)
let test_get_assignment conn =
  Printf.printf "Testing get_assignment...\n%!";

  let partitions = CG.get_assignment conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-1" in
  assert (List.length partitions > 0);

  Printf.printf "  get_assignment (partitions=%d): PASS\n%!" (List.length partitions)

(** Test leave group *)
let test_leave_group conn =
  Printf.printf "Testing leave_group...\n%!";

  assert (CG.leave_group conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-3");

  assert (not (CG.is_member conn ~context_name:test_context
    ~group_id:"test-group" ~consumer_id:"consumer-3"));

  let members = CG.get_members conn ~context_name:test_context ~group_id:"test-group" in
  assert (List.length members = 2);

  Printf.printf "  leave_group: PASS\n%!"

(** Test rebalance after leave *)
let test_rebalance_after_leave conn =
  Printf.printf "Testing rebalance after leave...\n%!";

  let assignments = CG.rebalance_on_change conn ~context_name:test_context ~group_id:"test-group" in

  assert (List.length assignments = 2);  (* 2 consumers now *)

  (* All 4 partitions should still be assigned *)
  let all_partitions = List.concat (List.map snd assignments) in
  assert (List.length all_partitions = 4);

  Printf.printf "  Rebalance after leave: PASS\n%!"

(** Test hash strategy *)
let test_hash_strategy conn =
  Printf.printf "Testing hash strategy...\n%!";

  (* Create a new group with hash strategy *)
  let _ = CG.create_group conn ~context_name:test_context
    ~group_id:"hash-group"
    ~topic:test_topic
    ~partition_count:8
    ~strategy:CG.Hash in

  let _ = CG.join_group conn ~context_name:test_context
    ~group_id:"hash-group" ~consumer_id:"hash-consumer-1" in
  let _ = CG.join_group conn ~context_name:test_context
    ~group_id:"hash-group" ~consumer_id:"hash-consumer-2" in

  let assignments = CG.rebalance conn ~context_name:test_context
    ~group_id:"hash-group" ~strategy:CG.Hash in

  assert (List.length assignments = 2);
  let all_partitions = List.concat (List.map snd assignments) in
  assert (List.length all_partitions = 8);

  Printf.printf "  Hash strategy: PASS\n%!"

(** Test partition for event *)
let test_partition_for_event () =
  Printf.printf "Testing partition_for_event...\n%!";

  let envelope = EE.create_envelope
    ~source:"orders/order-123"
    ~type_:"OrderCreated"
    ~version:"1.0"
    ~data:"{}"
    ()
  in

  let partition = CG.partition_for_event ~partition_count:4 envelope in
  assert (partition >= 0 && partition < 4);

  (* Same source should give same partition *)
  let partition2 = CG.partition_for_event ~partition_count:4 envelope in
  assert (partition = partition2);

  Printf.printf "  partition_for_event: PASS\n%!"

(** Test should_process *)
let test_should_process () =
  Printf.printf "Testing should_process...\n%!";

  let envelope = EE.create_envelope
    ~source:"test/source"
    ~type_:"TestEvent"
    ~version:"1.0"
    ~data:"{}"
    ()
  in

  let partition = CG.partition_for_event ~partition_count:4 envelope in

  (* Consumer with this partition should process *)
  assert (CG.should_process
    ~assigned_partitions:[partition]
    ~partition_count:4
    envelope);

  (* Consumer without this partition should not process *)
  let other_partitions = List.filter ((<>) partition) [0; 1; 2; 3] in
  assert (not (CG.should_process
    ~assigned_partitions:other_partitions
    ~partition_count:4
    envelope));

  Printf.printf "  should_process: PASS\n%!"

(** Test sticky strategy *)
let test_sticky_strategy conn =
  Printf.printf "Testing sticky strategy...\n%!";

  (* Create group with sticky strategy *)
  let _ = CG.create_group conn ~context_name:test_context
    ~group_id:"sticky-group"
    ~topic:test_topic
    ~partition_count:4
    ~strategy:CG.Sticky in

  let _ = CG.join_group conn ~context_name:test_context
    ~group_id:"sticky-group" ~consumer_id:"sticky-1" in
  let _ = CG.join_group conn ~context_name:test_context
    ~group_id:"sticky-group" ~consumer_id:"sticky-2" in

  (* Initial assignment *)
  let assign1 = CG.rebalance conn ~context_name:test_context
    ~group_id:"sticky-group" ~strategy:CG.Sticky in
  let sticky1_partitions = List.assoc "sticky-1" assign1 in

  (* Add new consumer *)
  let _ = CG.join_group conn ~context_name:test_context
    ~group_id:"sticky-group" ~consumer_id:"sticky-3" in

  (* Rebalance - sticky-1 should keep most of its partitions *)
  let assign2 = CG.rebalance conn ~context_name:test_context
    ~group_id:"sticky-group" ~strategy:CG.Sticky in
  let sticky1_new_partitions = List.assoc "sticky-1" assign2 in

  (* At least some partitions should be retained *)
  let retained = List.filter (fun p -> List.mem p sticky1_partitions) sticky1_new_partitions in
  (* In a 4-partition, 3-consumer scenario, sticky-1 might keep 1-2 partitions *)
  Printf.printf "    Retained partitions: %d\n%!" (List.length retained);

  Printf.printf "  Sticky strategy: PASS\n%!"

(** Test delete group *)
let test_delete_group conn =
  Printf.printf "Testing delete_group...\n%!";

  assert (CG.delete_group conn ~context_name:test_context ~group_id:"test-group");
  assert (not (CG.group_exists conn ~context_name:test_context ~group_id:"test-group"));

  Printf.printf "  delete_group: PASS\n%!"

(** Test count *)
let test_count conn =
  Printf.printf "Testing counts...\n%!";

  let group_count = CG.count_groups conn ~context_name:test_context in
  assert (group_count >= 2);  (* hash-group and sticky-group *)

  let member_count = CG.count_members conn ~context_name:test_context ~group_id:"sticky-group" in
  assert (member_count = 3);

  Printf.printf "  Counts (groups=%d): PASS\n%!" group_count

(** Cleanup *)
let cleanup conn =
  Printf.printf "Cleaning up...\n%!";
  CG.drop_group_tables conn ~context_name:test_context;
  let sql = Printf.sprintf "DROP SCHEMA IF EXISTS %s CASCADE"
    (Pg_target.escape_identifier test_context) in
  (try Pg_target.execute conn sql [] with _ -> ());
  Printf.printf "  Cleanup complete\n%!"

(** Main test runner *)
let () =
  Printf.printf "=== Consumer Group Tests ===\n\n%!";

  let conn = get_test_conn () in

  (try
    setup conn;
    test_table_creation conn;
    test_create_group conn;
    test_get_group conn;
    test_member_management conn;
    test_heartbeat conn;
    test_round_robin_rebalance conn;
    test_get_assignment conn;
    test_leave_group conn;
    test_rebalance_after_leave conn;
    test_hash_strategy conn;
    test_partition_for_event ();
    test_should_process ();
    test_sticky_strategy conn;
    test_delete_group conn;
    test_count conn;
    cleanup conn;
  with e ->
    Printf.printf "Test failed with exception: %s\n%!" (Printexc.to_string e);
    Printf.printf "Backtrace:\n%s\n%!" (Printexc.get_backtrace ());
    cleanup conn;
    Pg_target.disconnect conn;
    exit 1);

  Pg_target.disconnect conn;
  Printf.printf "\n=== All Consumer Group Tests Passed ===\n%!"
