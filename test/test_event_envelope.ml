(** Test Event Envelope Types and Serialization *)

module EE = Event_envelope

(** Test topic creation and string conversion *)
let test_topic_string () =
  Printf.printf "Testing topic string conversion...\n%!";

  let topic = EE.make_topic ~context:"orders" ~name:"events" in
  assert (EE.topic_to_string topic = "orders.events");

  let parsed = EE.topic_of_string "payments.completed" in
  assert (parsed.context = "payments");
  assert (parsed.name = "completed");

  (* Test default context *)
  let simple = EE.topic_of_string ~default_context:"mycontext" "mytopic" in
  assert (simple.context = "mycontext");
  assert (simple.name = "mytopic");

  Printf.printf "  Topic string conversion: PASS\n%!"

(** Test topic pattern matching *)
let test_topic_patterns () =
  Printf.printf "Testing topic patterns...\n%!";

  let topic = EE.make_topic ~context:"orders" ~name:"created" in

  (* Exact match *)
  let exact = EE.parse_topic_pattern "orders.created" in
  assert (EE.topic_matches_pattern exact topic);

  let no_match = EE.parse_topic_pattern "orders.updated" in
  assert (not (EE.topic_matches_pattern no_match topic));

  (* Context wildcard *)
  let context_wild = EE.parse_topic_pattern "orders.*" in
  assert (EE.topic_matches_pattern context_wild topic);

  let other_context = EE.parse_topic_pattern "payments.*" in
  assert (not (EE.topic_matches_pattern other_context topic));

  (* Full wildcard *)
  let full_wild = EE.parse_topic_pattern "*" in
  assert (EE.topic_matches_pattern full_wild topic);

  Printf.printf "  Topic pattern matching: PASS\n%!"

(** Test envelope creation *)
let test_envelope_creation () =
  Printf.printf "Testing envelope creation...\n%!";

  let env = EE.create_envelope
    ~source:"orders/order/ord-123"
    ~type_:"OrderCreated"
    ~version:"1.0"
    ~data:"{\"order_id\": \"ord-123\", \"amount\": 100}"
    ~metadata:[("correlation_id", "corr-456")]
    ()
  in

  assert (String.length env.id > 0);  (* UUID generated *)
  assert (env.source = "orders/order/ord-123");
  assert (env.type_ = "OrderCreated");
  assert (env.type_version = "1.0");
  assert (List.assoc_opt "correlation_id" env.metadata = Some "corr-456");

  Printf.printf "  Envelope creation: PASS\n%!"

(** Test envelope from actor *)
let test_from_actor () =
  Printf.printf "Testing from_actor...\n%!";

  let env = EE.from_actor
    ~context_name:"orders"
    ~actor_type:"order"
    ~actor_id:"ord-123"
    ~event_type:"OrderPlaced"
    ~version:"2.0"
    ~data:"{\"status\": \"placed\"}"
    ()
  in

  assert (env.source = "orders/order/ord-123");
  assert (env.type_ = "OrderPlaced");
  assert (env.type_version = "2.0");

  Printf.printf "  from_actor: PASS\n%!"

(** Helper: check if string contains pattern *)
let contains_str haystack needle =
  try
    let _ = Str.search_forward (Str.regexp_string needle) haystack 0 in
    true
  with Not_found -> false

(** Test JSON serialization *)
let test_json_serialization () =
  Printf.printf "Testing JSON serialization...\n%!";

  let env = EE.create_envelope
    ~source:"test/source"
    ~type_:"TestEvent"
    ~version:"1.0"
    ~data:"{\"key\": \"value\", \"count\": 42}"
    ~metadata:[("trace_id", "trace-789"); ("custom", "attr")]
    ()
  in

  let json = EE.to_json env in

  (* Verify JSON contains expected values *)
  assert (String.length json > 100);
  assert (contains_str json "\"id\"");
  assert (contains_str json "\"source\"");
  assert (contains_str json "\"type\"");
  assert (contains_str json "TestEvent");
  assert (contains_str json "trace_id");

  Printf.printf "  JSON serialization: PASS\n%!"

(** Test JSON round-trip *)
let test_json_roundtrip () =
  Printf.printf "Testing JSON round-trip...\n%!";

  let original = EE.create_envelope
    ~source:"roundtrip/test/rt-1"
    ~type_:"RoundtripEvent"
    ~version:"3.5"
    ~data:"{\"nested\": {\"value\": 123}, \"array\": [1, 2, 3]}"
    ~metadata:[("meta1", "value1"); ("meta2", "value2")]
    ()
  in

  let json = EE.to_json original in
  let parsed = EE.of_json json in

  assert (parsed.id = original.id);
  assert (parsed.source = original.source);
  assert (parsed.type_ = original.type_);
  assert (parsed.type_version = original.type_version);
  assert (Hlc.box_int64 parsed.time.Hlc.wall_ms = Hlc.box_int64 original.time.Hlc.wall_ms);
  assert (parsed.time.Hlc.logical = original.time.Hlc.logical);
  assert (parsed.time.Hlc.node_id = original.time.Hlc.node_id);
  (* Data should be preserved *)
  assert (String.length parsed.data > 10);
  (* Metadata should be preserved *)
  assert (List.length parsed.metadata = 2);

  Printf.printf "  JSON round-trip: PASS\n%!"

(** Test metadata operations *)
let test_metadata () =
  Printf.printf "Testing metadata operations...\n%!";

  let env = EE.create_envelope
    ~source:"test"
    ~type_:"Test"
    ~version:"1.0"
    ~data:"{}"
    ~metadata:[("key1", "val1")]
    ()
  in

  assert (EE.get_metadata env "key1" = Some "val1");
  assert (EE.get_metadata env "missing" = None);

  let env2 = EE.with_metadata env "key2" "val2" in
  assert (EE.get_metadata env2 "key2" = Some "val2");
  assert (EE.get_metadata env2 "key1" = Some "val1");

  (* Update existing key *)
  let env3 = EE.with_metadata env2 "key1" "updated" in
  assert (EE.get_metadata env3 "key1" = Some "updated");

  Printf.printf "  Metadata operations: PASS\n%!"

(** Test HLC time operations *)
let test_hlc_time () =
  Printf.printf "Testing HLC time operations...\n%!";

  let clock = Hlc.create_clock ~node_id:1 () in
  let t1 = Hlc.tick clock in
  let t2 = Hlc.tick clock in

  let env1 = EE.create_envelope ~source:"test" ~type_:"Test" ~version:"1.0" ~data:"{}" ~time:t1 () in
  let env2 = EE.create_envelope ~source:"test" ~type_:"Test" ~version:"1.0" ~data:"{}" ~time:t2 () in

  assert (EE.compare_by_time env1 env2 < 0);
  assert (EE.compare_by_time env2 env1 > 0);
  assert (EE.compare_by_time env1 env1 = 0);

  Printf.printf "  HLC time operations: PASS\n%!"

(** Test table name generation *)
let test_table_names () =
  Printf.printf "Testing table name generation...\n%!";

  let topic = EE.make_topic ~context:"orders" ~name:"events" in

  assert (EE.topic_table_name topic = "_events_events");
  assert (EE.topic_table_fqn topic = "orders._events_events");

  Printf.printf "  Table name generation: PASS\n%!"

(** Test special character escaping *)
let test_escaping () =
  Printf.printf "Testing special character escaping...\n%!";

  let env = EE.create_envelope
    ~source:"test/with\"quotes"
    ~type_:"Event\nWith\tSpecial"
    ~version:"1.0"
    ~data:"{\"text\": \"line1\\nline2\"}"
    ()
  in

  let json = EE.to_json env in
  let parsed = EE.of_json json in

  assert (parsed.source = "test/with\"quotes");
  assert (parsed.type_ = "Event\nWith\tSpecial");

  Printf.printf "  Special character escaping: PASS\n%!"

(** Test UUID generation uniqueness *)
let test_uuid_uniqueness () =
  Printf.printf "Testing UUID uniqueness...\n%!";

  let uuids = List.init 1000 (fun _ -> EE.make_uuid ()) in
  let unique_count = List.length (List.sort_uniq String.compare uuids) in
  assert (unique_count = 1000);

  Printf.printf "  UUID uniqueness (1000 unique): PASS\n%!"

(** Main test runner *)
let () =
  Printf.printf "=== Event Envelope Tests ===\n\n%!";

  test_topic_string ();
  test_topic_patterns ();
  test_envelope_creation ();
  test_from_actor ();
  test_json_serialization ();
  test_json_roundtrip ();
  test_metadata ();
  test_hlc_time ();
  test_table_names ();
  test_escaping ();
  test_uuid_uniqueness ();

  Printf.printf "\n=== All Event Envelope Tests Passed ===\n%!"
