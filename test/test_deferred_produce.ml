(** Tests for deferred produce (acks=-1) in clustered Kafka server.

    Validates that handle_produce returns the correct produce_result variants,
    that pre-encoded responses contain correct error codes, and that HW
    resolution works. *)

(* --- Test harness --- *)

let tests_run = ref 0
let tests_passed = ref 0

let check name cond =
  incr tests_run;
  if cond then begin
    incr tests_passed;
    Printf.printf "  PASS: %s\n%!" name
  end else
    Printf.printf "  FAIL: %s\n%!" name

let section name = Printf.printf "\n=== %s ===\n%!" name

(* --- Helpers --- *)

let make_batch () =
  let batch = Kafka_record_batch.{
    base_offset = 0L;
    partition_leader_epoch = 0l;
    attributes = 0;
    last_offset_delta = 0l;
    first_timestamp = 1000L;
    max_timestamp = 1000L;
    producer_id = -1L;
    producer_epoch = -1;
    base_sequence = -1l;
    records = [{
      timestamp_delta = 0;
      offset_delta = 0;
      key = None;
      value = Some (Bytes.of_string "hello kafka");
      headers = [];
    }];
  } in
  Kafka_record_batch.encode batch

let make_produce_request ~acks ~topic ~partition batch_bytes =
  Kafka_types.{
    pr_transactional_id = None;
    pr_acks = acks;
    pr_timeout_ms = 5000l;
    pr_topics = [{
      ptd_topic = topic;
      ptd_partitions = [{
        ppd_partition = Int32.of_int partition;
        ppd_batch_buf = batch_bytes;
        ppd_batch_off = 0;
        ppd_batch_len = Bytes.length batch_bytes;
      }];
    }];
  }

let tmp_dir prefix =
  let dir = Printf.sprintf "/tmp/lattice-test-deferred-%s-%d" prefix (Unix.getpid ()) in
  ignore (Sys.command (Printf.sprintf "rm -rf %s && mkdir -p %s" dir dir));
  dir

let create_standalone_server data_dir =
  let config = Kafka_topic_config.create ~node_id:0 ~host:"localhost"
    ~port:9092 ~topics:[("bench", 2)] in
  let offset_tracker = Kafka_offset_tracker.create
    ~path:(data_dir ^ "/offsets") in
  Kafka_server.create ~config ~offset_tracker ~data_dir ~port:9092 ()

let create_cluster_server data_dir =
  (* Node 0 leads p0 (RF=2, ISR=[0;1]), node 1 leads p1 *)
  let cs = Kafka_cluster_state.create ~node_id:0 () in
  Kafka_cluster_state.update_assignments cs [
    { topic = "bench"; partition_id = 0; leader_node_id = 0;
      replica_node_ids = [0; 1]; isr_node_ids = [0; 1] };
    { topic = "bench"; partition_id = 1; leader_node_id = 1;
      replica_node_ids = [1; 0]; isr_node_ids = [1; 0] };
  ];
  let config = Kafka_topic_config.create ~node_id:0 ~host:"localhost"
    ~port:9092 ~topics:[("bench", 2)] in
  let offset_tracker = Kafka_offset_tracker.create
    ~path:(data_dir ^ "/offsets") in
  Kafka_server.create ~config ~offset_tracker ~data_dir
    ~cluster_state:cs ~port:9092 ()

(** Manually decode a produce response from framed bytes.
    Wire format: [4-byte size][4-byte correlation_id]
    [array of: [string topic][array of: [int32 partition][int16 error][int64 base_offset][int64 log_append_time]]]
    [int32 throttle_time] *)
let decode_produce_response_from_framed buf len =
  match Kafka_codec.read_framed buf ~off:0 ~len with
  | None -> failwith "read_framed returned None"
  | Some (payload, _consumed) ->
    let dec = Kafka_codec.Dec.of_bytes payload in
    let _correlation_id = Kafka_codec.Dec.int32 dec in
    let topics = Kafka_codec.Dec.array dec (fun dec ->
      let topic = Kafka_codec.Dec.string dec in
      let partitions = Kafka_codec.Dec.array dec (fun dec ->
        let partition = Kafka_codec.Dec.int32 dec in
        let error_code = Kafka_codec.Dec.int16 dec in
        let base_offset = Kafka_codec.Dec.int64 dec in
        let log_append_time = Kafka_codec.Dec.int64 dec in
        (partition, error_code, base_offset, log_append_time)
      ) in
      (topic, partitions)
    ) in
    let _throttle = Kafka_codec.Dec.int32 dec in
    topics

(* --- Tests --- *)

let test_standalone_acks_all () =
  section "Standalone acks=-1 (no cluster)";
  let data_dir = tmp_dir "standalone" in
  let server = create_standalone_server data_dir in
  let batch = make_batch () in
  let req = make_produce_request ~acks:(-1) ~topic:"bench" ~partition:0 batch in
  let result = Kafka_server.handle_produce server
    ~correlation_id:1l ~api_version:3 req in
  (match result with
   | Kafka_server.ProduceImmediate (Some _) ->
     check "standalone acks=-1 returns ProduceImmediate Some" true
   | Kafka_server.ProduceImmediate None ->
     check "standalone acks=-1 returns ProduceImmediate Some" false
   | Kafka_server.ProduceDeferred _ ->
     check "standalone acks=-1 returns ProduceImmediate Some" false);
  ignore (Sys.command (Printf.sprintf "rm -rf %s" data_dir))

let test_cluster_acks_1 () =
  section "Cluster acks=1";
  let data_dir = tmp_dir "cluster-acks1" in
  let server = create_cluster_server data_dir in
  let batch = make_batch () in
  let req = make_produce_request ~acks:1 ~topic:"bench" ~partition:0 batch in
  let result = Kafka_server.handle_produce server
    ~correlation_id:2l ~api_version:3 req in
  (match result with
   | Kafka_server.ProduceImmediate (Some _) ->
     check "cluster acks=1 returns ProduceImmediate Some" true
   | _ ->
     check "cluster acks=1 returns ProduceImmediate Some" false);
  ignore (Sys.command (Printf.sprintf "rm -rf %s" data_dir))

let test_cluster_acks_0 () =
  section "Cluster acks=0";
  let data_dir = tmp_dir "cluster-acks0" in
  let server = create_cluster_server data_dir in
  let batch = make_batch () in
  let req = make_produce_request ~acks:0 ~topic:"bench" ~partition:0 batch in
  let result = Kafka_server.handle_produce server
    ~correlation_id:3l ~api_version:3 req in
  (match result with
   | Kafka_server.ProduceImmediate None ->
     check "cluster acks=0 returns ProduceImmediate None" true
   | _ ->
     check "cluster acks=0 returns ProduceImmediate None" false);
  ignore (Sys.command (Printf.sprintf "rm -rf %s" data_dir))

let test_cluster_acks_all_deferred () =
  section "Cluster acks=-1 deferred";
  let data_dir = tmp_dir "cluster-deferred" in
  let server = create_cluster_server data_dir in
  let batch = make_batch () in
  let req = make_produce_request ~acks:(-1) ~topic:"bench" ~partition:0 batch in
  let now = Unix.gettimeofday () in
  let result = Kafka_server.handle_produce server
    ~correlation_id:4l ~api_version:3 req in
  (match result with
   | Kafka_server.ProduceDeferred d ->
     check "returns ProduceDeferred" true;
     check "has 1 target" (List.length d.targets = 1);
     let tgt = List.hd d.targets in
     check "target stream_id = bench-0" (tgt.stream_id = "bench-0");
     check "required_offset = 1L (one record)" (tgt.required_offset = 1L);
     check "response_len > 0" (d.response_len > 0);
     check "timeout_response_len > 0" (d.timeout_response_len > 0);
     check "deadline > now" (d.deadline > now)
   | _ ->
     check "returns ProduceDeferred" false;
     check "has 1 target" false;
     check "target stream_id = bench-0" false;
     check "required_offset = 1L (one record)" false;
     check "response_len > 0" false;
     check "timeout_response_len > 0" false;
     check "deadline > now" false);
  ignore (Sys.command (Printf.sprintf "rm -rf %s" data_dir))

let test_success_response_decode () =
  section "Success response decode";
  let data_dir = tmp_dir "decode-success" in
  let server = create_cluster_server data_dir in
  let batch = make_batch () in
  let req = make_produce_request ~acks:(-1) ~topic:"bench" ~partition:0 batch in
  let result = Kafka_server.handle_produce server
    ~correlation_id:5l ~api_version:3 req in
  (match result with
   | Kafka_server.ProduceDeferred d ->
     let topics = decode_produce_response_from_framed
       d.response_bytes d.response_len in
     check "decoded 1 topic" (List.length topics = 1);
     let (_topic, partitions) = List.hd topics in
     check "decoded 1 partition" (List.length partitions = 1);
     let (_part, error_code, _base_off, _lat) = List.hd partitions in
     check "success error_code = 0" (error_code = 0)
   | _ ->
     check "decoded 1 topic" false;
     check "decoded 1 partition" false;
     check "success error_code = 0" false);
  ignore (Sys.command (Printf.sprintf "rm -rf %s" data_dir))

let test_timeout_response_decode () =
  section "Timeout response decode";
  let data_dir = tmp_dir "decode-timeout" in
  let server = create_cluster_server data_dir in
  let batch = make_batch () in
  let req = make_produce_request ~acks:(-1) ~topic:"bench" ~partition:0 batch in
  let result = Kafka_server.handle_produce server
    ~correlation_id:6l ~api_version:3 req in
  (match result with
   | Kafka_server.ProduceDeferred d ->
     let topics = decode_produce_response_from_framed
       d.timeout_response_bytes d.timeout_response_len in
     check "decoded 1 topic" (List.length topics = 1);
     let (_topic, partitions) = List.hd topics in
     check "decoded 1 partition" (List.length partitions = 1);
     let (_part, error_code, _base_off, _lat) = List.hd partitions in
     check "timeout error_code = 7" (error_code = 7)
   | _ ->
     check "decoded 1 topic" false;
     check "decoded 1 partition" false;
     check "timeout error_code = 7" false);
  ignore (Sys.command (Printf.sprintf "rm -rf %s" data_dir))

let test_not_leader_partition () =
  section "Not-leader partition (p1, leader=node 1)";
  let data_dir = tmp_dir "not-leader" in
  let server = create_cluster_server data_dir in
  let batch = make_batch () in
  (* Produce to partition 1, where node 1 is leader (we are node 0) *)
  let req = make_produce_request ~acks:(-1) ~topic:"bench" ~partition:1 batch in
  let result = Kafka_server.handle_produce server
    ~correlation_id:7l ~api_version:3 req in
  (match result with
   | Kafka_server.ProduceImmediate (Some _) ->
     (* Should be immediate since the errored partition generates no target *)
     check "not-leader returns ProduceImmediate (no deferral)" true
   | _ ->
     check "not-leader returns ProduceImmediate (no deferral)" false);
  ignore (Sys.command (Printf.sprintf "rm -rf %s" data_dir))

let test_hw_resolution () =
  section "HW resolution check";
  let data_dir = tmp_dir "hw-resolution" in
  let server = create_cluster_server data_dir in
  let batch = make_batch () in
  let req = make_produce_request ~acks:(-1) ~topic:"bench" ~partition:0 batch in
  let result = Kafka_server.handle_produce server
    ~correlation_id:8l ~api_version:3 req in
  (match result with
   | Kafka_server.ProduceDeferred d ->
     let tgt = List.hd d.targets in
     (* Before update, HW should be < required_offset *)
     let hw_before = match Hashtbl.find_opt server.high_watermarks tgt.stream_id with
       | Some v -> v | None -> 0L in
     check "HW before update < required_offset"
       (hw_before < tgt.required_offset);
     (* Simulate replication ack by updating HW *)
     Kafka_server.update_high_watermark server
       ~stream_id:tgt.stream_id ~offset:tgt.required_offset;
     let hw_after = match Hashtbl.find_opt server.high_watermarks tgt.stream_id with
       | Some v -> v | None -> 0L in
     check "HW after update >= required_offset"
       (hw_after >= tgt.required_offset)
   | _ ->
     check "HW before update < required_offset" false;
     check "HW after update >= required_offset" false);
  ignore (Sys.command (Printf.sprintf "rm -rf %s" data_dir))

(* --- Main --- *)

let () =
  Printf.printf "Deferred Produce Tests\n%!";
  Printf.printf "======================\n%!";
  test_standalone_acks_all ();
  test_cluster_acks_1 ();
  test_cluster_acks_0 ();
  test_cluster_acks_all_deferred ();
  test_success_response_decode ();
  test_timeout_response_decode ();
  test_not_leader_partition ();
  test_hw_resolution ();
  Printf.printf "\n======================\n%!";
  Printf.printf "%d/%d tests passed\n%!" !tests_passed !tests_run;
  if !tests_passed < !tests_run then exit 1
