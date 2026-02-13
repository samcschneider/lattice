(** Unit tests for raw batch replication (Phase 1).
    Tests RawBatchSender/Receiver in-process without networking. *)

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

(* --- Proto encode/decode roundtrip for RawBatch messages --- *)

let test_raw_batch_proto () =
  section "RawBatch Proto roundtrip";

  (* ReplicateRawBatch *)
  let batch_data = Bytes.make 128 'X' in
  let msg = Wal_replication.ReplicateRawBatch {
    partition_id = 3;
    base_offset = 42L;
    record_count = 10;
    batch_bytes = batch_data;
    batch_len = 128;
  } in
  let encoded = Wal_replication.Proto.encode_message msg in
  let decoded = Wal_replication.Proto.decode_message encoded in
  (match decoded with
   | Wal_replication.ReplicateRawBatch r ->
       check "partition_id" (r.partition_id = 3);
       check "base_offset" (r.base_offset = 42L);
       check "record_count" (r.record_count = 10);
       check "batch_len" (r.batch_len = 128);
       check "batch_bytes content" (Bytes.get r.batch_bytes 0 = 'X')
   | _ -> check "ReplicateRawBatch variant" false);

  (* RawBatchAck *)
  let ack = Wal_replication.RawBatchAck {
    partition_id = 5;
    acked_offset = 100L;
    success = true;
    error = None;
  } in
  let enc_ack = Wal_replication.Proto.encode_message ack in
  let dec_ack = Wal_replication.Proto.decode_message enc_ack in
  (match dec_ack with
   | Wal_replication.RawBatchAck r ->
       check "ack partition_id" (r.partition_id = 5);
       check "ack acked_offset" (r.acked_offset = 100L);
       check "ack success" r.success;
       check "ack no error" (r.error = None)
   | _ -> check "RawBatchAck variant" false);

  (* RawBatchAck with error *)
  let ack_err = Wal_replication.RawBatchAck {
    partition_id = 2;
    acked_offset = 50L;
    success = false;
    error = Some "disk full";
  } in
  let enc_err = Wal_replication.Proto.encode_message ack_err in
  let dec_err = Wal_replication.Proto.decode_message enc_err in
  (match dec_err with
   | Wal_replication.RawBatchAck r ->
       check "ack_err not success" (not r.success);
       check "ack_err error msg" (r.error = Some "disk full")
   | _ -> check "RawBatchAck error variant" false);

  (* RawBatchNack *)
  let nack = Wal_replication.RawBatchNack {
    partition_id = 1;
    reason = "partition not registered";
    replay_from_offset = Some 25L;
  } in
  let enc_nack = Wal_replication.Proto.encode_message nack in
  let dec_nack = Wal_replication.Proto.decode_message enc_nack in
  (match dec_nack with
   | Wal_replication.RawBatchNack r ->
       check "nack partition_id" (r.partition_id = 1);
       check "nack reason" (r.reason = "partition not registered");
       check "nack replay_from" (r.replay_from_offset = Some 25L)
   | _ -> check "RawBatchNack variant" false);

  (* RawBatchNack without replay offset *)
  let nack2 = Wal_replication.RawBatchNack {
    partition_id = 0;
    reason = "unknown";
    replay_from_offset = None;
  } in
  let enc_nack2 = Wal_replication.Proto.encode_message nack2 in
  let dec_nack2 = Wal_replication.Proto.decode_message enc_nack2 in
  (match dec_nack2 with
   | Wal_replication.RawBatchNack r ->
       check "nack2 no replay" (r.replay_from_offset = None)
   | _ -> check "RawBatchNack no-replay variant" false)

(* --- RawBatchSender/Receiver in-process replication --- *)

let test_sender_receiver () =
  section "RawBatchSender/Receiver in-process";

  (* Simulated batch storage *)
  let leader_batches : (int64 * int * bytes * int) list ref = ref [] in
  let follower_batches : (int64 * int * bytes * int) list ref = ref [] in

  (* Produce some batches on "leader" *)
  for i = 0 to 9 do
    let base_offset = Int64.of_int (i * 100) in
    let data = Bytes.make 64 (Char.chr (65 + i)) in
    leader_batches := (base_offset, 100, data, 64) :: !leader_batches
  done;
  leader_batches := List.rev !leader_batches;

  check "10 leader batches" (List.length !leader_batches = 10);

  (* Create sender *)
  let sender = Wal_replication.RawBatchSender.create ~node_id:0 () in

  (* Register batch reader that reads from leader_batches *)
  let reader : Wal_replication.RawBatchSender.batch_reader =
    fun ~partition_id:_ ~from_offset f ->
      List.iter (fun (base_offset, record_count, data, len) ->
        if base_offset >= from_offset then
          f ~base_offset ~record_count data len
      ) !leader_batches
  in
  Wal_replication.RawBatchSender.register_partition sender ~partition_id:0 ~reader;
  Wal_replication.RawBatchSender.add_follower sender ~partition_id:0 ~follower_node:1;

  (* Create receiver *)
  let receiver = Wal_replication.RawBatchReceiver.create ~node_id:1 () in

  (* Register batch writer that appends to follower_batches *)
  let writer : Wal_replication.RawBatchReceiver.batch_writer =
    fun ~partition_id:_ ~base_offset ~record_count batch_bytes batch_len ->
      follower_batches := (base_offset, record_count,
                           Bytes.sub batch_bytes 0 batch_len, batch_len)
                          :: !follower_batches;
      let new_end = Int64.add base_offset (Int64.of_int record_count) in
      Ok new_end
  in
  Wal_replication.RawBatchReceiver.register_partition receiver ~partition_id:0 ~writer;

  (* Get first replication batch from sender *)
  let batch1 = Wal_replication.RawBatchSender.get_replication_batch sender
    ~partition_id:0 ~follower_node:1 in
  check "got replication batch" (batch1 <> None);

  (match batch1 with
   | Some (Wal_replication.ReplicateRawBatch r) ->
       check "first batch offset=0" (r.base_offset = 0L);
       check "first batch count=100" (r.record_count = 100);
       check "first batch len=64" (r.batch_len = 64);

       (* Send to receiver *)
       let response = Wal_replication.RawBatchReceiver.handle_message receiver
         (Wal_replication.ReplicateRawBatch r) in
       (match response with
        | Some (Wal_replication.RawBatchAck ack) ->
            check "ack success" ack.success;
            check "ack offset=100" (ack.acked_offset = 100L);

            (* Feed ack back to sender *)
            Wal_replication.RawBatchSender.handle_ack sender
              ~partition_id:0 ~follower_node:1
              ~acked_offset:ack.acked_offset ~success:true;

            (* Verify sender updated acked offset *)
            let acked = Wal_replication.RawBatchSender.get_acked_offset sender
              ~partition_id:0 ~follower_node:1 in
            check "sender acked=100" (acked = Some 100L)
        | _ -> check "expected RawBatchAck" false)
   | _ -> check "expected ReplicateRawBatch" false);

  (* Verify follower received data *)
  check "follower got 1 batch" (List.length !follower_batches = 1);

  (* Get next batch — should start from offset 100 *)
  let batch2 = Wal_replication.RawBatchSender.get_replication_batch sender
    ~partition_id:0 ~follower_node:1 in
  (match batch2 with
   | Some (Wal_replication.ReplicateRawBatch r) ->
       check "second batch offset=100" (r.base_offset = 100L)
   | _ -> check "expected second batch" false);

  (* Test receiver for unregistered partition *)
  let unreg = Wal_replication.RawBatchReceiver.handle_message receiver
    (Wal_replication.ReplicateRawBatch {
      partition_id = 99;
      base_offset = 0L;
      record_count = 1;
      batch_bytes = Bytes.create 10;
      batch_len = 10;
    }) in
  (match unreg with
   | Some (Wal_replication.RawBatchNack nack) ->
       check "nack for unregistered" (String.length nack.reason > 0)
   | _ -> check "expected RawBatchNack" false)

(* --- Back-pressure test --- *)

let test_backpressure () =
  section "Back-pressure";
  let config = { Wal_replication.default_config with max_pending = 2 } in
  let sender = Wal_replication.RawBatchSender.create ~node_id:0 ~config () in

  let reader : Wal_replication.RawBatchSender.batch_reader =
    fun ~partition_id:_ ~from_offset:_ f ->
      f ~base_offset:0L ~record_count:1 (Bytes.create 10) 10
  in
  Wal_replication.RawBatchSender.register_partition sender ~partition_id:0 ~reader;
  Wal_replication.RawBatchSender.add_follower sender ~partition_id:0 ~follower_node:1;

  (* Get batches until back-pressure kicks in *)
  let b1 = Wal_replication.RawBatchSender.get_replication_batch sender
    ~partition_id:0 ~follower_node:1 in
  check "batch 1 ok" (b1 <> None);
  let b2 = Wal_replication.RawBatchSender.get_replication_batch sender
    ~partition_id:0 ~follower_node:1 in
  check "batch 2 ok" (b2 <> None);
  let b3 = Wal_replication.RawBatchSender.get_replication_batch sender
    ~partition_id:0 ~follower_node:1 in
  check "batch 3 blocked (back-pressure)" (b3 = None);

  (* Ack to release back-pressure *)
  Wal_replication.RawBatchSender.handle_ack sender
    ~partition_id:0 ~follower_node:1 ~acked_offset:1L ~success:true;
  let b4 = Wal_replication.RawBatchSender.get_replication_batch sender
    ~partition_id:0 ~follower_node:1 in
  check "batch 4 ok (after ack)" (b4 <> None)

(* --- Nack/replay test --- *)

let test_nack_replay () =
  section "Nack and replay";
  let sender = Wal_replication.RawBatchSender.create ~node_id:0 () in

  let reader : Wal_replication.RawBatchSender.batch_reader =
    fun ~partition_id:_ ~from_offset f ->
      if from_offset <= 50L then
        f ~base_offset:50L ~record_count:10 (Bytes.create 10) 10
  in
  Wal_replication.RawBatchSender.register_partition sender ~partition_id:0 ~reader;
  Wal_replication.RawBatchSender.add_follower sender ~partition_id:0 ~follower_node:1;

  (* Advance acked offset *)
  Wal_replication.RawBatchSender.handle_ack sender
    ~partition_id:0 ~follower_node:1 ~acked_offset:100L ~success:true;

  (* Nack with replay from 50 *)
  Wal_replication.RawBatchSender.handle_nack sender
    ~partition_id:0 ~follower_node:1 ~replay_from_offset:(Some 50L);

  let acked = Wal_replication.RawBatchSender.get_acked_offset sender
    ~partition_id:0 ~follower_node:1 in
  check "acked reset to 50" (acked = Some 50L);

  let batch = Wal_replication.RawBatchSender.get_replication_batch sender
    ~partition_id:0 ~follower_node:1 in
  (match batch with
   | Some (Wal_replication.ReplicateRawBatch r) ->
       check "replay from 50" (r.base_offset = 50L)
   | _ -> check "expected replay batch" false)

(* --- Cluster message roundtrip --- *)

let test_cluster_raw_batch_message () =
  section "Cluster RawBatchReplicationMessage";
  let inner = Wal_replication.ReplicateRawBatch {
    partition_id = 7;
    base_offset = 999L;
    record_count = 50;
    batch_bytes = Bytes.make 32 'Z';
    batch_len = 32;
  } in
  let cluster_msg = Cluster.RawBatchReplicationMessage { from_node = 1; msg = inner } in
  let encoded = Cluster.Proto.encode_message cluster_msg in
  let decoded = Cluster.Proto.decode_message encoded in
  (match decoded with
   | Cluster.RawBatchReplicationMessage { msg; _ } ->
       (match msg with
        | Wal_replication.ReplicateRawBatch r ->
            check "cluster partition_id" (r.partition_id = 7);
            check "cluster base_offset" (r.base_offset = 999L);
            check "cluster record_count" (r.record_count = 50);
            check "cluster batch_len" (r.batch_len = 32)
        | _ -> check "inner ReplicateRawBatch" false)
   | _ -> check "RawBatchReplicationMessage variant" false)

(* --- Kafka cluster state --- *)

let test_kafka_cluster_state () =
  section "Kafka cluster state";
  let cs = Kafka_cluster_state.create ~node_id:0 () in

  (* Set up assignments *)
  Kafka_cluster_state.update_assignments cs [
    { topic = "bench"; partition_id = 0;
      leader_node_id = 0; replica_node_ids = [0; 1];
      isr_node_ids = [0; 1] };
    { topic = "bench"; partition_id = 1;
      leader_node_id = 1; replica_node_ids = [1; 2];
      isr_node_ids = [1; 2] };
    { topic = "bench"; partition_id = 2;
      leader_node_id = 2; replica_node_ids = [2; 0];
      isr_node_ids = [2; 0] };
  ];

  check "is_leader p0" (Kafka_cluster_state.is_leader cs ~stream_id:"bench-0");
  check "not leader p1" (not (Kafka_cluster_state.is_leader cs ~stream_id:"bench-1"));
  check "leader p1 = 1" (Kafka_cluster_state.get_leader cs ~stream_id:"bench-1" = Some 1);

  let assignments = Kafka_cluster_state.all_assignments_for_topic cs "bench" in
  check "3 assignments" (List.length assignments = 3);
  check "sorted by partition"
    ((List.hd assignments).partition_id = 0);

  (* Update ISR *)
  Kafka_cluster_state.update_isr cs ~stream_id:"bench-0" ~isr:[0];
  (match Kafka_cluster_state.get_assignment cs ~stream_id:"bench-0" with
   | Some a -> check "isr shrunk" (a.isr_node_ids = [0])
   | None -> check "assignment exists" false);

  (* Set brokers *)
  Kafka_cluster_state.set_brokers cs [(0, "host0", 9092); (1, "host1", 9092)];
  let brokers = Kafka_cluster_state.get_brokers cs in
  check "2 brokers" (List.length brokers = 2)

(* --- Offset tracker set_end_offset --- *)

let test_offset_tracker_set_end () =
  section "Offset tracker set_end_offset";
  let dir = "/tmp/test-kafka-repl-offsets" in
  (try Unix.mkdir dir 0o755 with Unix.Unix_error (Unix.EEXIST, _, _) -> ());
  let tracker = Kafka_offset_tracker.create ~path:dir in

  (* Assign some offsets normally *)
  let base = Kafka_offset_tracker.assign_offsets tracker ~stream_id:"test-0" ~count:50 in
  check "base=0" (base = 0L);
  check "end=50" (Kafka_offset_tracker.log_end_offset tracker ~stream_id:"test-0" = 50L);

  (* Set end offset (follower advancing) *)
  Kafka_offset_tracker.set_end_offset tracker ~stream_id:"test-0" ~offset:100L;
  check "end=100 after set" (Kafka_offset_tracker.log_end_offset tracker ~stream_id:"test-0" = 100L);

  (* set_end_offset should not go backwards *)
  Kafka_offset_tracker.set_end_offset tracker ~stream_id:"test-0" ~offset:50L;
  check "end still 100" (Kafka_offset_tracker.log_end_offset tracker ~stream_id:"test-0" = 100L);

  Kafka_offset_tracker.close tracker;
  (* Cleanup *)
  (try Sys.remove (dir ^ "/test-0.meta") with _ -> ());
  (try Unix.rmdir dir with _ -> ())

(* --- Virtual shard mapping --- *)

let test_virtual_shard_mapping () =
  section "Virtual shard mapping";
  let meta = Cluster_metadata.create ~num_shards:6 () in
  check "mapping size" (Array.length meta.virtual_shard_mapping = 65536);
  (* Virtual shard 0 maps to physical 0 *)
  check "vshard 0 -> phys 0" (meta.virtual_shard_mapping.(0) = 0);
  (* Virtual shard 6 maps to physical 0 (mod 6) *)
  check "vshard 6 -> phys 0" (meta.virtual_shard_mapping.(6) = 0);
  (* Virtual shard 1 maps to physical 1 *)
  check "vshard 1 -> phys 1" (meta.virtual_shard_mapping.(1) = 1);

  (* physical_partition_for_key *)
  let p = Cluster_metadata.physical_partition_for_key meta "some-actor-id" in
  check "partition in range" (p >= 0 && p < 6)

(* --- Run all tests --- *)

let () =
  Printf.printf "Kafka Replication Tests\n%!";
  Printf.printf "=======================\n%!";
  test_raw_batch_proto ();
  test_sender_receiver ();
  test_backpressure ();
  test_nack_replay ();
  test_cluster_raw_batch_message ();
  test_kafka_cluster_state ();
  test_offset_tracker_set_end ();
  test_virtual_shard_mapping ();
  Printf.printf "\n=======================\n%!";
  Printf.printf "%d/%d tests passed\n%!" !tests_passed !tests_run;
  if !tests_passed < !tests_run then exit 1
