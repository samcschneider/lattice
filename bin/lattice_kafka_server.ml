(** Lattice Kafka Server — Kafka-compatible endpoint backed by Lattice sharded store.

    Usage:
      lattice-kafka-server [OPTIONS]

    Options:
      --port PORT           Kafka protocol port (default: 9092)
      --data-dir DIR        Data directory for RocksDB (default: /tmp/lattice-kafka)
      --topic NAME          Topic name (default: bench)
      --partitions N        Number of partitions (default: 6)
      --node-id N           Node ID (default: 0)
      --host HOST           Advertised hostname (default: localhost)
*)

let port = ref 9092
let data_dir = ref "/tmp/lattice-kafka"
let topic = ref "bench"
let partitions = ref 6
let node_id = ref 0
let host = ref "localhost"

let parse_args () =
  let args = Sys.argv in
  let i = ref 1 in
  while !i < Array.length args do
    (match args.(!i) with
     | "--port" ->
       incr i; port := int_of_string args.(!i)
     | "--data-dir" ->
       incr i; data_dir := args.(!i)
     | "--topic" ->
       incr i; topic := args.(!i)
     | "--partitions" ->
       incr i; partitions := int_of_string args.(!i)
     | "--node-id" ->
       incr i; node_id := int_of_string args.(!i)
     | "--host" ->
       incr i; host := args.(!i)
     | "--help" | "-h" ->
       Printf.printf "Usage: lattice-kafka-server [OPTIONS]\n";
       Printf.printf "  --port PORT         Kafka protocol port (default: 9092)\n";
       Printf.printf "  --data-dir DIR      Data directory (default: /tmp/lattice-kafka)\n";
       Printf.printf "  --topic NAME        Topic name (default: bench)\n";
       Printf.printf "  --partitions N      Number of partitions (default: 6)\n";
       Printf.printf "  --node-id N         Node ID (default: 0)\n";
       Printf.printf "  --host HOST         Advertised hostname (default: localhost)\n";
       exit 0
     | arg ->
       Printf.eprintf "Unknown argument: %s\n" arg;
       exit 1);
    incr i
  done

let () =
  parse_args ();
  Printf.printf "Lattice Kafka Server starting...\n%!";
  Printf.printf "  port=%d data-dir=%s topic=%s partitions=%d node-id=%d\n%!"
    !port !data_dir !topic !partitions !node_id;

  (* Create WAL-backed sharded store *)
  let store_path = !data_dir ^ "/store" in
  let shard_mgr = Wal_store.WALShardManager.create
    ~node_id:!node_id ~base_path:store_path
    ~durability:Sharded_store.Throughput () in

  (* Create offset tracker *)
  let tracker_path = !data_dir ^ "/offsets" in
  let offset_tracker = Kafka_offset_tracker.create ~path:tracker_path in

  (* Create HLC clock *)
  let hlc_clock = Hlc.create_clock ~node_id:!node_id () in

  (* Create topic config *)
  let config = Kafka_topic_config.create
    ~node_id:!node_id
    ~host:!host
    ~port:!port
    ~topics:[(!topic, !partitions)] in

  (* Create and run server *)
  let server = Kafka_server.create
    ~config ~shard_mgr ~offset_tracker ~hlc_clock ~port:!port in

  (* Handle SIGINT/SIGTERM for graceful shutdown *)
  let shutdown _ =
    Printf.printf "\nShutting down...\n%!";
    Kafka_server.stop server;
    Kafka_offset_tracker.close offset_tracker;
    Wal_store.WALShardManager.close_all shard_mgr
  in
  Sys.set_signal Sys.sigint (Sys.Signal_handle shutdown);
  Sys.set_signal Sys.sigterm (Sys.Signal_handle shutdown);

  Kafka_server.run server
