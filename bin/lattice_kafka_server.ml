(** Lattice Kafka Server — Kafka-compatible endpoint with zero-copy storage.

    Usage:
      lattice-kafka-server [OPTIONS]

    Options:
      --port PORT              Kafka protocol port (default: 9092)
      --data-dir DIR           Data directory (default: /tmp/lattice-kafka)
      --topic NAME             Topic name (default: bench)
      --partitions N           Number of partitions (default: 6)
      --node-id N              Node ID (default: 0)
      --host HOST              Advertised hostname (default: localhost)
      --domains N              Number of io_uring domains (default: 1)
      --enable-key-index       Enable RocksDB key indexing
      --cluster                Enable cluster mode
      --cluster-port PORT      Cluster communication port (default: 7000)
      --peers ID:HOST:CPORT:KPORT,...  Static peer list
      --replication-factor N   Replication factor (default: 2)
      --discovery-mode MODE    "static" or "dns" (default: static)
      --service-name NAME      K8s headless service name
      --namespace NS           K8s namespace
      --expected-replicas N    Expected number of replicas for DNS discovery
*)

let port = ref 9092
let data_dir = ref "/tmp/lattice-kafka"
let topic = ref "bench"
let partitions = ref 6
let node_id = ref 0
let host = ref "localhost"
let domains = ref 1
let enable_key_index = ref false
let cluster_mode = ref false
let cluster_port = ref 7000
let peers_str = ref ""
let replication_factor = ref 2
let discovery_mode = ref "static"
let service_name = ref "lattice-headless"
let namespace = ref "lattice-bench"
let expected_replicas = ref 3

let parse_peers s =
  if s = "" then []
  else
    String.split_on_char ',' s |> List.map (fun entry ->
      match String.split_on_char ':' entry with
      | [id; h; cp; kp] ->
          { Kafka_cluster_node.peer_id = int_of_string id;
            peer_host = h;
            peer_cluster_port = int_of_string cp;
            peer_kafka_port = int_of_string kp }
      | _ ->
          Printf.eprintf "Invalid peer format: %s (expected id:host:cluster_port:kafka_port)\n" entry;
          exit 1
    )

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
     | "--domains" ->
       incr i; domains := int_of_string args.(!i)
     | "--enable-key-index" ->
       enable_key_index := true
     | "--cluster" ->
       cluster_mode := true
     | "--cluster-port" ->
       incr i; cluster_port := int_of_string args.(!i)
     | "--peers" ->
       incr i; peers_str := args.(!i)
     | "--replication-factor" ->
       incr i; replication_factor := int_of_string args.(!i)
     | "--discovery-mode" ->
       incr i; discovery_mode := args.(!i)
     | "--service-name" ->
       incr i; service_name := args.(!i)
     | "--namespace" ->
       incr i; namespace := args.(!i)
     | "--expected-replicas" ->
       incr i; expected_replicas := int_of_string args.(!i)
     | "--help" | "-h" ->
       Printf.printf "Usage: lattice-kafka-server [OPTIONS]\n";
       Printf.printf "  --port PORT              Kafka protocol port (default: 9092)\n";
       Printf.printf "  --data-dir DIR           Data directory (default: /tmp/lattice-kafka)\n";
       Printf.printf "  --topic NAME             Topic name (default: bench)\n";
       Printf.printf "  --partitions N           Number of partitions (default: 6)\n";
       Printf.printf "  --node-id N              Node ID (default: 0)\n";
       Printf.printf "  --host HOST              Advertised hostname (default: localhost)\n";
       Printf.printf "  --domains N              Number of io_uring domains (default: 1)\n";
       Printf.printf "  --enable-key-index       Enable RocksDB key index\n";
       Printf.printf "  --cluster                Enable cluster mode\n";
       Printf.printf "  --cluster-port PORT      Cluster comm port (default: 7000)\n";
       Printf.printf "  --peers ID:HOST:CP:KP,.. Static peer list\n";
       Printf.printf "  --replication-factor N   RF (default: 2)\n";
       Printf.printf "  --discovery-mode MODE    \"static\" or \"dns\"\n";
       Printf.printf "  --service-name NAME      K8s headless service\n";
       Printf.printf "  --namespace NS           K8s namespace\n";
       Printf.printf "  --expected-replicas N    Expected node count\n";
       exit 0
     | arg ->
       Printf.eprintf "Unknown argument: %s\n" arg;
       exit 1);
    incr i
  done

let () =
  parse_args ();
  (* Ignore SIGPIPE — non-blocking socket writes can trigger it *)
  Sys.set_signal Sys.sigpipe Sys.Signal_ignore;
  Printf.printf "Lattice Kafka Server v13 starting...\n%!";
  Printf.printf "  port=%d data-dir=%s topic=%s partitions=%d node-id=%d\n%!"
    !port !data_dir !topic !partitions !node_id;

  if !cluster_mode then begin
    (* Cluster mode *)
    Printf.printf "  mode=CLUSTER cluster-port=%d rf=%d discovery=%s\n%!"
      !cluster_port !replication_factor !discovery_mode;
    let peers = parse_peers !peers_str in
    let cfg : Kafka_cluster_node.cluster_config = {
      node_id = !node_id;
      host = !host;
      kafka_port = !port;
      cluster_port = !cluster_port;
      data_dir = !data_dir;
      topic = !topic;
      num_partitions = !partitions;
      replication_factor = !replication_factor;
      peers;
      discovery_mode = !discovery_mode;
      service_name = !service_name;
      namespace = !namespace;
      expected_replicas = !expected_replicas;
    } in
    let cluster_node = Kafka_cluster_node.create cfg in
    let shutdown _ =
      Printf.printf "\nShutting down cluster node...\n%!";
      Kafka_cluster_node.stop cluster_node
    in
    Sys.set_signal Sys.sigint (Sys.Signal_handle shutdown);
    Sys.set_signal Sys.sigterm (Sys.Signal_handle shutdown);
    Kafka_cluster_node.start cluster_node ~domains:!domains
  end else begin
    (* Standalone mode (original behavior) *)
    Printf.printf "  mode=STANDALONE\n%!";
    let tracker_path = !data_dir ^ "/offsets" in
    let offset_tracker = Kafka_offset_tracker.create ~path:tracker_path in
    let config = Kafka_topic_config.create
      ~node_id:!node_id
      ~host:!host
      ~port:!port
      ~topics:[(!topic, !partitions)] in
    let server = Kafka_server.create
      ~config ~offset_tracker ~data_dir:!data_dir
      ~enable_key_index:!enable_key_index ~port:!port () in
    let shutdown _ =
      Printf.printf "\nShutting down...\n%!";
      Kafka_server.stop server;
      Kafka_offset_tracker.close offset_tracker
    in
    Sys.set_signal Sys.sigint (Sys.Signal_handle shutdown);
    Sys.set_signal Sys.sigterm (Sys.Signal_handle shutdown);
    Kafka_server.run ~domains:!domains server
  end
