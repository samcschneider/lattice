(** Kafka Cluster Node — integration of Kafka server and cluster replication.

    Wires together:
    - Kafka_server.t for Kafka protocol handling (io_uring)
    - Cluster.Node.t for inter-node communication
    - Kafka_cluster_state.t for partition metadata
    - Wal_replication.RawBatchSender/Receiver for data replication

    Currently uses static round-robin assignment. Raft-based leader election
    can be wired up later for dynamic failover.

    Cluster communication runs on a separate thread using non-blocking TCP.
    The accept/receive loop polls the listener + all accepted connections
    for incoming messages, routes them, and periodically sends heartbeats
    and replication batches.

    DNS discovery is non-blocking: a single attempt runs at startup, then
    the cluster_loop periodically re-discovers missing peers until all
    expected replicas are found. Assignments are bootstrapped once the
    full cluster is known.
*)

type peer_config = {
  peer_id: int;
  peer_host: string;
  peer_cluster_port: int;
  peer_kafka_port: int;
}

type cluster_config = {
  node_id: int;
  host: string;
  kafka_port: int;
  cluster_port: int;
  data_dir: string;
  topic: string;
  num_partitions: int;
  replication_factor: int;
  peers: peer_config list;
  discovery_mode: string;
  service_name: string;
  namespace: string;
  expected_replicas: int;
}

(* Accepted inbound TCP connection *)
type accepted_conn = {
  fd: Unix.file_descr;
  buf: bytes;
  mutable pos: int;
}

type t = {
  config: cluster_config;
  kafka_server: Kafka_server.t;
  cluster_node: Cluster.Node.t;
  cluster_state: Kafka_cluster_state.t;
  raw_sender: Wal_replication.RawBatchSender.t;
  raw_receiver: Wal_replication.RawBatchReceiver.t;
  metadata: Cluster_metadata.t;
  mutable running: bool;
  accepted: accepted_conn list ref;
  (* DNS re-discovery state *)
  mutable bootstrapped: bool;
  mutable known_peer_ids: int list;
}

(* ISR configuration *)
let _isr_lag_threshold = 10000L  (* used when ISR shrink/expand is implemented *)
let health_check_interval_ms = 1000
let recv_buf_size = 4 * 1024 * 1024

(* Resolve a single hostname to IP address *)
let resolve_hostname hostname =
  try
    let entry = Unix.gethostbyname hostname in
    if Array.length entry.Unix.h_addr_list > 0 then
      Some (Unix.string_of_inet_addr entry.Unix.h_addr_list.(0))
    else None
  with _ -> None

(* Derive StatefulSet base name from headless service name.
   "lattice-headless" → "lattice", "myapp-headless" → "myapp" *)
let statefulset_base_name service_name =
  let suffix = "-headless" in
  let slen = String.length suffix in
  if String.length service_name > slen &&
     String.sub service_name (String.length service_name - slen) slen = suffix
  then String.sub service_name 0 (String.length service_name - slen)
  else service_name

(* Single-attempt DNS discovery for K8s StatefulSet pods.

   Resolves individual pod FQDNs: lattice-0.lattice-headless.ns.svc.cluster.local
   Verifies each FQDN is resolvable, but stores the FQDN (not IP) so that
   Connection.connect re-resolves on each attempt.  This avoids stale-IP
   issues during rolling restarts where pods get new IPs. *)
let discover_peers_dns ~self_node_id ~service_name ~namespace
    ~expected_replicas ~cluster_port ~kafka_port =
  let base_name = statefulset_base_name service_name in
  List.init expected_replicas (fun i ->
    if i = self_node_id then None  (* skip self *)
    else
      let pod_name = Printf.sprintf "%s-%d" base_name i in
      let fqdn = Printf.sprintf "%s.%s.%s.svc.cluster.local"
        pod_name service_name namespace in
      match resolve_hostname fqdn with
      | Some _ip ->
          (* Store FQDN, not IP — Connection.connect will re-resolve *)
          Some { peer_id = i;
                 peer_host = fqdn;
                 peer_cluster_port = cluster_port;
                 peer_kafka_port = kafka_port }
      | None -> None
  ) |> List.filter_map Fun.id

let create (cfg : cluster_config) =
  let peers = match cfg.discovery_mode with
    | "dns" ->
        let found = discover_peers_dns
          ~self_node_id:cfg.node_id
          ~service_name:cfg.service_name
          ~namespace:cfg.namespace
          ~expected_replicas:cfg.expected_replicas
          ~cluster_port:cfg.cluster_port
          ~kafka_port:cfg.kafka_port in
        let expected_peers = cfg.expected_replicas - 1 in
        if List.length found >= expected_peers then
          Printf.eprintf "DNS discovery: resolved all %d peers\n%!" (List.length found)
        else
          Printf.eprintf "DNS discovery: found %d/%d peers (will retry in background)\n%!"
            (List.length found) expected_peers;
        found
    | _ -> cfg.peers
  in
  let cluster_state = Kafka_cluster_state.create ~node_id:cfg.node_id () in
  let all_brokers = (cfg.node_id, cfg.host, cfg.kafka_port) ::
    List.map (fun p -> (p.peer_id, p.peer_host, p.peer_kafka_port)) peers in
  Kafka_cluster_state.set_brokers cluster_state all_brokers;
  let offset_tracker = Kafka_offset_tracker.create
    ~path:(cfg.data_dir ^ "/offsets") in
  let topic_config = Kafka_topic_config.create
    ~node_id:cfg.node_id
    ~host:cfg.host
    ~port:cfg.kafka_port
    ~topics:[(cfg.topic, cfg.num_partitions)] in
  let kafka_server = Kafka_server.create
    ~config:topic_config
    ~offset_tracker
    ~data_dir:cfg.data_dir
    ~cluster_state
    ~port:cfg.kafka_port () in
  (* Use expected_replicas for cluster config so assignment is deterministic
     regardless of how many peers we've discovered so far *)
  let cluster_cfg = Cluster.{
    cluster_name = "lattice-kafka";
    num_shards = cfg.num_partitions;
    num_nodes = cfg.expected_replicas;
    replication_factor = cfg.replication_factor;
    heartbeat_interval_ms = 1000;
    suspect_timeout_ms = 3000;
    dead_timeout_ms = 10000;
  } in
  let cluster_node = Cluster.Node.create
    ~id:cfg.node_id
    ~addr:{ Cluster.host = cfg.host; port = cfg.cluster_port }
    ~config:cluster_cfg () in
  let metadata = Cluster_metadata.create ~num_shards:cfg.num_partitions () in
  let raw_sender = Wal_replication.RawBatchSender.create ~node_id:cfg.node_id () in
  let raw_receiver = Wal_replication.RawBatchReceiver.create ~node_id:cfg.node_id () in
  let known_peer_ids = List.map (fun p -> p.peer_id) peers in
  List.iter (fun p ->
    Cluster.Node.add_node cluster_node
      ~id:p.peer_id
      ~addr:{ Cluster.host = p.peer_host; port = p.peer_cluster_port }
  ) peers;
  let expected_peers = cfg.expected_replicas - 1 in
  let all_found = List.length peers >= expected_peers in
  {
    config = cfg;
    kafka_server;
    cluster_node;
    cluster_state;
    raw_sender;
    raw_receiver;
    metadata;
    running = false;
    accepted = ref [];
    bootstrapped = (cfg.discovery_mode <> "dns") || all_found;
    known_peer_ids;
  }

(* Apply partition assignments *)
let apply_assignments t =
  let node_id = t.config.node_id in
  for partition_id = 0 to t.config.num_partitions - 1 do
    let stream_id = Kafka_topic_config.stream_id_for_partition
      t.config.topic partition_id in
    match Cluster_metadata.get_shard_owner t.metadata partition_id with
    | Some owner_str ->
        let owner = int_of_string owner_str in
        let replicas = match Hashtbl.find_opt t.metadata.shards partition_id with
          | Some a -> List.filter_map (fun r ->
              try Some (int_of_string r) with _ -> None
            ) a.Cluster_metadata.replicas
          | None -> []
        in
        Kafka_cluster_state.update_assignment t.cluster_state {
          topic = t.config.topic;
          partition_id;
          leader_node_id = owner;
          replica_node_ids = owner :: replicas;
          isr_node_ids = owner :: replicas;
        };
        if owner = node_id then begin
          (* We are leader — register batch reader that iterates segment batches *)
          let seg_mgr = Kafka_server.get_segment_mgr t.kafka_server stream_id in
          let reader : Wal_replication.RawBatchSender.batch_reader =
            fun ~partition_id:_ ~from_offset f ->
              let segments = Kafka_segment.snapshot_segments seg_mgr in
              List.iter (fun (_path, batch_count, seg) ->
                ignore (Kafka_segment.iter_batches_in_segment seg
                  ~from_batch_idx:0 ~max_batch_count:batch_count
                  (fun ~seg_path:_ ~file_offset:_ ~batch_len ~base_offset
                       ~record_count buf ->
                    let end_offset = Int64.add base_offset
                      (Int64.of_int record_count) in
                    (* Only replicate batches the follower hasn't seen *)
                    if end_offset > from_offset then
                      f ~base_offset ~record_count buf batch_len))
              ) segments
          in
          Wal_replication.RawBatchSender.register_partition t.raw_sender
            ~partition_id ~reader;
          List.iter (fun follower_node ->
            Wal_replication.RawBatchSender.add_follower t.raw_sender
              ~partition_id ~follower_node
          ) replicas
        end else if List.mem node_id replicas then begin
          (* We are follower — register batch writer *)
          let writer : Wal_replication.RawBatchReceiver.batch_writer =
            fun ~partition_id:_ ~base_offset ~record_count batch_bytes batch_len ->
              try
                let seg_mgr = Kafka_server.get_segment_mgr t.kafka_server stream_id in
                Kafka_segment.append_batch seg_mgr batch_bytes
                  ~off:0 ~len:batch_len ~base_offset ~record_count;
                let new_end = Int64.add base_offset (Int64.of_int record_count) in
                Kafka_offset_tracker.set_end_offset t.kafka_server.offset_tracker
                  ~stream_id ~offset:new_end;
                Ok new_end
              with exn ->
                Error (Printexc.to_string exn)
          in
          Wal_replication.RawBatchReceiver.register_partition t.raw_receiver
            ~partition_id ~writer
        end
    | None -> ()
  done

(* Compute partition assignments from the full set of known node IDs *)
let bootstrap_assignments t ~all_node_ids =
  let num_nodes = List.length all_node_ids in
  let sorted_ids = List.sort compare all_node_ids in
  for partition_id = 0 to t.config.num_partitions - 1 do
    let primary_idx = partition_id mod num_nodes in
    let primary_node = List.nth sorted_ids primary_idx in
    let replicas = List.init (min (t.config.replication_factor - 1) (num_nodes - 1))
      (fun i ->
        let idx = (primary_idx + i + 1) mod num_nodes in
        List.nth sorted_ids idx) in
    let owner_str = string_of_int primary_node in
    let replica_strs = List.map string_of_int replicas in
    Cluster_metadata.apply t.metadata
      (Cluster_metadata.AssignShard (partition_id, owner_str));
    (match Hashtbl.find_opt t.metadata.shards partition_id with
     | Some a ->
         Hashtbl.replace t.metadata.shards partition_id
           { a with Cluster_metadata.replicas = replica_strs }
     | None -> ())
  done;
  apply_assignments t;
  (* Print partition map *)
  Printf.printf "Partition assignments (node %d):\n%!" t.config.node_id;
  for p = 0 to t.config.num_partitions - 1 do
    let stream_id = Kafka_topic_config.stream_id_for_partition t.config.topic p in
    match Kafka_cluster_state.get_assignment t.cluster_state ~stream_id with
    | Some a ->
        let role = if a.leader_node_id = t.config.node_id then "LEADER"
                   else if List.mem t.config.node_id a.replica_node_ids then "FOLLOWER"
                   else "NONE" in
        Printf.printf "  %s: leader=%d replicas=%s [%s]\n%!"
          stream_id a.leader_node_id
          (String.concat "," (List.map string_of_int a.replica_node_ids))
          role
    | None -> ()
  done

(* Try to discover missing peers via DNS. Returns true if all peers now known. *)
let rediscover_peers t =
  let cfg = t.config in
  let new_peers = discover_peers_dns
    ~self_node_id:cfg.node_id
    ~service_name:cfg.service_name
    ~namespace:cfg.namespace
    ~expected_replicas:cfg.expected_replicas
    ~cluster_port:cfg.cluster_port
    ~kafka_port:cfg.kafka_port in
  let added = ref 0 in
  List.iter (fun p ->
    if not (List.mem p.peer_id t.known_peer_ids) then begin
      Printf.printf "[node %d] Discovered peer %d at %s:%d\n%!"
        cfg.node_id p.peer_id p.peer_host p.peer_cluster_port;
      Cluster.Node.add_node t.cluster_node
        ~id:p.peer_id
        ~addr:{ Cluster.host = p.peer_host; port = p.peer_cluster_port };
      Kafka_cluster_state.add_broker t.cluster_state
        (p.peer_id, p.peer_host, p.peer_kafka_port);
      t.known_peer_ids <- p.peer_id :: t.known_peer_ids;
      incr added
    end
  ) new_peers;
  let expected_peers = cfg.expected_replicas - 1 in
  List.length t.known_peer_ids >= expected_peers

(* Replication: send pending batches to followers *)
let replication_tick t =
  for partition_id = 0 to t.config.num_partitions - 1 do
    let stream_id = Kafka_topic_config.stream_id_for_partition
      t.config.topic partition_id in
    if Kafka_server.is_leader_for t.kafka_server ~stream_id then begin
      let followers = Wal_replication.RawBatchSender.get_all_followers
        t.raw_sender ~partition_id in
      List.iter (fun (fs : Wal_replication.RawBatchSender.follower_state) ->
        match Wal_replication.RawBatchSender.get_replication_batch
          t.raw_sender ~partition_id ~follower_node:fs.follower_node with
        | Some msg ->
            let _ = Cluster.Node.send_to t.cluster_node
              ~node_id:fs.follower_node
              (Cluster.RawBatchReplicationMessage {
                from_node = t.config.node_id; msg }) in ()
        | None -> ()
      ) followers
    end
  done

(* Handle raw batch replication message *)
let rec handle_raw_batch_message t from_node msg =
  match msg with
  | Wal_replication.ReplicateRawBatch _ ->
      (match Wal_replication.RawBatchReceiver.handle_message t.raw_receiver msg with
       | Some response ->
           let _ = Cluster.Node.send_to t.cluster_node ~node_id:from_node
             (Cluster.RawBatchReplicationMessage {
               from_node = t.config.node_id; msg = response }) in ()
       | None -> ())
  | Wal_replication.RawBatchAck { partition_id; acked_offset; success; _ } ->
      Wal_replication.RawBatchSender.handle_ack t.raw_sender
        ~partition_id ~follower_node:from_node ~acked_offset ~success;
      if success then
        recompute_high_watermark t partition_id
  | Wal_replication.RawBatchNack { partition_id; replay_from_offset; reason = _ } ->
      Wal_replication.RawBatchSender.handle_nack t.raw_sender
        ~partition_id ~follower_node:from_node ~replay_from_offset
  | _ -> ()

and recompute_high_watermark t partition_id =
  let stream_id = Kafka_topic_config.stream_id_for_partition
    t.config.topic partition_id in
  match Kafka_cluster_state.get_assignment t.cluster_state ~stream_id with
  | Some assignment when assignment.leader_node_id = t.config.node_id ->
      let leader_end = Kafka_offset_tracker.log_end_offset
        t.kafka_server.offset_tracker ~stream_id in
      let isr_followers = List.filter (fun id -> id <> t.config.node_id)
        assignment.isr_node_ids in
      let min_isr_offset = List.fold_left (fun acc follower_node ->
        match Wal_replication.RawBatchSender.get_acked_offset t.raw_sender
          ~partition_id ~follower_node with
        | Some off -> min acc off
        | None -> acc
      ) leader_end isr_followers in
      let hw = min leader_end min_isr_offset in
      Kafka_server.update_high_watermark t.kafka_server ~stream_id ~offset:hw
  | _ -> ()

(* Health check and failover — node 0 acts as coordinator for now (static) *)
let health_check_and_failover t =
  Cluster.Node.check_health t.cluster_node;
  (* Only node 0 performs failover decisions for now *)
  if t.config.node_id = 0 then begin
    let dead_nodes = Hashtbl.fold (fun id (info : Cluster.node_info) acc ->
      if info.state = Cluster.Dead && id <> t.config.node_id then id :: acc
      else acc
    ) t.cluster_node.nodes [] in
    List.iter (fun dead_id ->
      for partition_id = 0 to t.config.num_partitions - 1 do
        let stream_id = Kafka_topic_config.stream_id_for_partition
          t.config.topic partition_id in
        match Kafka_cluster_state.get_assignment t.cluster_state ~stream_id with
        | Some a when a.leader_node_id = dead_id ->
            let candidates = List.filter (fun id -> id <> dead_id) a.isr_node_ids in
            (match candidates with
             | new_leader :: _ ->
                 Printf.printf "Failover: partition %d: %d -> %d\n%!"
                   partition_id dead_id new_leader;
                 Cluster_metadata.apply t.metadata
                   (Cluster_metadata.ReassignShard
                     (partition_id, string_of_int new_leader));
                 Kafka_cluster_state.update_assignment t.cluster_state
                   { a with leader_node_id = new_leader;
                            isr_node_ids = candidates }
             | [] ->
                 Printf.eprintf "No ISR candidates for partition %d!\n%!" partition_id)
        | _ -> ()
      done
    ) dead_nodes
  end

(* --- Accept/Receive loop for cluster TCP --- *)

(* Try to accept new connections on listener *)
let accept_connections t =
  match t.cluster_node.listener with
  | None -> ()
  | Some sock ->
      let continue = ref true in
      while !continue do
        try
          let (client_fd, addr) = Unix.accept ~cloexec:true sock in
          Unix.set_nonblock client_fd;
          let conn = {
            fd = client_fd;
            buf = Bytes.create recv_buf_size;
            pos = 0;
          } in
          t.accepted := conn :: !(t.accepted);
          let addr_str = match addr with
            | Unix.ADDR_INET (ip, port) ->
                Printf.sprintf "%s:%d" (Unix.string_of_inet_addr ip) port
            | Unix.ADDR_UNIX s -> s in
          Printf.eprintf "[node %d] Accepted cluster connection from %s (list now %d)\n%!"
            t.config.node_id addr_str (List.length !(t.accepted))
        with
        | Unix.Unix_error ((Unix.EAGAIN | Unix.EWOULDBLOCK), _, _) ->
            continue := false
        | exn ->
            Printf.eprintf "[node %d] Accept error: %s\n%!"
              t.config.node_id (Printexc.to_string exn);
            continue := false
      done

(* Try to read and process messages from an accepted connection.
   Returns false if the connection is dead and should be removed. *)
let receive_on_conn t (conn : accepted_conn) =
  (* Read available data *)
  let alive = ref true in
  (try
    let space = Bytes.length conn.buf - conn.pos in
    if space > 0 then begin
      let n = Unix.read conn.fd conn.buf conn.pos space in
      if n = 0 then
        alive := false  (* EOF *)
      else
        conn.pos <- conn.pos + n
    end
  with
  | Unix.Unix_error ((Unix.EAGAIN | Unix.EWOULDBLOCK), _, _) -> ()
  | exn ->
      Printf.eprintf "[node %d] Cluster read error: %s\n%!" t.config.node_id (Printexc.to_string exn);
      alive := false);
  (* Parse length-prefixed messages *)
  if !alive then begin
    let continue = ref true in
    while !continue && conn.pos >= 4 do
      let msg_len = Int32.to_int (Bytes.get_int32_le conn.buf 0) in
      if msg_len <= 0 || msg_len > recv_buf_size - 4 then begin
        Printf.eprintf "[node %d] Bad cluster msg_len=%d, dropping connection\n%!"
          t.config.node_id msg_len;
        alive := false;
        continue := false
      end else if conn.pos >= 4 + msg_len then begin
        let data = Bytes.sub_string conn.buf 4 msg_len in
        let remaining = conn.pos - 4 - msg_len in
        if remaining > 0 then
          Bytes.blit conn.buf (4 + msg_len) conn.buf 0 remaining;
        conn.pos <- remaining;
        (* Decode and route *)
        (try
          let cluster_msg = Cluster.Proto.decode_message data in
          (* Route based on message type *)
          (match cluster_msg with
           | Cluster.RawBatchReplicationMessage { from_node; msg } ->
               handle_raw_batch_message t from_node msg
           | _ ->
               Cluster.Node.handle_message t.cluster_node cluster_msg)
        with exn ->
          Printf.eprintf "[node %d] Decode error: %s\n%!"
            t.config.node_id (Printexc.to_string exn))
      end else
        continue := false  (* need more data *)
    done
  end;
  !alive

(* Receive from all accepted connections, clean up dead ones *)
let receive_messages t =
  t.accepted := List.filter (fun conn ->
    let alive = receive_on_conn t conn in
    if not alive then begin
      Printf.eprintf "[node %d] Cluster connection dropped\n%!" t.config.node_id;
      (try Unix.close conn.fd with _ -> ())
    end;
    alive
  ) !(t.accepted)

(* Background cluster thread *)
let cluster_loop t =
  let last_heartbeat = ref 0.0 in
  let last_health_check = ref 0.0 in
  let last_replication = ref 0.0 in
  let last_discovery = ref 0.0 in
  while t.running do
    let now = Unix.gettimeofday () in
    accept_connections t;
    receive_messages t;
    Cluster.Node.flush_sends t.cluster_node;
    (* DNS re-discovery every 2s until all peers found *)
    if not t.bootstrapped && t.config.discovery_mode = "dns"
       && now -. !last_discovery > 2.0 then begin
      let all_found = rediscover_peers t in
      last_discovery := now;
      if all_found then begin
        let all_node_ids = t.config.node_id :: t.known_peer_ids in
        bootstrap_assignments t ~all_node_ids;
        t.bootstrapped <- true
      end
    end;
    (* Heartbeats every 1s *)
    if now -. !last_heartbeat > 1.0 then begin
      Cluster.Node.send_heartbeats t.cluster_node;
      last_heartbeat := now
    end;
    (* Health check every 1s *)
    if now -. !last_health_check >
       (float_of_int health_check_interval_ms /. 1000.0) then begin
      health_check_and_failover t;
      last_health_check := now
    end;
    (* Replication tick every 10ms *)
    if now -. !last_replication > 0.01 then begin
      replication_tick t;
      last_replication := now
    end;
    Unix.sleepf 0.005
  done

let start t ~domains =
  t.running <- true;
  Cluster.Node.start t.cluster_node;
  t.cluster_node.on_raw_batch_msg <- Some (handle_raw_batch_message t);
  (* For static peers or if all DNS peers were found at create time,
     bootstrap immediately. Otherwise cluster_loop handles it. *)
  if t.bootstrapped then begin
    let all_node_ids = t.config.node_id :: t.known_peer_ids in
    bootstrap_assignments t ~all_node_ids
  end;
  (* Run cluster_loop on its own Domain — NOT a systhread in the io_uring
     domain.  This ensures accept/select on the cluster listener are not
     affected by io_uring's C-level event loop sharing the same domain. *)
  let _cluster_domain = Domain.spawn (fun () -> cluster_loop t) in
  Kafka_server.run ~domains t.kafka_server

let stop t =
  t.running <- false;
  Kafka_server.stop t.kafka_server;
  Cluster.Node.stop t.cluster_node;
  List.iter (fun c -> try Unix.close c.fd with _ -> ()) !(t.accepted)
