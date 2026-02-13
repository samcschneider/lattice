(** Cluster - Multi-node coordination and membership

    Handles:
    - Node membership and discovery
    - Shard assignment coordination
    - Health checking between nodes
    - Failover detection

    For initial implementation, uses static configuration.
    Future: Could add dynamic membership via gossip or consensus.
*)

(* Node identity *)
type node_id = int

type node_addr = {
  host: string;
  port: int;
}

type node_state =
  | Healthy
  | Suspect            (* Missed heartbeats, might be down *)
  | Dead               (* Confirmed down, triggering failover *)
  | Joining            (* New node joining cluster *)
  | Leaving            (* Node gracefully leaving *)

type node_info = {
  id: node_id;
  addr: node_addr;
  mutable state: node_state;
  mutable last_heartbeat: float;
  mutable primary_shards: int list;
  mutable replica_shards: int list;
}

(* Cluster configuration *)
type cluster_config = {
  cluster_name: string;
  num_shards: int;
  num_nodes: int;              (* Total nodes in the cluster *)
  replication_factor: int;     (* Total copies of each shard (1 = no replication) *)
  heartbeat_interval_ms: int;
  suspect_timeout_ms: int;
  dead_timeout_ms: int;
}

let default_config = {
  cluster_name = "effects-cluster";
  num_shards = 90;
  num_nodes = 3;
  replication_factor = 2;
  heartbeat_interval_ms = 1000;
  suspect_timeout_ms = 3000;
  dead_timeout_ms = 10000;
}

(* Cluster messages *)
type cluster_message =
  | Heartbeat of {
      from_node: node_id;
      timestamp: float;
      state: node_state;
    }
  | HeartbeatAck of {
      from_node: node_id;
      timestamp: float;
    }
  | JoinRequest of {
      node_id: node_id;
      addr: node_addr;
    }
  | JoinResponse of {
      success: bool;
      cluster_view: node_info list;
      shard_assignment: (int * node_id * node_id list) list;  (* shard, primary, replicas *)
      error: string option;
    }
  | LeaveNotification of {
      node_id: node_id;
      graceful: bool;
    }
  | ShardAssignmentUpdate of {
      assignments: (int * node_id * node_id list) list;
    }
  | ReplicationMessage of {
      msg: Wal_replication.replication_message;
    }
  | RawBatchReplicationMessage of {
      from_node: node_id;
      msg: Wal_replication.replication_message;
    }
  (* Raft consensus messages *)
  | RaftRequestVote of {
      from_node: node_id;
      req: Raft_types.request_vote_req;
    }
  | RaftRequestVoteResp of {
      from_node: node_id;
      resp: Raft_types.request_vote_resp;
    }
  | RaftAppendEntries of {
      from_node: node_id;
      term: int;
      leader_id: string;
      prev_log_index: int;
      prev_log_term: int;
      entries_json: string;  (* JSON-encoded entries *)
      leader_commit: int;
    }
  | RaftAppendEntriesResp of {
      from_node: node_id;
      resp: Raft_types.append_entries_resp;
    }

(* Message serialization *)
module Proto = struct
  let tag_heartbeat = 0x10
  let tag_heartbeat_ack = 0x11
  let tag_join_request = 0x12
  let tag_join_response = 0x13
  let tag_leave = 0x14
  let tag_shard_update = 0x15
  let tag_replication = 0x20
  let tag_raw_batch_replication = 0x21
  (* Raft message tags *)
  let tag_raft_request_vote = 0x30
  let tag_raft_request_vote_resp = 0x31
  let tag_raft_append_entries = 0x32
  let tag_raft_append_entries_resp = 0x33

  let encode_addr addr =
    let buf = Buffer.create 32 in
    Buffer.add_uint16_le buf (String.length addr.host);
    Buffer.add_string buf addr.host;
    Buffer.add_int32_le buf (Int32.of_int addr.port);
    Buffer.contents buf

  let decode_addr data offset =
    let pos = ref offset in
    let host_len = Bytes.get_uint16_le data !pos in
    pos := !pos + 2;
    let host = Bytes.sub_string data !pos host_len in
    pos := !pos + host_len;
    let port = Int32.to_int (Bytes.get_int32_le data !pos) in
    pos := !pos + 4;
    ({ host; port }, !pos)

  let encode_node_state = function
    | Healthy -> 0
    | Suspect -> 1
    | Dead -> 2
    | Joining -> 3
    | Leaving -> 4

  let decode_node_state = function
    | 0 -> Healthy
    | 1 -> Suspect
    | 2 -> Dead
    | 3 -> Joining
    | 4 -> Leaving
    | n -> failwith (Printf.sprintf "Unknown node state: %d" n)

  let encode_message msg =
    let buf = Buffer.create 256 in
    (match msg with
     | Heartbeat { from_node; timestamp; state } ->
         Buffer.add_uint8 buf tag_heartbeat;
         Buffer.add_int32_le buf (Int32.of_int from_node);
         Buffer.add_int64_le buf (Int64.bits_of_float timestamp);
         Buffer.add_uint8 buf (encode_node_state state)

     | HeartbeatAck { from_node; timestamp } ->
         Buffer.add_uint8 buf tag_heartbeat_ack;
         Buffer.add_int32_le buf (Int32.of_int from_node);
         Buffer.add_int64_le buf (Int64.bits_of_float timestamp)

     | JoinRequest { node_id; addr } ->
         Buffer.add_uint8 buf tag_join_request;
         Buffer.add_int32_le buf (Int32.of_int node_id);
         Buffer.add_string buf (encode_addr addr)

     | JoinResponse { success; cluster_view; shard_assignment; error } ->
         Buffer.add_uint8 buf tag_join_response;
         Buffer.add_uint8 buf (if success then 1 else 0);
         Buffer.add_int32_le buf (Int32.of_int (List.length cluster_view));
         List.iter (fun node ->
           Buffer.add_int32_le buf (Int32.of_int node.id);
           Buffer.add_string buf (encode_addr node.addr);
           Buffer.add_uint8 buf (encode_node_state node.state)
         ) cluster_view;
         Buffer.add_int32_le buf (Int32.of_int (List.length shard_assignment));
         List.iter (fun (shard, primary, replicas) ->
           Buffer.add_int32_le buf (Int32.of_int shard);
           Buffer.add_int32_le buf (Int32.of_int primary);
           Buffer.add_int32_le buf (Int32.of_int (List.length replicas));
           List.iter (fun r -> Buffer.add_int32_le buf (Int32.of_int r)) replicas
         ) shard_assignment;
         (match error with
          | None -> Buffer.add_uint16_le buf 0
          | Some e ->
              Buffer.add_uint16_le buf (String.length e);
              Buffer.add_string buf e)

     | LeaveNotification { node_id; graceful } ->
         Buffer.add_uint8 buf tag_leave;
         Buffer.add_int32_le buf (Int32.of_int node_id);
         Buffer.add_uint8 buf (if graceful then 1 else 0)

     | ShardAssignmentUpdate { assignments } ->
         Buffer.add_uint8 buf tag_shard_update;
         Buffer.add_int32_le buf (Int32.of_int (List.length assignments));
         List.iter (fun (shard, primary, replicas) ->
           Buffer.add_int32_le buf (Int32.of_int shard);
           Buffer.add_int32_le buf (Int32.of_int primary);
           Buffer.add_int32_le buf (Int32.of_int (List.length replicas));
           List.iter (fun r -> Buffer.add_int32_le buf (Int32.of_int r)) replicas
         ) assignments

     | ReplicationMessage { msg } ->
         Buffer.add_uint8 buf tag_replication;
         Buffer.add_string buf (Wal_replication.Proto.encode_message msg)

     | RawBatchReplicationMessage { from_node; msg } ->
         Buffer.add_uint8 buf tag_raw_batch_replication;
         Buffer.add_int32_le buf (Int32.of_int from_node);
         Buffer.add_string buf (Wal_replication.Proto.encode_message msg)

     | RaftRequestVote { from_node; req } ->
         Buffer.add_uint8 buf tag_raft_request_vote;
         Buffer.add_int32_le buf (Int32.of_int from_node);
         Buffer.add_int32_le buf (Int32.of_int req.rv_term);
         let cid = req.rv_candidate_id in
         Buffer.add_uint16_le buf (String.length cid);
         Buffer.add_string buf cid;
         Buffer.add_int32_le buf (Int32.of_int req.rv_last_log_index);
         Buffer.add_int32_le buf (Int32.of_int req.rv_last_log_term)

     | RaftRequestVoteResp { from_node; resp } ->
         Buffer.add_uint8 buf tag_raft_request_vote_resp;
         Buffer.add_int32_le buf (Int32.of_int from_node);
         Buffer.add_int32_le buf (Int32.of_int resp.rv_resp_term);
         Buffer.add_uint8 buf (if resp.rv_vote_granted then 1 else 0)

     | RaftAppendEntries { from_node; term; leader_id; prev_log_index;
                           prev_log_term; entries_json; leader_commit } ->
         Buffer.add_uint8 buf tag_raft_append_entries;
         Buffer.add_int32_le buf (Int32.of_int from_node);
         Buffer.add_int32_le buf (Int32.of_int term);
         Buffer.add_uint16_le buf (String.length leader_id);
         Buffer.add_string buf leader_id;
         Buffer.add_int32_le buf (Int32.of_int prev_log_index);
         Buffer.add_int32_le buf (Int32.of_int prev_log_term);
         Buffer.add_int32_le buf (Int32.of_int (String.length entries_json));
         Buffer.add_string buf entries_json;
         Buffer.add_int32_le buf (Int32.of_int leader_commit)

     | RaftAppendEntriesResp { from_node; resp } ->
         Buffer.add_uint8 buf tag_raft_append_entries_resp;
         Buffer.add_int32_le buf (Int32.of_int from_node);
         Buffer.add_int32_le buf (Int32.of_int resp.ae_resp_term);
         Buffer.add_uint8 buf (if resp.ae_success then 1 else 0);
         Buffer.add_int32_le buf (Int32.of_int resp.ae_match_index));
    Buffer.contents buf

  let decode_message ?(node_id=0) data =
    let buf = Bytes.of_string data in
    let tag = Bytes.get_uint8 buf 0 in
    let pos = ref 1 in
    match tag with
    | t when t = tag_heartbeat ->
        let from_node = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let timestamp = Int64.float_of_bits (Bytes.get_int64_le buf !pos) in
        pos := !pos + 8;
        let state = decode_node_state (Bytes.get_uint8 buf !pos) in
        Heartbeat { from_node; timestamp; state }

    | t when t = tag_heartbeat_ack ->
        let from_node = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let timestamp = Int64.float_of_bits (Bytes.get_int64_le buf !pos) in
        HeartbeatAck { from_node; timestamp }

    | t when t = tag_join_request ->
        let node_id = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let (addr, new_pos) = decode_addr buf !pos in
        pos := new_pos;
        JoinRequest { node_id; addr }

    | t when t = tag_leave ->
        let node_id = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let graceful = Bytes.get_uint8 buf !pos = 1 in
        LeaveNotification { node_id; graceful }

    | t when t = tag_replication ->
        let repl_data = Bytes.sub_string buf !pos (Bytes.length buf - !pos) in
        let msg = Wal_replication.Proto.decode_message ~node_id repl_data in
        ReplicationMessage { msg }

    | t when t = tag_raw_batch_replication ->
        let from_node = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let repl_data = Bytes.sub_string buf !pos (Bytes.length buf - !pos) in
        let msg = Wal_replication.Proto.decode_message ~node_id repl_data in
        RawBatchReplicationMessage { from_node; msg }

    | t when t = tag_raft_request_vote ->
        let from_node = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let rv_term = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let cid_len = Bytes.get_uint16_le buf !pos in
        pos := !pos + 2;
        let rv_candidate_id = Bytes.sub_string buf !pos cid_len in
        pos := !pos + cid_len;
        let rv_last_log_index = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let rv_last_log_term = Int32.to_int (Bytes.get_int32_le buf !pos) in
        RaftRequestVote { from_node; req = { rv_term; rv_candidate_id;
                                             rv_last_log_index; rv_last_log_term } }

    | t when t = tag_raft_request_vote_resp ->
        let from_node = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let rv_resp_term = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let rv_vote_granted = Bytes.get_uint8 buf !pos = 1 in
        RaftRequestVoteResp { from_node; resp = { rv_resp_term; rv_vote_granted } }

    | t when t = tag_raft_append_entries ->
        let from_node = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let term = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let lid_len = Bytes.get_uint16_le buf !pos in
        pos := !pos + 2;
        let leader_id = Bytes.sub_string buf !pos lid_len in
        pos := !pos + lid_len;
        let prev_log_index = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let prev_log_term = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let entries_len = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let entries_json = Bytes.sub_string buf !pos entries_len in
        pos := !pos + entries_len;
        let leader_commit = Int32.to_int (Bytes.get_int32_le buf !pos) in
        RaftAppendEntries { from_node; term; leader_id; prev_log_index;
                           prev_log_term; entries_json; leader_commit }

    | t when t = tag_raft_append_entries_resp ->
        let from_node = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let ae_resp_term = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let ae_success = Bytes.get_uint8 buf !pos = 1 in
        pos := !pos + 1;
        let ae_match_index = Int32.to_int (Bytes.get_int32_le buf !pos) in
        RaftAppendEntriesResp { from_node; resp = { ae_resp_term; ae_success; ae_match_index } }

    | _ -> failwith (Printf.sprintf "Unknown cluster message tag: %d" tag)
end

(* Connection to another node *)
module Connection = struct
  type conn_state = Disconnected | Connecting | Connected

  type t = {
    node_id: node_id;
    addr: node_addr;
    mutable socket: Unix.file_descr option;
    mutable conn_state: conn_state;
    lock: Mutex.t;
    send_buf: Buffer.t;
    mutable pending_send: string option;  (* current string being written *)
    mutable send_offset: int;             (* bytes already flushed from pending_send *)
  }

  let create ~node_id ~addr = {
    node_id;
    addr;
    socket = None;
    conn_state = Disconnected;
    lock = Mutex.create ();
    send_buf = Buffer.create 4096;
    pending_send = None;
    send_offset = 0;
  }

  (* Resolve hostname to IP address - supports both IP and DNS names *)
  let resolve_host host =
    try
      Unix.inet_addr_of_string host  (* Try as IP first *)
    with Failure _ ->
      (* Resolve DNS name *)
      let entry = Unix.gethostbyname host in
      if Array.length entry.Unix.h_addr_list > 0 then
        entry.Unix.h_addr_list.(0)
      else
        failwith (Printf.sprintf "Could not resolve host: %s" host)

  let connect t =
    Mutex.lock t.lock;
    (match t.conn_state with
     | Connected -> ()
     | Connecting -> ()  (* already in progress *)
     | Disconnected ->
         (* Close any existing socket before reconnecting *)
         (match t.socket with
          | Some sock -> (try Unix.close sock with _ -> ()); t.socket <- None
          | None -> ());
         try
           let sock = Unix.socket Unix.PF_INET Unix.SOCK_STREAM 0 in
           Unix.set_nonblock sock;
           let resolved = resolve_host t.addr.host in
           let addr = Unix.ADDR_INET (resolved, t.addr.port) in
           (try
             Unix.connect sock addr;
             (* Connected immediately (e.g. loopback) *)
             t.socket <- Some sock;
             t.conn_state <- Connected
           with
           | Unix.Unix_error (Unix.EINPROGRESS, _, _) ->
               t.socket <- Some sock;
               t.conn_state <- Connecting
           | Unix.Unix_error (Unix.EISCONN, _, _) ->
               t.socket <- Some sock;
               t.conn_state <- Connected
           | _ ->
               (try Unix.close sock with _ -> ()))
         with _ -> ());
    let result = t.conn_state = Connected in
    Mutex.unlock t.lock;
    result

  (* Check if a Connecting socket has completed. Call under lock. *)
  let check_connected_locked t =
    match t.conn_state, t.socket with
    | Connecting, Some sock ->
        (* Use select to check if writable (connect completed) *)
        let _, wready, _ = Unix.select [] [sock] [] 0.0 in
        if wready <> [] then begin
          (* Check for connect error *)
          match Unix.getsockopt_error sock with
          | None -> t.conn_state <- Connected
          | Some _ ->
              (try Unix.close sock with _ -> ());
              t.socket <- None;
              t.conn_state <- Disconnected
        end
    | _ -> ()

  let check_connected t =
    Mutex.lock t.lock;
    check_connected_locked t;
    Mutex.unlock t.lock

  let disconnect t =
    Mutex.lock t.lock;
    (match t.socket with
     | Some sock ->
         (try Unix.close sock with _ -> ());
         t.socket <- None
     | None -> ());
    t.conn_state <- Disconnected;
    Buffer.clear t.send_buf;
    t.pending_send <- None;
    t.send_offset <- 0;
    Mutex.unlock t.lock

  let send t data =
    Mutex.lock t.lock;
    let can_send = t.conn_state = Connected || t.conn_state = Connecting in
    if can_send then begin
      (* Append length-prefixed message to send buffer *)
      let len_buf = Bytes.create 4 in
      Bytes.set_int32_le len_buf 0 (Int32.of_int (String.length data));
      Buffer.add_bytes t.send_buf len_buf;
      Buffer.add_string t.send_buf data
    end;
    Mutex.unlock t.lock;
    can_send

  (* Flush buffered data to socket. Non-blocking — partial writes are fine. *)
  let flush t =
    Mutex.lock t.lock;
    (match t.conn_state, t.socket with
     | Connected, Some sock ->
         (* Promote buffer to pending_send if needed *)
         if t.pending_send = None && Buffer.length t.send_buf > 0 then begin
           t.pending_send <- Some (Buffer.contents t.send_buf);
           t.send_offset <- 0;
           Buffer.clear t.send_buf
         end;
         (match t.pending_send with
          | Some data ->
              let remaining = String.length data - t.send_offset in
              if remaining > 0 then begin
                (try
                  let n = Unix.write_substring sock data t.send_offset remaining in
                  t.send_offset <- t.send_offset + n;
                  if t.send_offset >= String.length data then begin
                    t.pending_send <- None;
                    t.send_offset <- 0
                  end
                with
                | Unix.Unix_error ((Unix.EAGAIN | Unix.EWOULDBLOCK), _, _) -> ()
                | exn ->
                    Printf.eprintf "[flush] write error: %s\n%!" (Printexc.to_string exn);
                    (try Unix.close sock with _ -> ());
                    t.socket <- None;
                    t.conn_state <- Disconnected;
                    Buffer.clear t.send_buf;
                    t.pending_send <- None;
                    t.send_offset <- 0)
              end else begin
                t.pending_send <- None;
                t.send_offset <- 0
              end
          | None -> ())
     | _ -> ());
    Mutex.unlock t.lock

  let recv t =
    Mutex.lock t.lock;
    let result = match t.socket with
    | Some sock when t.conn_state = Connected ->
        (try
          (* Read length prefix *)
          let len_buf = Bytes.create 4 in
          let n = Unix.read sock len_buf 0 4 in
          if n = 4 then begin
            let len = Int32.to_int (Bytes.get_int32_le len_buf 0) in
            let data_buf = Bytes.create len in
            let m = Unix.read sock data_buf 0 len in
            if m = len then Some (Bytes.to_string data_buf)
            else None
          end else None
        with Unix.Unix_error (Unix.EAGAIN, _, _) -> None
           | Unix.Unix_error (Unix.EWOULDBLOCK, _, _) -> None
           | _ -> t.conn_state <- Disconnected; None)
    | _ -> None
    in
    Mutex.unlock t.lock;
    result

  let is_connected t =
    Mutex.lock t.lock;
    let result = t.conn_state = Connected in
    Mutex.unlock t.lock;
    result
end

(* Cluster node *)
module Node = struct
  type t = {
    id: node_id;
    addr: node_addr;
    config: cluster_config;
    mutable state: node_state;
    nodes: (node_id, node_info) Hashtbl.t;
    connections: (node_id, Connection.t) Hashtbl.t;
    assignment: Wal_replication.Assignment.t;
    repl_sender: Wal_replication.Sender.t;
    repl_receiver: Wal_replication.Receiver.t;
    mutable listener: Unix.file_descr option;
    mutable running: bool;
    lock: Mutex.t;
    (* Callback for raw batch replication messages from kafka_cluster_node *)
    mutable on_raw_batch_msg: (node_id -> Wal_replication.replication_message -> unit) option;
  }

  let create ~id ~addr ?(config=default_config) () =
    let assignment = Wal_replication.Assignment.generate
      ~num_shards:config.num_shards
      ~num_nodes:config.num_nodes
      ~replication_factor:config.replication_factor in
    {
      id;
      addr;
      config;
      state = Joining;
      nodes = Hashtbl.create 16;
      connections = Hashtbl.create 16;
      assignment;
      repl_sender = Wal_replication.Sender.create ~node_id:id ();
      repl_receiver = Wal_replication.Receiver.create ~node_id:id ();
      listener = None;
      running = false;
      lock = Mutex.create ();
      on_raw_batch_msg = None;
    }

  (* Add a known node to the cluster view *)
  let add_node t ~id ~addr =
    Mutex.lock t.lock;
    let info = {
      id;
      addr;
      state = Healthy;
      last_heartbeat = Unix.gettimeofday ();
      primary_shards = Wal_replication.Assignment.get_primary_shards t.assignment ~node_id:id;
      replica_shards = Wal_replication.Assignment.get_replica_shards t.assignment ~node_id:id;
    } in
    Hashtbl.replace t.nodes id info;

    (* Create connection if not self *)
    if id <> t.id then begin
      let conn = Connection.create ~node_id:id ~addr in
      Hashtbl.replace t.connections id conn
    end;
    Mutex.unlock t.lock

  (* Remove a node from cluster view *)
  let remove_node t ~id =
    Mutex.lock t.lock;
    Hashtbl.remove t.nodes id;
    (match Hashtbl.find_opt t.connections id with
     | Some conn -> Connection.disconnect conn
     | None -> ());
    Hashtbl.remove t.connections id;
    Mutex.unlock t.lock

  (* Get connection to a node *)
  let get_connection t ~node_id =
    Mutex.lock t.lock;
    let result = Hashtbl.find_opt t.connections node_id in
    Mutex.unlock t.lock;
    result

  (* Send message to a node — buffers data, never blocks *)
  let send_to t ~node_id msg =
    match get_connection t ~node_id with
    | Some conn ->
        if not (Connection.is_connected conn) then
          ignore (Connection.connect conn);
        Connection.send conn (Proto.encode_message msg)
    | None -> false

  (* Broadcast message to all nodes *)
  let broadcast t msg =
    Mutex.lock t.lock;
    let node_ids = Hashtbl.fold (fun id _ acc -> id :: acc) t.connections [] in
    Mutex.unlock t.lock;
    List.iter (fun id ->
      let _ = send_to t ~node_id:id msg in ()
    ) node_ids

  (* Send heartbeats to all nodes *)
  let send_heartbeats t =
    let msg = Heartbeat {
      from_node = t.id;
      timestamp = Unix.gettimeofday ();
      state = t.state;
    } in
    broadcast t msg

  (* Handle incoming heartbeat *)
  let handle_heartbeat t ~from_node ~timestamp:_ ~state:remote_state =
    Mutex.lock t.lock;
    (match Hashtbl.find_opt t.nodes from_node with
     | Some info ->
         info.last_heartbeat <- Unix.gettimeofday ();
         info.state <- remote_state
     | None ->
         Printf.eprintf "[cluster] Heartbeat from unknown node %d (ignoring)\n%!" from_node);
    Mutex.unlock t.lock;
    (* Send ack *)
    let _ = send_to t ~node_id:from_node (HeartbeatAck {
      from_node = t.id;
      timestamp = Unix.gettimeofday ();
    }) in ()

  (* Check node health and update states *)
  let check_health t =
    let now = Unix.gettimeofday () in
    Mutex.lock t.lock;
    Hashtbl.iter (fun id info ->
      if id <> t.id then begin
        let age_ms = (now -. info.last_heartbeat) *. 1000.0 in
        if age_ms > float_of_int t.config.dead_timeout_ms then begin
          if info.state <> Dead then begin
            info.state <- Dead;
            Printf.eprintf "Node %d marked as DEAD\n%!" id
          end
        end else if age_ms > float_of_int t.config.suspect_timeout_ms then begin
          if info.state = Healthy then begin
            info.state <- Suspect;
            Printf.eprintf "Node %d marked as SUSPECT\n%!" id
          end
        end else begin
          if info.state = Suspect then begin
            info.state <- Healthy;
            Printf.eprintf "Node %d back to HEALTHY\n%!" id
          end
        end
      end
    ) t.nodes;
    Mutex.unlock t.lock

  (* Process replication for shards we're primary for *)
  let process_replication t =
    let primary_shards = Wal_replication.Assignment.get_primary_shards
      t.assignment ~node_id:t.id in

    List.iter (fun shard_id ->
      let replica_nodes = Wal_replication.Assignment.get_replica_nodes
        t.assignment ~shard_id in

      List.iter (fun follower_node ->
        match Wal_replication.Sender.get_replication_batch t.repl_sender
                ~shard_id ~follower_node with
        | Some (Wal_replication.ReplicateEntries _ as batch) ->
            let _ = send_to t ~node_id:follower_node
              (ReplicationMessage { msg = batch }) in ()
        | _ -> ()
      ) replica_nodes
    ) primary_shards

  (* Handle incoming message *)
  let handle_message t msg =
    match msg with
    | Heartbeat { from_node; timestamp; state } ->
        handle_heartbeat t ~from_node ~timestamp ~state

    | HeartbeatAck { from_node; timestamp = _ } ->
        Mutex.lock t.lock;
        (match Hashtbl.find_opt t.nodes from_node with
         | Some info -> info.last_heartbeat <- Unix.gettimeofday ()
         | None -> ());
        Mutex.unlock t.lock

    | ReplicationMessage { msg = repl_msg } ->
        (match repl_msg with
         | Wal_replication.ReplicateEntries { shard_id; entries; first_offset = _ } ->
             let response = Wal_replication.Receiver.apply_entries
               t.repl_receiver ~shard_id ~entries in
             (* Find primary node for this shard and send ack *)
             (match Wal_replication.Assignment.get_assignment t.assignment ~shard_id with
              | Some a ->
                  let _ = send_to t ~node_id:a.primary_node
                    (ReplicationMessage { msg = response }) in ()
              | None -> ())
         | Wal_replication.ReplicationAck { shard_id; last_hlc; success; error = _ } ->
             Mutex.lock t.lock;
             (* Find which follower this came from based on which node sent it *)
             let follower_nodes = Wal_replication.Assignment.get_replica_nodes
               t.assignment ~shard_id in
             List.iter (fun follower_node ->
               Wal_replication.Sender.handle_ack t.repl_sender
                 ~shard_id ~follower_node ~last_hlc ~success
             ) follower_nodes;
             Mutex.unlock t.lock
         | Wal_replication.ReplicationNack { shard_id; reason = _; retry_from_hlc } ->
             Mutex.lock t.lock;
             let follower_nodes = Wal_replication.Assignment.get_replica_nodes
               t.assignment ~shard_id in
             List.iter (fun follower_node ->
               Wal_replication.Sender.handle_nack t.repl_sender
                 ~shard_id ~follower_node ~retry_from_hlc
             ) follower_nodes;
             Mutex.unlock t.lock
         | _ -> ())

    | RawBatchReplicationMessage { from_node; msg } ->
        (match t.on_raw_batch_msg with
         | Some cb -> cb from_node msg
         | None -> ())

    | JoinRequest { node_id; addr } ->
        add_node t ~id:node_id ~addr;
        (* Send join response with cluster view *)
        let cluster_view = Hashtbl.fold (fun _ info acc -> info :: acc) t.nodes [] in
        let shard_assignment = Hashtbl.fold (fun shard_id a acc ->
          (shard_id, a.Wal_replication.Assignment.primary_node, a.replica_nodes) :: acc
        ) t.assignment.assignments [] in
        let _ = send_to t ~node_id (JoinResponse {
          success = true;
          cluster_view;
          shard_assignment;
          error = None;
        }) in ()

    | LeaveNotification { node_id; graceful = _ } ->
        remove_node t ~id:node_id

    | _ -> ()

  (* Register a shard store for replication *)
  let register_shard t ~shard_id ~store ~wal_writer =
    if Wal_replication.Assignment.is_primary t.assignment ~node_id:t.id ~shard_id then begin
      Wal_replication.Sender.register_shard t.repl_sender ~shard_id ~wal_writer;
      (* Add all replica nodes as followers for this shard *)
      let replicas = Wal_replication.Assignment.get_replica_nodes t.assignment ~shard_id in
      List.iter (fun follower_node ->
        Wal_replication.Sender.add_follower t.repl_sender ~shard_id ~follower_node
      ) replicas
    end;
    if Wal_replication.Assignment.is_replica t.assignment ~node_id:t.id ~shard_id then
      Wal_replication.Receiver.register_shard t.repl_receiver ~shard_id ~store

  (* Start the cluster node *)
  let start t =
    t.running <- true;
    t.state <- Healthy;

    (* Start listener *)
    let sock = Unix.socket Unix.PF_INET Unix.SOCK_STREAM 0 in
    Unix.setsockopt sock Unix.SO_REUSEADDR true;
    Unix.bind sock (Unix.ADDR_INET (Unix.inet_addr_any, t.addr.port));
    Unix.listen sock 10;
    Unix.set_nonblock sock;
    t.listener <- Some sock;

    Printf.printf "Cluster node %d listening on port %d\n%!" t.id t.addr.port

  (* Stop the cluster node *)
  let stop t =
    t.running <- false;
    t.state <- Leaving;

    (* Notify other nodes *)
    broadcast t (LeaveNotification { node_id = t.id; graceful = true });

    (* Close listener *)
    (match t.listener with
     | Some sock -> Unix.close sock; t.listener <- None
     | None -> ());

    (* Close all connections *)
    Hashtbl.iter (fun _ conn -> Connection.disconnect conn) t.connections

  (* Flush pending sends on all connections — non-blocking *)
  let flush_sends t =
    Mutex.lock t.lock;
    let conns = Hashtbl.fold (fun _id conn acc -> conn :: acc) t.connections [] in
    Mutex.unlock t.lock;
    List.iter (fun conn ->
      Connection.check_connected conn;
      Connection.flush conn
    ) conns

  (* Get cluster statistics *)
  let stats t =
    Mutex.lock t.lock;
    let total_nodes = Hashtbl.length t.nodes in
    let healthy_nodes = Hashtbl.fold (fun _ (info : node_info) acc ->
      if info.state = Healthy then acc + 1 else acc
    ) t.nodes 0 in
    let primary_shards = List.length
      (Wal_replication.Assignment.get_primary_shards t.assignment ~node_id:t.id) in
    let replica_shards = List.length
      (Wal_replication.Assignment.get_replica_shards t.assignment ~node_id:t.id) in
    Mutex.unlock t.lock;
    [
      ("node_id", t.id);
      ("total_nodes", total_nodes);
      ("healthy_nodes", healthy_nodes);
      ("primary_shards", primary_shards);
      ("replica_shards", replica_shards);
    ]
end
