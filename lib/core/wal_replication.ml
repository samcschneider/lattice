(** WAL Replication - Stream WAL entries between nodes

    Supports partitioned replication where each shard is replicated
    to a subset of follower nodes (e.g., RF=2 for 3-node clusters).

    Replication flow:
      Primary                          Follower
         |                                |
         |-- WAL Entry (stream) --------->|
         |                                |-- Apply to local WAL
         |                                |-- Add to buffer
         |<-------- Ack (hlc) ------------|
         |                                |
         |-- Update replication state     |
*)

(* Replication position for a shard on a follower *)
type replication_position = {
  shard_id: int;
  last_hlc: Hlc.t option;           (* Last replicated HLC *)
  last_segment: string option;       (* Last segment file *)
  last_offset: int64;                (* Offset in segment *)
}

(* Replication state for a primary -> follower relationship *)
type replication_stream = {
  shard_id: int;
  follower_node: int;
  mutable position: replication_position;
  mutable is_active: bool;
  mutable last_ack_time: float;
  mutable pending_entries: int;      (* Entries sent but not acked *)
}

(* Replication configuration *)
type config = {
  batch_size: int;                   (* Max entries per replication batch *)
  ack_timeout_ms: int;               (* Timeout waiting for ack *)
  retry_delay_ms: int;               (* Delay before retry on failure *)
  max_pending: int;                  (* Max entries pending ack *)
}

let default_config = {
  batch_size = 1000;
  ack_timeout_ms = 5000;
  retry_delay_ms = 1000;
  max_pending = 10000;
}

(* Replication message types *)
type replication_message =
  | ReplicateEntries of {
      shard_id: int;
      entries: Wal_entry.t list;
      first_offset: int64;
    }
  | ReplicationAck of {
      shard_id: int;
      last_hlc: Hlc.t;
      success: bool;
      error: string option;
    }
  | ReplicationNack of {
      shard_id: int;
      reason: string;
      retry_from_hlc: Hlc.t option;  (* Follower requests replay from here *)
    }
  | ReplicationHeartbeat of {
      shard_id: int;
      position: replication_position;
    }

(* Serialization for network transport *)
module Proto = struct
  (* Message type tags *)
  let tag_replicate_entries = 0x01
  let tag_replication_ack = 0x02
  let tag_replication_nack = 0x03
  let tag_heartbeat = 0x04

  let encode_position (pos : replication_position) =
    let buf = Buffer.create 64 in
    Buffer.add_int32_le buf (Int32.of_int pos.shard_id);
    (* HLC option *)
    (match pos.last_hlc with
     | None -> Buffer.add_uint8 buf 0
     | Some hlc ->
         Buffer.add_uint8 buf 1;
         Buffer.add_int64_le buf (Hlc.to_int64 hlc));
    (* Segment option *)
    (match pos.last_segment with
     | None -> Buffer.add_uint16_le buf 0
     | Some seg ->
         Buffer.add_uint16_le buf (String.length seg);
         Buffer.add_string buf seg);
    Buffer.add_int64_le buf pos.last_offset;
    Buffer.contents buf

  let decode_position ?(node_id=0) data offset =
    let pos = ref offset in
    let shard_id = Int32.to_int (Bytes.get_int32_le data !pos) in
    pos := !pos + 4;
    let has_hlc = Bytes.get_uint8 data !pos in
    pos := !pos + 1;
    let last_hlc = if has_hlc = 0 then None else begin
      let hlc = Hlc.of_int64 ~node_id (Bytes.get_int64_le data !pos) in
      pos := !pos + 8;
      Some hlc
    end in
    let seg_len = Bytes.get_uint16_le data !pos in
    pos := !pos + 2;
    let last_segment = if seg_len = 0 then None else begin
      let seg = Bytes.sub_string data !pos seg_len in
      pos := !pos + seg_len;
      Some seg
    end in
    let last_offset = Bytes.get_int64_le data !pos in
    pos := !pos + 8;
    ({ shard_id; last_hlc; last_segment; last_offset }, !pos)

  let encode_message msg =
    let buf = Buffer.create 256 in
    (match msg with
     | ReplicateEntries { shard_id; entries; first_offset } ->
         Buffer.add_uint8 buf tag_replicate_entries;
         Buffer.add_int32_le buf (Int32.of_int shard_id);
         Buffer.add_int64_le buf first_offset;
         Buffer.add_int32_le buf (Int32.of_int (List.length entries));
         List.iter (fun entry ->
           let encoded = Wal_entry.encode entry in
           Buffer.add_bytes buf encoded
         ) entries

     | ReplicationAck { shard_id; last_hlc; success; error } ->
         Buffer.add_uint8 buf tag_replication_ack;
         Buffer.add_int32_le buf (Int32.of_int shard_id);
         Buffer.add_int64_le buf (Hlc.to_int64 last_hlc);
         Buffer.add_uint8 buf (if success then 1 else 0);
         (match error with
          | None -> Buffer.add_uint16_le buf 0
          | Some e ->
              Buffer.add_uint16_le buf (String.length e);
              Buffer.add_string buf e)

     | ReplicationNack { shard_id; reason; retry_from_hlc } ->
         Buffer.add_uint8 buf tag_replication_nack;
         Buffer.add_int32_le buf (Int32.of_int shard_id);
         Buffer.add_uint16_le buf (String.length reason);
         Buffer.add_string buf reason;
         (match retry_from_hlc with
          | None -> Buffer.add_uint8 buf 0
          | Some hlc ->
              Buffer.add_uint8 buf 1;
              Buffer.add_int64_le buf (Hlc.to_int64 hlc))

     | ReplicationHeartbeat { shard_id; position } ->
         Buffer.add_uint8 buf tag_heartbeat;
         Buffer.add_int32_le buf (Int32.of_int shard_id);
         Buffer.add_string buf (encode_position position));
    Buffer.contents buf

  let decode_message ?(node_id=0) data =
    let buf = Bytes.of_string data in
    let tag = Bytes.get_uint8 buf 0 in
    let pos = ref 1 in
    match tag with
    | t when t = tag_replicate_entries ->
        let shard_id = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let first_offset = Bytes.get_int64_le buf !pos in
        pos := !pos + 8;
        let num_entries = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let entries = List.init num_entries (fun _ ->
          match Wal_entry.decode ~node_id buf ~offset:!pos with
          | Wal_entry.Ok (entry, consumed) ->
              pos := !pos + consumed;
              entry
          | _ -> failwith "Failed to decode WAL entry"
        ) in
        ReplicateEntries { shard_id; entries; first_offset }

    | t when t = tag_replication_ack ->
        let shard_id = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let last_hlc = Hlc.of_int64 ~node_id (Bytes.get_int64_le buf !pos) in
        pos := !pos + 8;
        let success = Bytes.get_uint8 buf !pos = 1 in
        pos := !pos + 1;
        let err_len = Bytes.get_uint16_le buf !pos in
        pos := !pos + 2;
        let error = if err_len = 0 then None
          else Some (Bytes.sub_string buf !pos err_len) in
        ReplicationAck { shard_id; last_hlc; success; error }

    | t when t = tag_replication_nack ->
        let shard_id = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let reason_len = Bytes.get_uint16_le buf !pos in
        pos := !pos + 2;
        let reason = Bytes.sub_string buf !pos reason_len in
        pos := !pos + reason_len;
        let has_retry = Bytes.get_uint8 buf !pos = 1 in
        pos := !pos + 1;
        let retry_from_hlc = if has_retry then
          Some (Hlc.of_int64 ~node_id (Bytes.get_int64_le buf !pos))
        else None in
        ReplicationNack { shard_id; reason; retry_from_hlc }

    | t when t = tag_heartbeat ->
        let shard_id = Int32.to_int (Bytes.get_int32_le buf !pos) in
        pos := !pos + 4;
        let (position, _) = decode_position ~node_id buf !pos in
        ReplicationHeartbeat { shard_id; position }

    | _ -> failwith (Printf.sprintf "Unknown replication message tag: %d" tag)
end

(* Primary-side replication sender *)
module Sender = struct
  type t = {
    node_id: int;
    config: config;
    streams: (int * int, replication_stream) Hashtbl.t;  (* (shard_id, follower) -> stream *)
    wal_writers: (int, Wal_writer.t) Hashtbl.t;          (* shard_id -> writer *)
    lock: Mutex.t;
  }

  let create ~node_id ?(config=default_config) () = {
    node_id;
    config;
    streams = Hashtbl.create 64;
    wal_writers = Hashtbl.create 64;
    lock = Mutex.create ();
  }

  let register_shard t ~shard_id ~wal_writer =
    Mutex.lock t.lock;
    Hashtbl.replace t.wal_writers shard_id wal_writer;
    Mutex.unlock t.lock

  let add_follower t ~shard_id ~follower_node =
    Mutex.lock t.lock;
    let stream = {
      shard_id;
      follower_node;
      position = {
        shard_id;
        last_hlc = None;
        last_segment = None;
        last_offset = 0L;
      };
      is_active = true;
      last_ack_time = Unix.gettimeofday ();
      pending_entries = 0;
    } in
    Hashtbl.replace t.streams (shard_id, follower_node) stream;
    Mutex.unlock t.lock

  let remove_follower t ~shard_id ~follower_node =
    Mutex.lock t.lock;
    Hashtbl.remove t.streams (shard_id, follower_node);
    Mutex.unlock t.lock

  (* Get next batch of entries to replicate *)
  let get_replication_batch t ~shard_id ~follower_node : replication_message option =
    Mutex.lock t.lock;
    let result = match Hashtbl.find_opt t.streams (shard_id, follower_node),
                       Hashtbl.find_opt t.wal_writers shard_id with
    | Some stream, Some wal_writer when stream.is_active ->
        if stream.pending_entries >= t.config.max_pending then
          None  (* Back-pressure: too many pending *)
        else begin
          let entries = ref [] in
          let first_offset = ref 0L in
          let count = ref 0 in
          Wal_writer.iter_from ~node_id:t.node_id wal_writer
            ~after_hlc:(Option.value stream.position.last_hlc
                         ~default:(Hlc.of_int64 0L))
            (fun entry offset ->
              if !count = 0 then first_offset := offset;
              entries := entry :: !entries;
              incr count;
              !count < t.config.batch_size  (* continue while under batch size *)
            );
          if !entries = [] then None
          else begin
            stream.pending_entries <- stream.pending_entries + !count;
            Some (ReplicateEntries {
              shard_id;
              entries = List.rev !entries;
              first_offset = !first_offset;
            })
          end
        end
    | _ -> None
    in
    Mutex.unlock t.lock;
    result

  (* Handle acknowledgment from follower *)
  let handle_ack t ~shard_id ~follower_node ~last_hlc ~success =
    Mutex.lock t.lock;
    (match Hashtbl.find_opt t.streams (shard_id, follower_node) with
     | Some stream ->
         if success then begin
           stream.position <- { stream.position with last_hlc = Some last_hlc };
           stream.last_ack_time <- Unix.gettimeofday ();
           stream.pending_entries <- 0  (* Reset on successful ack *)
         end else begin
           stream.pending_entries <- 0  (* Will retry *)
         end
     | None -> ());
    Mutex.unlock t.lock

  (* Handle nack - follower requests replay from specific position *)
  let handle_nack t ~shard_id ~follower_node ~retry_from_hlc =
    Mutex.lock t.lock;
    (match Hashtbl.find_opt t.streams (shard_id, follower_node) with
     | Some stream ->
         stream.position <- { stream.position with last_hlc = retry_from_hlc };
         stream.pending_entries <- 0
     | None -> ());
    Mutex.unlock t.lock

  (* Get replication lag for monitoring *)
  let get_lag t ~shard_id ~follower_node : int64 option =
    Mutex.lock t.lock;
    let result = match Hashtbl.find_opt t.streams (shard_id, follower_node),
                       Hashtbl.find_opt t.wal_writers shard_id with
    | Some stream, Some wal_writer ->
        let primary_hlc = Wal_writer.last_hlc wal_writer in
        (match stream.position.last_hlc, primary_hlc with
         | Some follower, Some primary ->
             Some (Int64.sub (Hlc.to_int64 primary) (Hlc.to_int64 follower))
         | None, Some primary -> Some (Hlc.to_int64 primary)
         | _ -> Some 0L)
    | _ -> None
    in
    Mutex.unlock t.lock;
    result

  (* Get all streams for a shard *)
  let get_shard_streams t ~shard_id : replication_stream list =
    Mutex.lock t.lock;
    let result = Hashtbl.fold (fun (sid, _) stream acc ->
      if sid = shard_id then stream :: acc else acc
    ) t.streams [] in
    Mutex.unlock t.lock;
    result
end

(* Follower-side replication receiver *)
module Receiver = struct
  type t = {
    node_id: int;
    stores: (int, Wal_store.WALShardStore.t) Hashtbl.t;  (* shard_id -> store *)
    positions: (int, replication_position) Hashtbl.t;     (* shard_id -> position *)
    lock: Mutex.t;
  }

  let create ~node_id () = {
    node_id;
    stores = Hashtbl.create 64;
    positions = Hashtbl.create 64;
    lock = Mutex.create ();
  }

  let register_shard t ~shard_id ~store =
    Mutex.lock t.lock;
    Hashtbl.replace t.stores shard_id store;
    Hashtbl.replace t.positions shard_id {
      shard_id;
      last_hlc = None;
      last_segment = None;
      last_offset = 0L;
    };
    Mutex.unlock t.lock

  (* Apply replicated entries *)
  let apply_entries t ~shard_id ~entries : replication_message =
    Mutex.lock t.lock;
    let result = match Hashtbl.find_opt t.stores shard_id with
    | Some store ->
        let last_hlc = ref None in
        let error = ref None in
        List.iter (fun (entry : Wal_entry.t) ->
          if !error = None then begin
            let repl_entry : Sharded_store.replication_entry = {
              stream_id = entry.stream_id;
              hlc = entry.hlc;
              event_type = entry.event_type;
              payload = entry.payload;
              metadata = entry.metadata;
            } in
            match Wal_store.WALShardStore.apply_replication store repl_entry with
            | Ok () -> last_hlc := Some entry.hlc
            | Error msg -> error := Some msg
          end
        ) entries;
        (match !last_hlc, !error with
         | Some hlc, None ->
             (* Update position *)
             (match Hashtbl.find_opt t.positions shard_id with
              | Some pos ->
                  Hashtbl.replace t.positions shard_id { pos with last_hlc = Some hlc }
              | None -> ());
             ReplicationAck { shard_id; last_hlc = hlc; success = true; error = None }
         | _, Some err ->
             ReplicationAck {
               shard_id;
               last_hlc = Option.value !last_hlc ~default:(Hlc.of_int64 0L);
               success = false;
               error = Some err
             }
         | None, None ->
             ReplicationNack {
               shard_id;
               reason = "No entries applied";
               retry_from_hlc = None
             })
    | None ->
        ReplicationNack {
          shard_id;
          reason = Printf.sprintf "Shard %d not registered" shard_id;
          retry_from_hlc = None
        }
    in
    Mutex.unlock t.lock;
    result

  (* Handle incoming replication message *)
  let handle_message t msg : replication_message option =
    match msg with
    | ReplicateEntries { shard_id; entries; first_offset = _ } ->
        Some (apply_entries t ~shard_id ~entries)
    | ReplicationHeartbeat { shard_id; position = _ } ->
        (* Respond with our current position *)
        Mutex.lock t.lock;
        let pos = Hashtbl.find_opt t.positions shard_id in
        Mutex.unlock t.lock;
        (match pos with
         | Some p -> Some (ReplicationHeartbeat { shard_id; position = p })
         | None -> None)
    | _ -> None  (* Ack/Nack are for sender *)

  (* Get current position for a shard *)
  let get_position t ~shard_id : replication_position option =
    Mutex.lock t.lock;
    let result = Hashtbl.find_opt t.positions shard_id in
    Mutex.unlock t.lock;
    result
end

(* Replication assignment - which shards replicate to which nodes *)
module Assignment = struct
  type replica_assignment = {
    shard_id: int;
    primary_node: int;
    replica_nodes: int list;
  }

  type t = {
    assignments: (int, replica_assignment) Hashtbl.t;  (* shard_id -> assignment *)
    node_shards: (int, int list) Hashtbl.t;            (* node_id -> primary shards *)
    node_replicas: (int, int list) Hashtbl.t;          (* node_id -> replica shards *)
  }

  let create () = {
    assignments = Hashtbl.create 256;
    node_shards = Hashtbl.create 16;
    node_replicas = Hashtbl.create 16;
  }

  (* Helper to update a list in a hashtbl *)
  let update_list tbl key value =
    let existing = Option.value (Hashtbl.find_opt tbl key) ~default:[] in
    Hashtbl.replace tbl key (value :: existing)

  (** Generate shard assignments for a cluster.

      @param num_shards Total number of shards
      @param num_nodes Number of nodes in the cluster
      @param replication_factor Total copies of each shard (1 = no replication)

      Assignment strategy:
      - Primaries are distributed round-robin across nodes
      - Replicas are assigned to the next (RF-1) nodes in ring order
      - This ensures even distribution and that replicas are on different nodes

      Example with 5 nodes, RF=3:
        Shard 0: primary=0, replicas=[1,2]
        Shard 1: primary=1, replicas=[2,3]
        Shard 2: primary=2, replicas=[3,4]
        Shard 3: primary=3, replicas=[4,0]
        Shard 4: primary=4, replicas=[0,1]
        ...
  *)
  let generate ~num_shards ~num_nodes ~replication_factor : t =
    let t = create () in
    let rf = min replication_factor num_nodes in  (* Can't have more replicas than nodes *)

    for shard = 0 to num_shards - 1 do
      (* Assign primary round-robin *)
      let primary = shard mod num_nodes in

      (* Assign replicas to the next (RF-1) nodes in ring order *)
      let replicas = List.init (rf - 1) (fun i ->
        (primary + i + 1) mod num_nodes
      ) in

      let assignment = {
        shard_id = shard;
        primary_node = primary;
        replica_nodes = replicas;
      } in
      Hashtbl.replace t.assignments shard assignment;

      (* Update node indexes *)
      update_list t.node_shards primary shard;
      List.iter (fun replica -> update_list t.node_replicas replica shard) replicas
    done;
    t

  (* Generate RF=2 assignment for 3-node cluster (legacy, for compatibility) *)
  let generate_rf2_3node ~num_shards : t =
    generate ~num_shards ~num_nodes:3 ~replication_factor:2

  (* Get assignment for a shard *)
  let get_assignment t ~shard_id =
    Hashtbl.find_opt t.assignments shard_id

  (* Get primary shards for a node *)
  let get_primary_shards t ~node_id =
    Option.value (Hashtbl.find_opt t.node_shards node_id) ~default:[]

  (* Get replica shards for a node *)
  let get_replica_shards t ~node_id =
    Option.value (Hashtbl.find_opt t.node_replicas node_id) ~default:[]

  (* Get nodes that should receive replicas for a shard *)
  let get_replica_nodes t ~shard_id =
    match Hashtbl.find_opt t.assignments shard_id with
    | Some a -> a.replica_nodes
    | None -> []

  (* Check if a node is primary for a shard *)
  let is_primary t ~node_id ~shard_id =
    match Hashtbl.find_opt t.assignments shard_id with
    | Some a -> a.primary_node = node_id
    | None -> false

  (* Check if a node is replica for a shard *)
  let is_replica t ~node_id ~shard_id =
    match Hashtbl.find_opt t.assignments shard_id with
    | Some a -> List.mem node_id a.replica_nodes
    | None -> false
end
