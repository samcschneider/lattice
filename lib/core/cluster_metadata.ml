(** Cluster Metadata - State machine for Raft consensus

    This module defines the cluster metadata that Raft replicates:
    - Shard assignments
    - Projection ownership
    - Node membership
    - Schema registry
    - Cluster configuration
*)

open Raft_types

(** Shard ID *)
type shard_id = int

(** Projection name *)
type projection_name = string

(** Node status *)
type node_status =
  | Active
  | Draining    (* Being removed, shards migrating away *)
  | Inactive    (* Not receiving traffic *)

(** Node info *)
type node_info = {
  node_id: node_id;
  address: string;      (* host:port for cluster communication *)
  api_address: string;  (* host:port for client API *)
  status: node_status;
  joined_at: int64;     (* Unix timestamp *)
  last_heartbeat: int64;
}

(** Shard assignment *)
type shard_assignment = {
  shard_id: shard_id;
  owner: node_id;
  replicas: node_id list;  (* For future replication *)
}

(** Projection assignment *)
type projection_assignment = {
  projection_name: projection_name;
  owner: node_id;
  checkpoint_hlc: int64;  (* Last processed HLC *)
}

(** Schema info (simplified - real impl would have full schema) *)
type schema_info = {
  event_type: string;
  version: int;
  schema_json: string;
  registered_at: int64;
}

(** Cluster metadata state *)
type t = {
  (* Shard assignments: shard_id -> assignment *)
  shards: (shard_id, shard_assignment) Hashtbl.t;

  (* Projection assignments: name -> assignment *)
  projections: (projection_name, projection_assignment) Hashtbl.t;

  (* Node registry: node_id -> info *)
  nodes: (node_id, node_info) Hashtbl.t;

  (* Schema registry: event_type -> versions *)
  schemas: (string, schema_info list) Hashtbl.t;

  (* Configuration *)
  mutable num_shards: int;

  (* Virtual shard mapping: virtual_shard_id -> physical_partition_id.
     65536 entries. Initially many-to-one mapping. *)
  mutable virtual_shard_mapping: int array;
}

(** Commands that modify cluster metadata *)
type command =
  (* Node membership *)
  | AddNode of node_info
  | RemoveNode of node_id
  | UpdateNodeStatus of node_id * node_status
  | UpdateNodeHeartbeat of node_id * int64

  (* Shard management *)
  | AssignShard of shard_id * node_id
  | ReassignShard of shard_id * node_id  (* From current owner to new *)
  | SetNumShards of int

  (* Projection management *)
  | AssignProjection of projection_name * node_id
  | ReleaseProjection of projection_name
  | UpdateProjectionCheckpoint of projection_name * int64

  (* ISR management *)
  | UpdateISR of shard_id * node_id list

  (* Virtual shard mapping (schema for future shard splitting) *)
  | UpdateVirtualShardMapping of int array  (* virtual_shard -> physical_partition *)

  (* Schema management *)
  | RegisterSchema of schema_info

(** Create empty cluster metadata *)
let virtual_shard_count = 65536

let create ?(num_shards=64) () =
  let mapping = Array.init virtual_shard_count (fun v -> v mod num_shards) in
  {
    shards = Hashtbl.create num_shards;
    projections = Hashtbl.create 16;
    nodes = Hashtbl.create 8;
    schemas = Hashtbl.create 32;
    num_shards;
    virtual_shard_mapping = mapping;
  }

(** Apply a command to the state machine *)
let apply state cmd =
  match cmd with
  | AddNode info ->
      Hashtbl.replace state.nodes info.node_id info

  | RemoveNode node_id ->
      Hashtbl.remove state.nodes node_id;
      (* Also remove from shard assignments *)
      Hashtbl.filter_map_inplace (fun _shard_id (assignment : shard_assignment) ->
        if assignment.owner = node_id then None
        else Some assignment
      ) state.shards;
      (* Release projections *)
      Hashtbl.filter_map_inplace (fun _name (assignment : projection_assignment) ->
        if assignment.owner = node_id then None
        else Some assignment
      ) state.projections

  | UpdateNodeStatus (node_id, status) ->
      (match Hashtbl.find_opt state.nodes node_id with
       | Some info -> Hashtbl.replace state.nodes node_id { info with status }
       | None -> ())

  | UpdateNodeHeartbeat (node_id, timestamp) ->
      (match Hashtbl.find_opt state.nodes node_id with
       | Some info -> Hashtbl.replace state.nodes node_id { info with last_heartbeat = timestamp }
       | None -> ())

  | AssignShard (shard_id, node_id) ->
      Hashtbl.replace state.shards shard_id {
        shard_id;
        owner = node_id;
        replicas = [];
      }

  | ReassignShard (shard_id, new_owner) ->
      (match Hashtbl.find_opt state.shards shard_id with
       | Some assignment ->
           Hashtbl.replace state.shards shard_id { assignment with owner = new_owner }
       | None ->
           Hashtbl.replace state.shards shard_id {
             shard_id;
             owner = new_owner;
             replicas = [];
           })

  | SetNumShards num ->
      state.num_shards <- num

  | AssignProjection (name, node_id) ->
      Hashtbl.replace state.projections name {
        projection_name = name;
        owner = node_id;
        checkpoint_hlc = 0L;
      }

  | ReleaseProjection name ->
      Hashtbl.remove state.projections name

  | UpdateProjectionCheckpoint (name, hlc) ->
      (match Hashtbl.find_opt state.projections name with
       | Some assignment ->
           Hashtbl.replace state.projections name { assignment with checkpoint_hlc = hlc }
       | None -> ())

  | UpdateISR (shard_id, isr) ->
      (match Hashtbl.find_opt state.shards shard_id with
       | Some assignment ->
           Hashtbl.replace state.shards shard_id { assignment with replicas = isr }
       | None -> ())

  | UpdateVirtualShardMapping mapping ->
      if Array.length mapping = virtual_shard_count then
        state.virtual_shard_mapping <- mapping

  | RegisterSchema info ->
      let versions = match Hashtbl.find_opt state.schemas info.event_type with
        | Some existing -> info :: existing
        | None -> [info]
      in
      Hashtbl.replace state.schemas info.event_type versions

(** Get shard owner *)
let get_shard_owner state shard_id =
  match Hashtbl.find_opt state.shards shard_id with
  | Some assignment -> Some assignment.owner
  | None -> None

(** Get all shards for a node *)
let get_node_shards state node_id =
  Hashtbl.fold (fun shard_id (assignment : shard_assignment) acc ->
    if assignment.owner = node_id then shard_id :: acc
    else acc
  ) state.shards []

(** Get projection owner *)
let get_projection_owner state name =
  match Hashtbl.find_opt state.projections name with
  | Some assignment -> Some assignment.owner
  | None -> None

(** Get active nodes *)
let get_active_nodes state =
  Hashtbl.fold (fun _node_id info acc ->
    if info.status = Active then info :: acc
    else acc
  ) state.nodes []

(** Compute shard assignment for a stream ID *)
let shard_for_stream state stream_id =
  let hash = Hashtbl.hash stream_id in
  hash mod state.num_shards

(** Get node that owns a stream *)
let get_stream_owner state stream_id =
  let shard_id = shard_for_stream state stream_id in
  get_shard_owner state shard_id

(** Map a key to a physical partition via virtual shard space *)
let physical_partition_for_key state key =
  let hash = Hashtbl.hash key in
  let virtual_shard = hash mod virtual_shard_count in
  state.virtual_shard_mapping.(virtual_shard)

(** Rebalance shards across active nodes *)
let compute_rebalance state =
  let active_nodes = get_active_nodes state in
  if List.length active_nodes = 0 then
    []
  else begin
    let commands = ref [] in
    let node_ids = List.map (fun n -> n.node_id) active_nodes in
    let num_nodes = List.length node_ids in

    (* Assign each shard to a node (round-robin for simplicity) *)
    for shard_id = 0 to state.num_shards - 1 do
      let target_node = List.nth node_ids (shard_id mod num_nodes) in
      let current_owner = get_shard_owner state shard_id in
      if current_owner <> Some target_node then
        commands := AssignShard (shard_id, target_node) :: !commands
    done;

    !commands
  end

(** Serialize command to JSON (for Raft log) *)
let command_to_json cmd =
  match cmd with
  | AddNode info ->
      Printf.sprintf {|{"cmd":"AddNode","node_id":"%s","address":"%s","api_address":"%s"}|}
        info.node_id info.address info.api_address
  | RemoveNode node_id ->
      Printf.sprintf {|{"cmd":"RemoveNode","node_id":"%s"}|} node_id
  | UpdateNodeStatus (node_id, status) ->
      let status_str = match status with
        | Active -> "active"
        | Draining -> "draining"
        | Inactive -> "inactive"
      in
      Printf.sprintf {|{"cmd":"UpdateNodeStatus","node_id":"%s","status":"%s"}|}
        node_id status_str
  | UpdateNodeHeartbeat (node_id, ts) ->
      Printf.sprintf {|{"cmd":"UpdateNodeHeartbeat","node_id":"%s","timestamp":%Ld}|}
        node_id ts
  | AssignShard (shard_id, node_id) ->
      Printf.sprintf {|{"cmd":"AssignShard","shard_id":%d,"node_id":"%s"}|}
        shard_id node_id
  | ReassignShard (shard_id, node_id) ->
      Printf.sprintf {|{"cmd":"ReassignShard","shard_id":%d,"node_id":"%s"}|}
        shard_id node_id
  | SetNumShards num ->
      Printf.sprintf {|{"cmd":"SetNumShards","num":%d}|} num
  | AssignProjection (name, node_id) ->
      Printf.sprintf {|{"cmd":"AssignProjection","name":"%s","node_id":"%s"}|}
        name node_id
  | ReleaseProjection name ->
      Printf.sprintf {|{"cmd":"ReleaseProjection","name":"%s"}|} name
  | UpdateProjectionCheckpoint (name, hlc) ->
      Printf.sprintf {|{"cmd":"UpdateProjectionCheckpoint","name":"%s","hlc":%Ld}|}
        name hlc
  | UpdateISR (shard_id, isr) ->
      let isr_str = String.concat "," (List.map (fun id ->
        Printf.sprintf {|"%s"|} id) isr) in
      Printf.sprintf {|{"cmd":"UpdateISR","shard_id":%d,"isr":[%s]}|}
        shard_id isr_str
  | UpdateVirtualShardMapping _mapping ->
      {|{"cmd":"UpdateVirtualShardMapping"}|}
  | RegisterSchema info ->
      Printf.sprintf {|{"cmd":"RegisterSchema","event_type":"%s","version":%d,"schema":%s}|}
        info.event_type info.version info.schema_json
