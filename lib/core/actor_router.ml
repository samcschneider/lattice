(** Actor Router - Routes actor commands to the correct node based on shard ownership

    The router implements the core colocation guarantee:
    - Actor ID hashes to a shard
    - Shard is owned by exactly one node
    - Actor runs on the node that owns its shard (colocated with event stream)

    When a request arrives at the wrong node, it's forwarded to the owner.
*)

(** Actor command - a message to be processed by an actor *)
type actor_command = {
  actor_id: string;      (* Unique actor identifier, e.g., "order-123" *)
  actor_type: string;    (* Actor type for routing/instantiation *)
  command_name: string;  (* Command name, e.g., "change_status" *)
  payload: string;       (* JSON payload *)
  correlation_id: string; (* For tracking request/response *)
}

(** Response from actor command *)
type actor_response = {
  correlation_id: string;
  success: bool;
  result: string;        (* JSON result or error message *)
}

(** Routing decision *)
type route_decision =
  | Local                           (* Process locally on this node *)
  | Forward of { node_id: string; address: string }  (* Forward to remote node *)
  | NoOwner of { shard_id: int }    (* Shard has no assigned owner *)

(** Router state *)
type t = {
  node_id: string;                  (* This node's ID *)
  metadata: Cluster_metadata.t;     (* Cluster metadata (shard assignments) *)
  mutable api_addresses: (string, string) Hashtbl.t;  (* node_id -> api_address *)
}

(** Create a new router *)
let create ~node_id ~metadata =
  {
    node_id;
    metadata;
    api_addresses = Hashtbl.create 8;
  }

(** Register a node's API address *)
let register_node_address t ~node_id ~api_address =
  Hashtbl.replace t.api_addresses node_id api_address

(** Remove a node's API address *)
let unregister_node t ~node_id =
  Hashtbl.remove t.api_addresses node_id

(** Compute shard for an actor ID *)
let shard_for_actor t actor_id =
  Cluster_metadata.shard_for_stream t.metadata actor_id

(** Determine where to route a command *)
let route t actor_id =
  let shard_id = shard_for_actor t actor_id in
  match Cluster_metadata.get_shard_owner t.metadata shard_id with
  | None -> NoOwner { shard_id }
  | Some owner_id when owner_id = t.node_id -> Local
  | Some owner_id ->
      match Hashtbl.find_opt t.api_addresses owner_id with
      | Some address -> Forward { node_id = owner_id; address }
      | None -> NoOwner { shard_id }  (* Owner exists but address unknown *)

(** Encode actor command to binary *)
let encode_command cmd =
  let buf = Buffer.create 256 in
  (* Format: lengths + strings *)
  let add_string s =
    Buffer.add_uint16_le buf (String.length s);
    Buffer.add_string buf s
  in
  add_string cmd.actor_id;
  add_string cmd.actor_type;
  add_string cmd.command_name;
  Buffer.add_int32_le buf (Int32.of_int (String.length cmd.payload));
  Buffer.add_string buf cmd.payload;
  add_string cmd.correlation_id;
  Buffer.contents buf

(** Decode actor command from binary *)
let decode_command data =
  let buf = Bytes.of_string data in
  let pos = ref 0 in
  let read_string () =
    let len = Bytes.get_uint16_le buf !pos in
    pos := !pos + 2;
    let s = Bytes.sub_string buf !pos len in
    pos := !pos + len;
    s
  in
  let actor_id = read_string () in
  let actor_type = read_string () in
  let command_name = read_string () in
  let payload_len = Int32.to_int (Bytes.get_int32_le buf !pos) in
  pos := !pos + 4;
  let payload = Bytes.sub_string buf !pos payload_len in
  pos := !pos + payload_len;
  let correlation_id = read_string () in
  { actor_id; actor_type; command_name; payload; correlation_id }

(** Encode actor response to binary *)
let encode_response resp =
  let buf = Buffer.create 256 in
  Buffer.add_uint16_le buf (String.length resp.correlation_id);
  Buffer.add_string buf resp.correlation_id;
  Buffer.add_uint8 buf (if resp.success then 1 else 0);
  Buffer.add_int32_le buf (Int32.of_int (String.length resp.result));
  Buffer.add_string buf resp.result;
  Buffer.contents buf

(** Decode actor response from binary *)
let decode_response data =
  let buf = Bytes.of_string data in
  let pos = ref 0 in
  let cid_len = Bytes.get_uint16_le buf !pos in
  pos := !pos + 2;
  let correlation_id = Bytes.sub_string buf !pos cid_len in
  pos := !pos + cid_len;
  let success = Bytes.get_uint8 buf !pos = 1 in
  pos := !pos + 1;
  let result_len = Int32.to_int (Bytes.get_int32_le buf !pos) in
  pos := !pos + 4;
  let result = Bytes.sub_string buf !pos result_len in
  { correlation_id; success; result }

(** Message tags for API protocol *)
module Proto = struct
  let tag_actor_command = 0x40
  let tag_actor_response = 0x41
  let tag_forward_command = 0x42  (* Forwarded command from another node *)
  let tag_forward_response = 0x43 (* Response to forwarded command *)

  (** Encode a tagged message *)
  let encode_tagged tag data =
    let buf = Buffer.create (1 + String.length data) in
    Buffer.add_uint8 buf tag;
    Buffer.add_string buf data;
    Buffer.contents buf

  (** Decode tag from message *)
  let decode_tag data =
    if String.length data < 1 then None
    else Some (Char.code data.[0], String.sub data 1 (String.length data - 1))
end

(** Simple JSON helpers for parsing actor commands from text *)
module Json = struct
  (** Extract string value from simple JSON *)
  let get_string json key =
    let pattern = Printf.sprintf "\"%s\"[ \t]*:[ \t]*\"\\([^\"]*\\)\"" key in
    try
      let re = Str.regexp pattern in
      if Str.search_forward re json 0 >= 0 then
        Some (Str.matched_group 1 json)
      else None
    with Not_found -> None

  (** Extract object value from simple JSON (returns raw string) *)
  let get_object json key =
    let pattern = Printf.sprintf "\"%s\"[ \t]*:[ \t]*\\({[^}]*}\\)" key in
    try
      let re = Str.regexp pattern in
      if Str.search_forward re json 0 >= 0 then
        Some (Str.matched_group 1 json)
      else None
    with Not_found -> None

  (** Parse actor command from JSON text
      Format: {"actor_id": "...", "actor_type": "...", "command": "...", "payload": {...}}
  *)
  let parse_command json =
    match get_string json "actor_id",
          get_string json "actor_type",
          get_string json "command" with
    | Some actor_id, Some actor_type, Some command_name ->
        let payload = match get_object json "payload" with
          | Some p -> p
          | None -> "{}"
        in
        let correlation_id = match get_string json "correlation_id" with
          | Some cid -> cid
          | None -> Printf.sprintf "%d-%d" (Unix.getpid ()) (Random.int 1000000)
        in
        Some { actor_id; actor_type; command_name; payload; correlation_id }
    | _ -> None

  (** Format actor response as JSON *)
  let format_response resp =
    Printf.sprintf "{\"correlation_id\":\"%s\",\"success\":%b,\"result\":%s}"
      resp.correlation_id resp.success
      (if resp.result = "" then "null" else resp.result)
end

(** Get routing statistics *)
let stats t =
  let total_shards = t.metadata.num_shards in
  let assigned_shards = Hashtbl.length t.metadata.shards in
  let local_shards = List.length (Cluster_metadata.get_node_shards t.metadata t.node_id) in
  [
    ("total_shards", total_shards);
    ("assigned_shards", assigned_shards);
    ("local_shards", local_shards);
    ("known_nodes", Hashtbl.length t.api_addresses);
  ]

(** Debug: print shard distribution *)
let print_shard_distribution t =
  Printf.printf "Shard distribution (num_shards=%d):\n" t.metadata.num_shards;
  let by_node = Hashtbl.create 8 in
  for shard_id = 0 to t.metadata.num_shards - 1 do
    match Cluster_metadata.get_shard_owner t.metadata shard_id with
    | Some owner ->
        let count = match Hashtbl.find_opt by_node owner with
          | Some c -> c | None -> 0 in
        Hashtbl.replace by_node owner (count + 1)
    | None -> ()
  done;
  Hashtbl.iter (fun node count ->
    Printf.printf "  %s: %d shards\n" node count
  ) by_node
