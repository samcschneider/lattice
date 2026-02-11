(** Consumer Group - Coordinated Consumption for Horizontal Scaling

    Consumer groups allow multiple consumers to share the processing load
    of a topic. Events are partitioned and each partition is assigned to
    exactly one consumer at a time.
*)

module EE = Event_envelope

(** Partition assignment strategy *)
type partition_strategy =
  | RoundRobin      (* Distribute partitions evenly *)
  | Hash            (* Assign based on hash of consumer ID *)
  | Sticky          (* Minimize reassignments on rebalance *)

(** Consumer group member *)
type member = {
  consumer_id: string;
  joined_at: string;
  last_heartbeat: string;
  assigned_partitions: int list;
}

(** Consumer group state *)
type consumer_group = {
  id: string;
  topic: EE.topic;
  partition_count: int;
  members: member list;
  strategy: partition_strategy;
  created_at: string;
}

(** Group coordination event *)
type group_event =
  | MemberJoined of string
  | MemberLeft of string
  | HeartbeatReceived of string
  | Rebalanced of (string * int list) list

(* ============================================
   Consumer Group Tables
   ============================================ *)

(** Ensure consumer group tables exist *)
let ensure_group_tables conn ~context_name =
  Pg_target.ensure_context_schema conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in

  (* Groups table *)
  let groups_sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._consumer_groups (
      id TEXT PRIMARY KEY,
      topic TEXT NOT NULL,
      partition_count INT NOT NULL DEFAULT 8,
      strategy TEXT NOT NULL DEFAULT 'round_robin',
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  |} schema in
  Pg_target.execute conn groups_sql [];

  (* Members table *)
  let members_sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._group_members (
      group_id TEXT NOT NULL,
      consumer_id TEXT NOT NULL,
      joined_at TIMESTAMPTZ DEFAULT NOW(),
      last_heartbeat TIMESTAMPTZ DEFAULT NOW(),
      PRIMARY KEY (group_id, consumer_id),
      FOREIGN KEY (group_id) REFERENCES %s._consumer_groups(id) ON DELETE CASCADE
    )
  |} schema schema in
  Pg_target.execute conn members_sql [];

  (* Partition assignments table *)
  let assignments_sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._partition_assignments (
      group_id TEXT NOT NULL,
      partition_id INT NOT NULL,
      consumer_id TEXT NOT NULL,
      assigned_at TIMESTAMPTZ DEFAULT NOW(),
      PRIMARY KEY (group_id, partition_id),
      FOREIGN KEY (group_id) REFERENCES %s._consumer_groups(id) ON DELETE CASCADE
    )
  |} schema schema in
  Pg_target.execute conn assignments_sql [];

  (* Index for heartbeat cleanup *)
  let idx_sql = Printf.sprintf {|
    CREATE INDEX IF NOT EXISTS %s_heartbeat_idx
    ON %s._group_members (last_heartbeat)
  |} context_name schema in
  Pg_target.execute conn idx_sql []

(** Drop consumer group tables (for testing) *)
let drop_group_tables conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  Pg_target.execute conn (Printf.sprintf "DROP TABLE IF EXISTS %s._partition_assignments CASCADE" schema) [];
  Pg_target.execute conn (Printf.sprintf "DROP TABLE IF EXISTS %s._group_members CASCADE" schema) [];
  Pg_target.execute conn (Printf.sprintf "DROP TABLE IF EXISTS %s._consumer_groups CASCADE" schema) []

(* ============================================
   Group Management
   ============================================ *)

(** Convert strategy to string *)
let strategy_to_string = function
  | RoundRobin -> "round_robin"
  | Hash -> "hash"
  | Sticky -> "sticky"

(** Convert string to strategy *)
let strategy_of_string = function
  | "round_robin" -> RoundRobin
  | "hash" -> Hash
  | "sticky" -> Sticky
  | _ -> RoundRobin

(** Create a new consumer group *)
let create_group conn ~context_name ~group_id ~topic ~partition_count ~strategy =
  ensure_group_tables conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let topic_str = EE.topic_to_string topic in
  let sql = Printf.sprintf {|
    INSERT INTO %s._consumer_groups (id, topic, partition_count, strategy)
    VALUES ($1, $2, $3, $4)
    ON CONFLICT (id) DO NOTHING
    RETURNING id
  |} schema in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_string group_id;
    Pg_target.Value.of_string topic_str;
    Pg_target.Value.of_int partition_count;
    Pg_target.Value.of_string (strategy_to_string strategy);
  ] in
  List.length rows > 0

(** Get consumer group by ID *)
let get_group conn ~context_name ~group_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT id, topic, partition_count, strategy, created_at::text
    FROM %s._consumer_groups
    WHERE id = $1
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string group_id] in
    match rows with
    | [[id_val; topic_val; pc_val; strat_val; created_val]] ->
        let id = Pg_target.Value.to_string id_val |> Option.value ~default:"" in
        let topic_str = Pg_target.Value.to_string topic_val |> Option.value ~default:"" in
        let partition_count = Pg_target.Value.to_int pc_val |> Option.value ~default:8 in
        let strategy = Pg_target.Value.to_string strat_val
          |> Option.value ~default:"round_robin"
          |> strategy_of_string in
        let created_at = Pg_target.Value.to_string created_val |> Option.value ~default:"" in
        let topic = EE.topic_of_string topic_str in
        Some {
          id;
          topic;
          partition_count;
          members = [];  (* Will be populated separately *)
          strategy;
          created_at;
        }
    | _ -> None
  with _ -> None

(** Delete a consumer group *)
let delete_group conn ~context_name ~group_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "DELETE FROM %s._consumer_groups WHERE id = $1 RETURNING id" schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string group_id] in
    List.length rows > 0
  with _ -> false

(** Check if group exists *)
let group_exists conn ~context_name ~group_id =
  get_group conn ~context_name ~group_id |> Option.is_some

(* ============================================
   Member Management
   ============================================ *)

(** Join a consumer group *)
let join_group conn ~context_name ~group_id ~consumer_id =
  ensure_group_tables conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    INSERT INTO %s._group_members (group_id, consumer_id)
    VALUES ($1, $2)
    ON CONFLICT (group_id, consumer_id) DO UPDATE
    SET last_heartbeat = NOW()
    RETURNING consumer_id
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string group_id;
      Pg_target.Value.of_string consumer_id;
    ] in
    List.length rows > 0
  with _ -> false

(** Leave a consumer group *)
let leave_group conn ~context_name ~group_id ~consumer_id =
  let schema = Pg_target.escape_identifier context_name in

  (* Remove assignments *)
  let del_assign = Printf.sprintf {|
    DELETE FROM %s._partition_assignments
    WHERE group_id = $1 AND consumer_id = $2
  |} schema in
  Pg_target.execute conn del_assign [
    Pg_target.Value.of_string group_id;
    Pg_target.Value.of_string consumer_id;
  ];

  (* Remove member *)
  let del_member = Printf.sprintf {|
    DELETE FROM %s._group_members
    WHERE group_id = $1 AND consumer_id = $2
    RETURNING consumer_id
  |} schema in
  try
    let rows = Pg_target.query conn del_member [
      Pg_target.Value.of_string group_id;
      Pg_target.Value.of_string consumer_id;
    ] in
    List.length rows > 0
  with _ -> false

(** Send heartbeat *)
let heartbeat conn ~context_name ~group_id ~consumer_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    UPDATE %s._group_members
    SET last_heartbeat = NOW()
    WHERE group_id = $1 AND consumer_id = $2
    RETURNING consumer_id
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string group_id;
      Pg_target.Value.of_string consumer_id;
    ] in
    List.length rows > 0
  with _ -> false

(** Check if consumer is member of group *)
let is_member conn ~context_name ~group_id ~consumer_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT consumer_id FROM %s._group_members
    WHERE group_id = $1 AND consumer_id = $2
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string group_id;
      Pg_target.Value.of_string consumer_id;
    ] in
    List.length rows > 0
  with _ -> false

(** Get all members of a group *)
let get_members conn ~context_name ~group_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT consumer_id, joined_at::text, last_heartbeat::text
    FROM %s._group_members
    WHERE group_id = $1
    ORDER BY joined_at
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string group_id] in
    List.filter_map (fun row ->
      match row with
      | [cid_val; joined_val; hb_val] ->
          let consumer_id = Pg_target.Value.to_string cid_val |> Option.value ~default:"" in
          let joined_at = Pg_target.Value.to_string joined_val |> Option.value ~default:"" in
          let last_heartbeat = Pg_target.Value.to_string hb_val |> Option.value ~default:"" in
          Some { consumer_id; joined_at; last_heartbeat; assigned_partitions = [] }
      | _ -> None
    ) rows
  with _ -> []

(** Remove stale members (no heartbeat in timeout period) *)
let remove_stale_members conn ~context_name ~group_id ~timeout_seconds =
  let schema = Pg_target.escape_identifier context_name in

  (* First remove assignments for stale members *)
  let del_assign = Printf.sprintf {|
    DELETE FROM %s._partition_assignments pa
    USING %s._group_members gm
    WHERE pa.group_id = gm.group_id
    AND pa.consumer_id = gm.consumer_id
    AND pa.group_id = $1
    AND gm.last_heartbeat < NOW() - interval '%d seconds'
  |} schema schema timeout_seconds in
  Pg_target.execute conn del_assign [Pg_target.Value.of_string group_id];

  (* Then remove members *)
  let del_members = Printf.sprintf {|
    DELETE FROM %s._group_members
    WHERE group_id = $1
    AND last_heartbeat < NOW() - interval '%d seconds'
    RETURNING consumer_id
  |} schema timeout_seconds in
  try
    let rows = Pg_target.query conn del_members [Pg_target.Value.of_string group_id] in
    List.length rows
  with _ -> 0

(* ============================================
   Partition Assignment
   ============================================ *)

(** Assign a partition to a consumer *)
let assign_partition conn ~context_name ~group_id ~partition_id ~consumer_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    INSERT INTO %s._partition_assignments (group_id, partition_id, consumer_id)
    VALUES ($1, $2, $3)
    ON CONFLICT (group_id, partition_id) DO UPDATE
    SET consumer_id = $3, assigned_at = NOW()
    RETURNING partition_id
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string group_id;
      Pg_target.Value.of_int partition_id;
      Pg_target.Value.of_string consumer_id;
    ] in
    List.length rows > 0
  with _ -> false

(** Unassign a partition *)
let unassign_partition conn ~context_name ~group_id ~partition_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    DELETE FROM %s._partition_assignments
    WHERE group_id = $1 AND partition_id = $2
  |} schema in
  Pg_target.execute conn sql [
    Pg_target.Value.of_string group_id;
    Pg_target.Value.of_int partition_id;
  ]

(** Get partition assignment for a consumer *)
let get_assignment conn ~context_name ~group_id ~consumer_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT partition_id
    FROM %s._partition_assignments
    WHERE group_id = $1 AND consumer_id = $2
    ORDER BY partition_id
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string group_id;
      Pg_target.Value.of_string consumer_id;
    ] in
    List.filter_map (fun row ->
      match row with
      | [pid_val] -> Pg_target.Value.to_int pid_val
      | _ -> None
    ) rows
  with _ -> []

(** Get all partition assignments for a group *)
let get_all_assignments conn ~context_name ~group_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT consumer_id, partition_id
    FROM %s._partition_assignments
    WHERE group_id = $1
    ORDER BY consumer_id, partition_id
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string group_id] in
    (* Group by consumer_id *)
    let assignments = Hashtbl.create 16 in
    List.iter (fun row ->
      match row with
      | [cid_val; pid_val] ->
          let consumer_id = Pg_target.Value.to_string cid_val |> Option.value ~default:"" in
          let partition_id = Pg_target.Value.to_int pid_val |> Option.value ~default:0 in
          let existing = Hashtbl.find_opt assignments consumer_id |> Option.value ~default:[] in
          Hashtbl.replace assignments consumer_id (partition_id :: existing)
      | _ -> ()
    ) rows;
    Hashtbl.fold (fun k v acc -> (k, List.rev v) :: acc) assignments []
  with _ -> []

(* ============================================
   Rebalancing
   ============================================ *)

(** Compute partition assignment using round-robin strategy *)
let compute_round_robin_assignment ~partition_count ~members =
  let member_count = List.length members in
  if member_count = 0 then []
  else
    let assignments = Array.make member_count [] in
    for i = 0 to partition_count - 1 do
      let idx = i mod member_count in
      assignments.(idx) <- i :: assignments.(idx)
    done;
    List.mapi (fun i (m : member) ->
      (m.consumer_id, List.rev assignments.(i))
    ) members

(** Compute partition assignment using hash strategy *)
let compute_hash_assignment ~partition_count ~members =
  let member_count = List.length members in
  if member_count = 0 then []
  else
    (* Create sorted list of members by consumer_id hash *)
    let sorted_members = List.sort (fun (m1 : member) (m2 : member) ->
      compare (Hashtbl.hash m1.consumer_id) (Hashtbl.hash m2.consumer_id)
    ) members in
    compute_round_robin_assignment ~partition_count ~members:sorted_members

(** Compute partition assignment using sticky strategy (minimize moves) *)
let compute_sticky_assignment ~partition_count ~members ~current_assignments =
  let member_ids = List.map (fun (m : member) -> m.consumer_id) members in
  let result = Hashtbl.create 16 in

  (* Initialize result with empty lists for all members *)
  List.iter (fun cid -> Hashtbl.add result cid []) member_ids;

  (* Keep assignments for members that are still present *)
  List.iter (fun (cid, partitions) ->
    if List.mem cid member_ids then
      Hashtbl.replace result cid partitions
  ) current_assignments;

  (* Find unassigned partitions *)
  let assigned = List.concat (List.map snd current_assignments) in
  let unassigned = ref [] in
  for i = 0 to partition_count - 1 do
    if not (List.mem i assigned) then
      unassigned := i :: !unassigned
  done;

  (* Assign unassigned partitions using round-robin among members *)
  let members_array = Array.of_list member_ids in
  let idx = ref 0 in
  List.iter (fun partition ->
    let cid = members_array.(!idx mod Array.length members_array) in
    let current = Hashtbl.find result cid in
    Hashtbl.replace result cid (partition :: current);
    incr idx
  ) (List.rev !unassigned);

  Hashtbl.fold (fun k v acc -> (k, List.sort compare v) :: acc) result []

(** Rebalance partition assignments for a group *)
let rebalance conn ~context_name ~group_id ~strategy =
  match get_group conn ~context_name ~group_id with
  | None -> []
  | Some group ->
      let members = get_members conn ~context_name ~group_id in
      if List.length members = 0 then []
      else begin
        let current = get_all_assignments conn ~context_name ~group_id in

        let new_assignments = match strategy with
          | RoundRobin ->
              compute_round_robin_assignment
                ~partition_count:group.partition_count
                ~members
          | Hash ->
              compute_hash_assignment
                ~partition_count:group.partition_count
                ~members
          | Sticky ->
              compute_sticky_assignment
                ~partition_count:group.partition_count
                ~members
                ~current_assignments:current
        in

        (* Apply new assignments *)
        List.iter (fun (consumer_id, partitions) ->
          List.iter (fun partition_id ->
            let _ = assign_partition conn ~context_name ~group_id ~partition_id ~consumer_id in
            ()
          ) partitions
        ) new_assignments;

        new_assignments
      end

(** Trigger rebalance when member joins or leaves *)
let rebalance_on_change conn ~context_name ~group_id =
  match get_group conn ~context_name ~group_id with
  | Some group -> rebalance conn ~context_name ~group_id ~strategy:group.strategy
  | None -> []

(* ============================================
   Partition Calculation
   ============================================ *)

(** Calculate partition for an event based on source (aggregate ID) *)
let partition_for_event ~partition_count (envelope : EE.event_envelope) =
  let hash = Hashtbl.hash envelope.source in
  hash mod partition_count

(** Check if this consumer should process the event *)
let should_process ~assigned_partitions ~partition_count envelope =
  let partition = partition_for_event ~partition_count envelope in
  List.mem partition assigned_partitions

(* ============================================
   Group Statistics
   ============================================ *)

(** Count groups in context *)
let count_groups conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "SELECT COUNT(*) FROM %s._consumer_groups" schema in
  try
    let rows = Pg_target.query conn sql [] in
    match rows with
    | [[cnt_val]] -> Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L |> Int64.to_int
    | _ -> 0
  with _ -> 0

(** Count members in a group *)
let count_members conn ~context_name ~group_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "SELECT COUNT(*) FROM %s._group_members WHERE group_id = $1" schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string group_id] in
    match rows with
    | [[cnt_val]] -> Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L |> Int64.to_int
    | _ -> 0
  with _ -> 0
