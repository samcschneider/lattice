(** Tests for Raft Consensus Implementation *)

open Raft_types
open Raft_effects
open Cluster_metadata

let () =
  Printf.printf "=== Raft Consensus Tests ===\n\n%!"

let test name f =
  Printf.printf "Test: %s... %!" name;
  try
    f ();
    Printf.printf "PASSED\n%!"
  with e ->
    Printf.printf "FAILED: %s\n%!" (Printexc.to_string e)

(* ============== Raft Types Tests ============== *)

let () = test "last_log_info - empty log" (fun () ->
  let (index, term) = last_log_info [] in
  if index <> 0 || term <> 0 then
    failwith (Printf.sprintf "Expected (0, 0), got (%d, %d)" index term)
)

let () = test "last_log_info - with entries" (fun () ->
  let log = [
    { term = 2; index = 3; command = "cmd3" };
    { term = 2; index = 2; command = "cmd2" };
    { term = 1; index = 1; command = "cmd1" };
  ] in
  let (index, term) = last_log_info log in
  if index <> 3 || term <> 2 then
    failwith (Printf.sprintf "Expected (3, 2), got (%d, %d)" index term)
)

let () = test "get_entry - exists" (fun () ->
  let log = [
    { term = 2; index = 2; command = "cmd2" };
    { term = 1; index = 1; command = "cmd1" };
  ] in
  match get_entry log 1 with
  | Some e when e.command = "cmd1" -> ()
  | Some _ -> failwith "Wrong entry"
  | None -> failwith "Entry not found"
)

let () = test "get_entry - not exists" (fun () ->
  let log = [{ term = 1; index = 1; command = "cmd1" }] in
  match get_entry log 5 with
  | None -> ()
  | Some _ -> failwith "Should not find entry"
)

let () = test "get_term - exists" (fun () ->
  let log = [{ term = 3; index = 1; command = "cmd1" }] in
  if get_term log 1 <> 3 then
    failwith "Expected term 3"
)

let () = test "get_term - not exists returns 0" (fun () ->
  let log = [] in
  if get_term log 1 <> 0 then
    failwith "Expected term 0 for missing entry"
)

let () = test "truncate_after" (fun () ->
  let log = [
    { term = 2; index = 3; command = "cmd3" };
    { term = 2; index = 2; command = "cmd2" };
    { term = 1; index = 1; command = "cmd1" };
  ] in
  let truncated = truncate_after log 2 in
  if List.length truncated <> 2 then
    failwith (Printf.sprintf "Expected 2 entries, got %d" (List.length truncated));
  let (idx, _) = last_log_info truncated in
  if idx <> 2 then
    failwith "Last entry should have index 2"
)

let () = test "entries_after" (fun () ->
  let log = [
    { term = 2; index = 3; command = "cmd3" };
    { term = 2; index = 2; command = "cmd2" };
    { term = 1; index = 1; command = "cmd1" };
  ] in
  let after = entries_after log 1 in
  if List.length after <> 2 then
    failwith (Printf.sprintf "Expected 2 entries after index 1, got %d" (List.length after));
  (* Should be sorted by index *)
  match after with
  | [e1; e2] when e1.index = 2 && e2.index = 3 -> ()
  | _ -> failwith "Entries not sorted correctly"
)

let () = test "log_is_up_to_date - candidate higher term" (fun () ->
  let our_log = [{ term = 1; index = 5; command = () }] in
  (* Candidate has higher term, should be more up to date *)
  if not (log_is_up_to_date ~our_log ~candidate_last_index:1 ~candidate_last_term:2) then
    failwith "Higher term should be more up to date"
)

let () = test "log_is_up_to_date - same term longer log" (fun () ->
  let our_log = [{ term = 1; index = 3; command = () }] in
  (* Same term but longer log *)
  if not (log_is_up_to_date ~our_log ~candidate_last_index:5 ~candidate_last_term:1) then
    failwith "Longer log at same term should be up to date"
)

let () = test "log_is_up_to_date - candidate behind" (fun () ->
  let our_log = [{ term = 2; index = 5; command = () }] in
  (* Candidate has lower term *)
  if log_is_up_to_date ~our_log ~candidate_last_index:10 ~candidate_last_term:1 then
    failwith "Lower term should not be up to date"
)

let () = test "default_config" (fun () ->
  let config = default_config ~node_id:"node1" ~peers:["node2"; "node3"] in
  if config.node_id <> "node1" then
    failwith "Wrong node_id";
  if List.length config.peers <> 2 then
    failwith "Wrong peer count";
  if config.election_timeout_min_ms <> 150 then
    failwith "Wrong election timeout min"
)

(* ============== Cluster Metadata Tests ============== *)

let () = test "cluster metadata - create" (fun () ->
  let state = Cluster_metadata.create ~num_shards:16 () in
  if state.num_shards <> 16 then
    failwith "Wrong num_shards"
)

let () = test "cluster metadata - add node" (fun () ->
  let state = Cluster_metadata.create () in
  let info = {
    node_id = "node1";
    address = "localhost:7000";
    api_address = "localhost:8000";
    status = Active;
    joined_at = 1000L;
    last_heartbeat = 1000L;
  } in
  apply state (AddNode info);
  match Hashtbl.find_opt state.nodes "node1" with
  | Some n when n.address = "localhost:7000" -> ()
  | _ -> failwith "Node not added"
)

let () = test "cluster metadata - remove node clears shards" (fun () ->
  let state = Cluster_metadata.create () in
  let info = {
    node_id = "node1";
    address = "localhost:7000";
    api_address = "localhost:8000";
    status = Active;
    joined_at = 1000L;
    last_heartbeat = 1000L;
  } in
  apply state (AddNode info);
  apply state (AssignShard (0, "node1"));
  apply state (AssignShard (1, "node1"));

  (* Verify shards assigned *)
  if get_shard_owner state 0 <> Some "node1" then
    failwith "Shard 0 not assigned";

  (* Remove node *)
  apply state (RemoveNode "node1");

  (* Shards should be unassigned *)
  if get_shard_owner state 0 <> None then
    failwith "Shard 0 should be unassigned after node removal"
)

let () = test "cluster metadata - assign projection" (fun () ->
  let state = Cluster_metadata.create () in
  apply state (AssignProjection ("user-balance", "node1"));
  match get_projection_owner state "user-balance" with
  | Some "node1" -> ()
  | _ -> failwith "Projection not assigned"
)

let () = test "cluster metadata - update projection checkpoint" (fun () ->
  let state = Cluster_metadata.create () in
  apply state (AssignProjection ("proj1", "node1"));
  apply state (UpdateProjectionCheckpoint ("proj1", 12345L));
  match Hashtbl.find_opt state.projections "proj1" with
  | Some p when p.checkpoint_hlc = 12345L -> ()
  | _ -> failwith "Checkpoint not updated"
)

let () = test "cluster metadata - get node shards" (fun () ->
  let state = Cluster_metadata.create () in
  apply state (AssignShard (0, "node1"));
  apply state (AssignShard (1, "node2"));
  apply state (AssignShard (2, "node1"));
  apply state (AssignShard (3, "node1"));

  let shards = get_node_shards state "node1" in
  if List.length shards <> 3 then
    failwith (Printf.sprintf "Expected 3 shards, got %d" (List.length shards));
  if not (List.mem 0 shards && List.mem 2 shards && List.mem 3 shards) then
    failwith "Wrong shards returned"
)

let () = test "cluster metadata - shard for stream (consistent hashing)" (fun () ->
  let state = Cluster_metadata.create ~num_shards:64 () in
  let shard1 = shard_for_stream state "order-123" in
  let shard2 = shard_for_stream state "order-123" in
  if shard1 <> shard2 then
    failwith "Same stream should map to same shard";
  if shard1 < 0 || shard1 >= 64 then
    failwith "Shard out of range"
)

let () = test "cluster metadata - get active nodes" (fun () ->
  let state = Cluster_metadata.create () in
  let make_node id status = {
    node_id = id;
    address = "localhost:7000";
    api_address = "localhost:8000";
    status;
    joined_at = 1000L;
    last_heartbeat = 1000L;
  } in
  apply state (AddNode (make_node "node1" Active));
  apply state (AddNode (make_node "node2" Draining));
  apply state (AddNode (make_node "node3" Active));

  let active = get_active_nodes state in
  if List.length active <> 2 then
    failwith (Printf.sprintf "Expected 2 active nodes, got %d" (List.length active))
)

let () = test "cluster metadata - compute rebalance" (fun () ->
  let state = Cluster_metadata.create ~num_shards:4 () in
  let make_node id = {
    node_id = id;
    address = "localhost:7000";
    api_address = "localhost:8000";
    status = Active;
    joined_at = 1000L;
    last_heartbeat = 1000L;
  } in
  apply state (AddNode (make_node "node1"));
  apply state (AddNode (make_node "node2"));

  let commands = compute_rebalance state in
  (* Should assign all 4 shards since none are assigned *)
  if List.length commands <> 4 then
    failwith (Printf.sprintf "Expected 4 rebalance commands, got %d" (List.length commands))
)

let () = test "cluster metadata - command_to_json" (fun () ->
  let json = command_to_json (AssignShard (5, "node1")) in
  if not (String.sub json 0 1 = "{") then
    failwith "Expected JSON object";
  if not (String.length json > 10) then
    failwith "JSON too short"
)

(* ============== Raft Node Tests (with effect handler) ============== *)

(* Mutable state for tracking effects during tests *)
module TestEffectState = struct
  let election_timer_started = ref false
  let heartbeat_timer_started = ref false
  let persisted_state = ref None
  let broadcast_count = ref 0
  let applied_commands = ref []

  let reset () =
    election_timer_started := false;
    heartbeat_timer_started := false;
    persisted_state := None;
    broadcast_count := 0;
    applied_commands := []
end

(* Effect handler for testing *)
let run_with_test_effects f =
  TestEffectState.reset ();
  Effect.Deep.match_with f ()
    { retc = (fun x -> x);
      exnc = raise;
      effc = fun (type a) (eff : a Effect.t) ->
        match eff with
        | Start_election_timer _ ->
            Some (fun (k : (a, _) Effect.Deep.continuation) ->
              TestEffectState.election_timer_started := true;
              Effect.Deep.continue k ())
        | Cancel_election_timer ->
            Some (fun k -> Effect.Deep.continue k ())
        | Start_heartbeat_timer _ ->
            Some (fun k ->
              TestEffectState.heartbeat_timer_started := true;
              Effect.Deep.continue k ())
        | Cancel_heartbeat_timer ->
            Some (fun k -> Effect.Deep.continue k ())
        | Persist_state state ->
            Some (fun k ->
              TestEffectState.persisted_state := Some (Obj.magic state);
              Effect.Deep.continue k ())
        | Load_state ->
            Some (fun k -> Effect.Deep.continue k None)
        | Random_election_timeout (min, max) ->
            Some (fun k -> Effect.Deep.continue k ((min + max) / 2))
        | Broadcast_request_vote _ ->
            Some (fun k ->
              incr TestEffectState.broadcast_count;
              Effect.Deep.continue k ())
        | Send_request_vote _ ->
            Some (fun k -> Effect.Deep.continue k ())
        | Send_append_entries _ ->
            Some (fun k -> Effect.Deep.continue k ())
        | Broadcast_append_entries _ ->
            Some (fun k -> Effect.Deep.continue k ())
        | Apply_command cmd ->
            Some (fun k ->
              TestEffectState.applied_commands :=
                (Obj.magic cmd) :: !(TestEffectState.applied_commands);
              Effect.Deep.continue k ())
        | Log_debug _ -> Some (fun k -> Effect.Deep.continue k ())
        | Log_info _ -> Some (fun k -> Effect.Deep.continue k ())
        | Log_warn _ -> Some (fun k -> Effect.Deep.continue k ())
        | Log_error _ -> Some (fun k -> Effect.Deep.continue k ())
        | _ -> None
    }

let () = test "raft node - create starts as follower" (fun () ->
  run_with_test_effects (fun () ->
    let config = default_config ~node_id:"node1" ~peers:["node2"; "node3"] in
    let node = Raft_node.create config in
    if Raft_node.current_role node <> Follower then
      failwith "New node should be Follower"
  )
)

let () = test "raft node - handle_request_vote grants vote" (fun () ->
  run_with_test_effects (fun () ->
    let config = default_config ~node_id:"node1" ~peers:["node2"; "node3"] in
    let node = Raft_node.create config in

    let req = {
      rv_term = 1;
      rv_candidate_id = "node2";
      rv_last_log_index = 0;
      rv_last_log_term = 0;
    } in

    match Raft_node.handle_event node (Received_request_vote ("node2", req)) with
    | Some (RequestVoteResp resp) ->
        if not resp.rv_vote_granted then
          failwith "Should grant vote to valid candidate"
    | _ -> failwith "Expected RequestVoteResp"
  )
)

let () = test "raft node - handle_request_vote rejects stale term" (fun () ->
  run_with_test_effects (fun () ->
    let config = default_config ~node_id:"node1" ~peers:["node2"] in
    let node = Raft_node.create config in

    (* First request advances our term *)
    let req1 = {
      rv_term = 5;
      rv_candidate_id = "node2";
      rv_last_log_index = 0;
      rv_last_log_term = 0;
    } in
    let _ = Raft_node.handle_event node (Received_request_vote ("node2", req1)) in

    (* Second request with lower term should be rejected *)
    let req2 = {
      rv_term = 3;
      rv_candidate_id = "node3";
      rv_last_log_index = 0;
      rv_last_log_term = 0;
    } in
    match Raft_node.handle_event node (Received_request_vote ("node3", req2)) with
    | Some (RequestVoteResp resp) ->
        if resp.rv_vote_granted then
          failwith "Should not grant vote to stale term"
    | _ -> failwith "Expected RequestVoteResp"
  )
)

let () = test "raft node - election timeout starts election" (fun () ->
  run_with_test_effects (fun () ->
    let config = default_config ~node_id:"node1" ~peers:["node2"; "node3"] in
    let node = Raft_node.create config in

    (* Trigger election timeout *)
    let _ = Raft_node.handle_event node Election_timeout in

    if Raft_node.current_role node <> Candidate then
      failwith "Should become Candidate after election timeout";
    if Raft_node.current_term node <> 1 then
      failwith "Term should increment to 1";
    if not (!(TestEffectState.broadcast_count) > 0) then
      failwith "Should broadcast RequestVote"
  )
)

let () = test "raft node - winning election becomes leader" (fun () ->
  run_with_test_effects (fun () ->
    let config = default_config ~node_id:"node1" ~peers:["node2"; "node3"] in
    let node = Raft_node.create config in

    (* Start election *)
    let _ = Raft_node.handle_event node Election_timeout in

    (* Receive vote from node2 (we already voted for ourselves) *)
    let resp = {
      rv_resp_term = 1;
      rv_vote_granted = true;
    } in
    let _ = Raft_node.handle_event node (Received_request_vote_response ("node2", resp)) in

    (* Should now be leader (2 votes = majority of 3) *)
    if Raft_node.current_role node <> Leader then
      failwith "Should become Leader with majority votes";
    if not (Raft_node.is_leader node) then
      failwith "is_leader should return true"
  )
)

let () = test "raft node - handle_append_entries from valid leader" (fun () ->
  run_with_test_effects (fun () ->
    let config = default_config ~node_id:"node1" ~peers:["node2"] in
    let node = Raft_node.create config in

    let req = {
      ae_term = 1;
      ae_leader_id = "node2";
      ae_prev_log_index = 0;
      ae_prev_log_term = 0;
      ae_entries = [];
      ae_leader_commit = 0;
    } in

    match Raft_node.handle_event node (Received_append_entries ("node2", req)) with
    | Some (AppendEntriesResp resp) ->
        if not resp.ae_success then
          failwith "Should accept valid AppendEntries";
        if Raft_node.current_leader node <> Some "node2" then
          failwith "Should record leader"
    | _ -> failwith "Expected AppendEntriesResp"
  )
)

let () = test "raft node - reject AppendEntries with stale term" (fun () ->
  run_with_test_effects (fun () ->
    let config = default_config ~node_id:"node1" ~peers:["node2"] in
    let node = Raft_node.create config in

    (* First, advance our term via a vote request *)
    let vote_req = {
      rv_term = 5;
      rv_candidate_id = "node2";
      rv_last_log_index = 0;
      rv_last_log_term = 0;
    } in
    let _ = Raft_node.handle_event node (Received_request_vote ("node2", vote_req)) in

    (* Now receive AppendEntries with old term *)
    let ae_req = {
      ae_term = 3;
      ae_leader_id = "node2";
      ae_prev_log_index = 0;
      ae_prev_log_term = 0;
      ae_entries = [];
      ae_leader_commit = 0;
    } in

    match Raft_node.handle_event node (Received_append_entries ("node2", ae_req)) with
    | Some (AppendEntriesResp resp) ->
        if resp.ae_success then
          failwith "Should reject AppendEntries with stale term"
    | _ -> failwith "Expected AppendEntriesResp"
  )
)

let () = test "raft node - leader handles client command" (fun () ->
  run_with_test_effects (fun () ->
    let config = default_config ~node_id:"node1" ~peers:["node2"; "node3"] in
    let node = Raft_node.create config in

    (* Become leader *)
    let _ = Raft_node.handle_event node Election_timeout in
    let resp = { rv_resp_term = 1; rv_vote_granted = true } in
    let _ = Raft_node.handle_event node (Received_request_vote_response ("node2", resp)) in

    (* Submit client command *)
    let _ = Raft_node.handle_event node (Client_command "set x=1") in

    (* State should be persisted *)
    if !(TestEffectState.persisted_state) = None then
      failwith "Should persist state after client command"
  )
)

let () =
  Printf.printf "\n=== All Raft Tests Complete ===\n%!"
