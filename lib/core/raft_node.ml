(** Raft Node - Core Raft consensus implementation using effects

    This module implements the Raft consensus algorithm as described in
    "In Search of an Understandable Consensus Algorithm" (Ongaro & Ousterhout).

    The implementation uses OCaml effects to separate the pure Raft logic
    from I/O operations (network, storage, timers), making it testable
    and portable to different runtime environments.
*)

open Raft_types
open Raft_effects

(** Raft node state *)
type 'a t = {
  config: cluster_config;
  mutable role: role;
  mutable persistent: 'a persistent_state;
  mutable volatile: volatile_state;
  mutable leader_state: leader_state option;
  mutable votes_received: node_id list;  (* During election *)
  mutable current_leader: node_id option;
}

(** Create a new Raft node *)
let create config =
  let persistent = match load_state () with
    | Some state -> state
    | None -> { current_term = 0; voted_for = None; log = [] }
  in
  {
    config;
    role = Follower;
    persistent;
    volatile = { commit_index = 0; last_applied = 0 };
    leader_state = None;
    votes_received = [];
    current_leader = None;
  }

(** Number of nodes needed for majority *)
let majority t =
  let total = 1 + List.length t.config.peers in  (* self + peers *)
  (total / 2) + 1

(** Reset election timer with random timeout *)
let reset_election_timer t =
  cancel_election_timer ();
  let timeout = random_election_timeout
    t.config.election_timeout_min_ms
    t.config.election_timeout_max_ms in
  start_election_timer timeout

(** Become follower *)
let become_follower t term =
  log_info (Printf.sprintf "Becoming follower for term %d" term);
  t.role <- Follower;
  t.persistent <- { t.persistent with current_term = term; voted_for = None };
  t.leader_state <- None;
  t.votes_received <- [];
  cancel_heartbeat_timer ();
  reset_election_timer t;
  persist_state t.persistent

(** Become candidate and start election *)
let become_candidate t =
  let new_term = t.persistent.current_term + 1 in
  log_info (Printf.sprintf "Becoming candidate for term %d" new_term);

  t.role <- Candidate;
  t.persistent <- {
    t.persistent with
    current_term = new_term;
    voted_for = Some t.config.node_id;
  };
  t.votes_received <- [t.config.node_id];  (* Vote for self *)
  t.current_leader <- None;
  persist_state t.persistent;

  (* Reset election timer *)
  reset_election_timer t;

  (* Request votes from all peers *)
  let (last_log_index, last_log_term) = last_log_info t.persistent.log in
  let req = {
    rv_term = new_term;
    rv_candidate_id = t.config.node_id;
    rv_last_log_index = last_log_index;
    rv_last_log_term = last_log_term;
  } in
  broadcast_request_vote req

(** Send heartbeats/AppendEntries to all followers *)
let rec send_heartbeats t =
  match t.leader_state with
  | None -> ()
  | Some leader ->
      List.iter (fun peer ->
        let next_idx = Hashtbl.find leader.next_index peer in
        let prev_log_index = next_idx - 1 in
        let prev_log_term = get_term t.persistent.log prev_log_index in
        let entries = entries_after t.persistent.log prev_log_index in
        let req = {
          ae_term = t.persistent.current_term;
          ae_leader_id = t.config.node_id;
          ae_prev_log_index = prev_log_index;
          ae_prev_log_term = prev_log_term;
          ae_entries = entries;
          ae_leader_commit = t.volatile.commit_index;
        } in
        send_append_entries peer req
      ) t.config.peers

(** Become leader *)
and become_leader t =
  log_info (Printf.sprintf "Becoming leader for term %d" t.persistent.current_term);

  t.role <- Leader;
  t.current_leader <- Some t.config.node_id;
  cancel_election_timer ();

  (* Initialize leader state *)
  let (last_log_index, _) = last_log_info t.persistent.log in
  let next_index = Hashtbl.create 16 in
  let match_index = Hashtbl.create 16 in
  List.iter (fun peer ->
    Hashtbl.replace next_index peer (last_log_index + 1);
    Hashtbl.replace match_index peer 0;
  ) t.config.peers;
  t.leader_state <- Some { next_index; match_index };

  (* Send initial empty AppendEntries (heartbeat) to assert leadership *)
  send_heartbeats t;

  (* Start heartbeat timer *)
  start_heartbeat_timer t.config.heartbeat_interval_ms

(** Handle RequestVote RPC *)
and handle_request_vote t from_node req =
  log_debug (Printf.sprintf "Received RequestVote from %s term=%d" from_node req.rv_term);

  (* Update term if needed *)
  if req.rv_term > t.persistent.current_term then
    become_follower t req.rv_term;

  let vote_granted =
    (* Can only vote if:
       1. Candidate's term >= our term
       2. We haven't voted or already voted for this candidate
       3. Candidate's log is at least as up-to-date as ours *)
    req.rv_term >= t.persistent.current_term &&
    (t.persistent.voted_for = None ||
     t.persistent.voted_for = Some req.rv_candidate_id) &&
    log_is_up_to_date
      ~our_log:t.persistent.log
      ~candidate_last_index:req.rv_last_log_index
      ~candidate_last_term:req.rv_last_log_term
  in

  if vote_granted then begin
    log_info (Printf.sprintf "Granting vote to %s for term %d" req.rv_candidate_id req.rv_term);
    t.persistent <- { t.persistent with voted_for = Some req.rv_candidate_id };
    persist_state t.persistent;
    reset_election_timer t
  end;

  { rv_resp_term = t.persistent.current_term; rv_vote_granted = vote_granted }

(** Handle RequestVote response *)
and handle_request_vote_response t from_node resp =
  log_debug (Printf.sprintf "Received RequestVote response from %s granted=%b" from_node resp.rv_vote_granted);

  (* If response has higher term, become follower *)
  if resp.rv_resp_term > t.persistent.current_term then begin
    become_follower t resp.rv_resp_term;
    ()
  end
  (* Only count vote if we're still a candidate for the same term *)
  else if t.role = Candidate && resp.rv_resp_term = t.persistent.current_term then begin
    if resp.rv_vote_granted && not (List.mem from_node t.votes_received) then begin
      t.votes_received <- from_node :: t.votes_received;
      log_debug (Printf.sprintf "Vote count: %d/%d" (List.length t.votes_received) (majority t));

      (* Check if we have majority *)
      if List.length t.votes_received >= majority t then
        become_leader t
    end
  end

(** Handle AppendEntries RPC *)
and handle_append_entries t from_node (req: 'a append_entries_req) =
  log_debug (Printf.sprintf "Received AppendEntries from %s term=%d entries=%d"
    from_node req.ae_term (List.length req.ae_entries));

  (* Update term if needed *)
  if req.ae_term > t.persistent.current_term then
    become_follower t req.ae_term;

  (* Reject if term is old *)
  if req.ae_term < t.persistent.current_term then
    { ae_resp_term = t.persistent.current_term; ae_success = false; ae_match_index = 0 }
  else begin
    (* Valid leader - reset election timer and record leader *)
    reset_election_timer t;
    t.current_leader <- Some req.ae_leader_id;

    (* If we're candidate, step down *)
    if t.role = Candidate then begin
      t.role <- Follower;
      t.votes_received <- []
    end;

    (* Check if log matches at prev_log_index *)
    let log_ok =
      req.ae_prev_log_index = 0 ||
      (get_term t.persistent.log req.ae_prev_log_index = req.ae_prev_log_term)
    in

    if not log_ok then
      { ae_resp_term = t.persistent.current_term; ae_success = false; ae_match_index = 0 }
    else begin
      (* Append new entries, removing any conflicting ones *)
      let log = ref (truncate_after t.persistent.log req.ae_prev_log_index) in
      List.iter (fun entry ->
        (* Only append if we don't have this entry or it conflicts *)
        match get_entry !log entry.index with
        | Some existing when existing.term = entry.term -> ()  (* Already have it *)
        | Some _ ->
            (* Conflict - truncate and append *)
            log := truncate_after !log (entry.index - 1);
            log := entry :: !log
        | None ->
            log := entry :: !log
      ) req.ae_entries;

      t.persistent <- { t.persistent with log = !log };
      persist_state t.persistent;

      (* Update commit index *)
      if req.ae_leader_commit > t.volatile.commit_index then begin
        let (last_new_index, _) = last_log_info !log in
        t.volatile <- {
          t.volatile with
          commit_index = min req.ae_leader_commit last_new_index
        };
        apply_committed_entries t
      end;

      let (match_index, _) = last_log_info !log in
      { ae_resp_term = t.persistent.current_term; ae_success = true; ae_match_index = match_index }
    end
  end

(** Handle AppendEntries response *)
and handle_append_entries_response t from_node resp =
  log_debug (Printf.sprintf "Received AppendEntries response from %s success=%b match=%d"
    from_node resp.ae_success resp.ae_match_index);

  (* If response has higher term, become follower *)
  if resp.ae_resp_term > t.persistent.current_term then begin
    become_follower t resp.ae_resp_term;
    ()
  end
  (* Only process if we're still leader *)
  else if t.role = Leader then begin
    match t.leader_state with
    | None -> ()
    | Some leader ->
        if resp.ae_success then begin
          (* Update match_index and next_index for this follower *)
          Hashtbl.replace leader.match_index from_node resp.ae_match_index;
          Hashtbl.replace leader.next_index from_node (resp.ae_match_index + 1);

          (* Try to advance commit index *)
          maybe_advance_commit_index t
        end else begin
          (* Decrement next_index and retry *)
          let next = Hashtbl.find leader.next_index from_node in
          if next > 1 then
            Hashtbl.replace leader.next_index from_node (next - 1)
          (* Will retry on next heartbeat *)
        end
  end

(** Try to advance commit index based on match_index values *)
and maybe_advance_commit_index t =
  match t.leader_state with
  | None -> ()
  | Some leader ->
      let (last_log_index, _) = last_log_info t.persistent.log in
      (* Find the highest N such that a majority has match_index >= N *)
      for n = t.volatile.commit_index + 1 to last_log_index do
        (* Only commit entries from current term (Raft safety) *)
        if get_term t.persistent.log n = t.persistent.current_term then begin
          (* Count replicas (including self) *)
          let count = ref 1 in  (* Self *)
          Hashtbl.iter (fun _peer match_idx ->
            if match_idx >= n then incr count
          ) leader.match_index;

          if !count >= majority t then begin
            t.volatile <- { t.volatile with commit_index = n };
            log_debug (Printf.sprintf "Advanced commit index to %d" n);
            apply_committed_entries t
          end
        end
      done

(** Apply committed but not yet applied entries *)
and apply_committed_entries t =
  while t.volatile.last_applied < t.volatile.commit_index do
    let next_to_apply = t.volatile.last_applied + 1 in
    match get_entry t.persistent.log next_to_apply with
    | Some entry ->
        log_debug (Printf.sprintf "Applying entry %d" next_to_apply);
        apply_command entry.command;
        t.volatile <- { t.volatile with last_applied = next_to_apply }
    | None ->
        log_error (Printf.sprintf "Missing log entry %d" next_to_apply);
        t.volatile <- { t.volatile with last_applied = next_to_apply }
  done

(** Handle client command (only valid if leader) *)
let handle_client_command t command =
  if t.role <> Leader then begin
    log_warn "Received client command but not leader";
    Error t.current_leader
  end else begin
    let (last_index, _) = last_log_info t.persistent.log in
    let entry = {
      term = t.persistent.current_term;
      index = last_index + 1;
      command;
    } in
    t.persistent <- { t.persistent with log = entry :: t.persistent.log };
    persist_state t.persistent;
    log_debug (Printf.sprintf "Appended entry %d" entry.index);

    (* Immediately try to replicate *)
    send_heartbeats t;

    Ok entry.index
  end

(** Handle election timeout *)
let handle_election_timeout t =
  match t.role with
  | Leader ->
      (* Leaders don't have election timeouts *)
      ()
  | Follower | Candidate ->
      log_info "Election timeout - starting election";
      become_candidate t

(** Handle heartbeat timeout (leader only) *)
let handle_heartbeat_timeout t =
  if t.role = Leader then begin
    send_heartbeats t;
    start_heartbeat_timer t.config.heartbeat_interval_ms
  end

(** Main event handler *)
let handle_event t (event: 'a raft_event) =
  match event with
  | Election_timeout ->
      handle_election_timeout t;
      None
  | Heartbeat_timeout ->
      handle_heartbeat_timeout t;
      None
  | Received_request_vote (from, req) ->
      let resp = handle_request_vote t from req in
      Some (RequestVoteResp resp)
  | Received_request_vote_response (from, resp) ->
      handle_request_vote_response t from resp;
      None
  | Received_append_entries (from, req) ->
      let resp = handle_append_entries t from req in
      Some (AppendEntriesResp resp)
  | Received_append_entries_response (from, resp) ->
      handle_append_entries_response t from resp;
      None
  | Client_command cmd ->
      let _ = handle_client_command t cmd in
      None

(** Get current leader (if known) *)
let current_leader t = t.current_leader

(** Check if this node is the leader *)
let is_leader t = t.role = Leader

(** Get current term *)
let current_term t = t.persistent.current_term

(** Get current role *)
let current_role t = t.role
