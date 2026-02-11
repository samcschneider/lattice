(** Raft Types - Core data structures for Raft consensus *)

(** Node identifier *)
type node_id = string

(** Term number (monotonically increasing) *)
type term = int

(** Log index (1-based, 0 means no entries) *)
type log_index = int

(** Raft node role *)
type role =
  | Follower
  | Candidate
  | Leader

(** Log entry *)
type 'a log_entry = {
  term: term;
  index: log_index;
  command: 'a;
}

(** Persistent state (must survive restarts) *)
type 'a persistent_state = {
  current_term: term;
  voted_for: node_id option;
  log: 'a log_entry list;  (* In production, use a proper log structure *)
}

(** Volatile state (all nodes) *)
type volatile_state = {
  commit_index: log_index;
  last_applied: log_index;
}

(** Volatile state (leader only) *)
type leader_state = {
  next_index: (node_id, log_index) Hashtbl.t;   (* For each follower *)
  match_index: (node_id, log_index) Hashtbl.t;  (* Highest replicated *)
}

(** RequestVote RPC *)
type request_vote_req = {
  rv_term: term;
  rv_candidate_id: node_id;
  rv_last_log_index: log_index;
  rv_last_log_term: term;
}

type request_vote_resp = {
  rv_resp_term: term;
  rv_vote_granted: bool;
}

(** AppendEntries RPC *)
type 'a append_entries_req = {
  ae_term: term;
  ae_leader_id: node_id;
  ae_prev_log_index: log_index;
  ae_prev_log_term: term;
  ae_entries: 'a log_entry list;
  ae_leader_commit: log_index;
}

type append_entries_resp = {
  ae_resp_term: term;
  ae_success: bool;
  ae_match_index: log_index;  (* Optimization: tell leader where we matched *)
}

(** RPC message wrapper *)
type 'a rpc_request =
  | RequestVote of request_vote_req
  | AppendEntries of 'a append_entries_req

type 'a rpc_response =
  | RequestVoteResp of request_vote_resp
  | AppendEntriesResp of append_entries_resp

(** Cluster configuration *)
type cluster_config = {
  node_id: node_id;
  peers: node_id list;
  election_timeout_min_ms: int;
  election_timeout_max_ms: int;
  heartbeat_interval_ms: int;
}

let default_config ~node_id ~peers = {
  node_id;
  peers;
  election_timeout_min_ms = 150;
  election_timeout_max_ms = 300;
  heartbeat_interval_ms = 50;
}

(** Get last log index and term *)
let last_log_info (log: 'a log_entry list) : log_index * term =
  match log with
  | [] -> (0, 0)
  | entry :: _ -> (entry.index, entry.term)

(** Check if candidate's log is at least as up-to-date as ours *)
let log_is_up_to_date ~our_log ~candidate_last_index ~candidate_last_term =
  let (our_last_index, our_last_term) = last_log_info our_log in
  (* Raft paper §5.4.1: compare by term first, then by index *)
  candidate_last_term > our_last_term ||
  (candidate_last_term = our_last_term && candidate_last_index >= our_last_index)

(** Find entry at given index *)
let get_entry (log: 'a log_entry list) (index: log_index) : 'a log_entry option =
  List.find_opt (fun e -> e.index = index) log

(** Get term of entry at index (0 if not found) *)
let get_term (log: 'a log_entry list) (index: log_index) : term =
  match get_entry log index with
  | Some e -> e.term
  | None -> 0

(** Truncate log after given index (keep entries <= index) *)
let truncate_after (log: 'a log_entry list) (index: log_index) : 'a log_entry list =
  List.filter (fun e -> e.index <= index) log

(** Get entries after given index *)
let entries_after (log: 'a log_entry list) (index: log_index) : 'a log_entry list =
  List.filter (fun e -> e.index > index) log
  |> List.sort (fun a b -> compare a.index b.index)
