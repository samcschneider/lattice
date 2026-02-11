(** Raft Effects - Effect definitions for Raft consensus

    Effects allow clean separation of Raft logic from I/O,
    making the implementation testable and portable.
*)

open Raft_types

(** Timer effects *)
type _ Effect.t +=
  | Start_election_timer : int -> unit Effect.t
      (** Start election timer with given timeout in ms *)
  | Cancel_election_timer : unit Effect.t
      (** Cancel the current election timer *)
  | Start_heartbeat_timer : int -> unit Effect.t
      (** Start heartbeat timer (leader only) *)
  | Cancel_heartbeat_timer : unit Effect.t
      (** Cancel heartbeat timer *)

(** Network effects *)
type _ Effect.t +=
  | Send_request_vote : (node_id * request_vote_req) -> unit Effect.t
      (** Send RequestVote RPC to a peer *)
  | Send_append_entries : (node_id * 'a append_entries_req) -> unit Effect.t
      (** Send AppendEntries RPC to a peer *)
  | Broadcast_request_vote : request_vote_req -> unit Effect.t
      (** Send RequestVote to all peers *)
  | Broadcast_append_entries : 'a append_entries_req -> unit Effect.t
      (** Send AppendEntries to all peers (heartbeat or replication) *)

(** Storage effects *)
type _ Effect.t +=
  | Persist_state : 'a persistent_state -> unit Effect.t
      (** Persist current term, voted_for, and log to durable storage *)
  | Load_state : 'a persistent_state option Effect.t
      (** Load persisted state on startup *)

(** Random effects *)
type _ Effect.t +=
  | Random_election_timeout : (int * int) -> int Effect.t
      (** Get random timeout between min and max ms *)

(** State machine effects *)
type _ Effect.t +=
  | Apply_command : 'a -> unit Effect.t
      (** Apply a committed command to the state machine *)

(** Logging effects *)
type _ Effect.t +=
  | Log_debug : string -> unit Effect.t
  | Log_info : string -> unit Effect.t
  | Log_warn : string -> unit Effect.t
  | Log_error : string -> unit Effect.t

(** Convenience functions for performing effects *)

let start_election_timer timeout_ms =
  Effect.perform (Start_election_timer timeout_ms)

let cancel_election_timer () =
  Effect.perform Cancel_election_timer

let start_heartbeat_timer interval_ms =
  Effect.perform (Start_heartbeat_timer interval_ms)

let cancel_heartbeat_timer () =
  Effect.perform Cancel_heartbeat_timer

let send_request_vote peer req =
  Effect.perform (Send_request_vote (peer, req))

let send_append_entries peer req =
  Effect.perform (Send_append_entries (peer, req))

let broadcast_request_vote req =
  Effect.perform (Broadcast_request_vote req)

let broadcast_append_entries req =
  Effect.perform (Broadcast_append_entries req)

let persist_state state =
  Effect.perform (Persist_state state)

let load_state () =
  Effect.perform Load_state

let random_election_timeout min_ms max_ms =
  Effect.perform (Random_election_timeout (min_ms, max_ms))

let apply_command cmd =
  Effect.perform (Apply_command cmd)

let log_debug msg = Effect.perform (Log_debug msg)
let log_info msg = Effect.perform (Log_info msg)
let log_warn msg = Effect.perform (Log_warn msg)
let log_error msg = Effect.perform (Log_error msg)

(** Event types that trigger Raft state transitions *)
type 'a raft_event =
  | Election_timeout
      (** Election timer fired - start election if follower/candidate *)
  | Heartbeat_timeout
      (** Heartbeat timer fired - send AppendEntries if leader *)
  | Received_request_vote of (node_id * request_vote_req)
      (** Received RequestVote RPC from candidate *)
  | Received_request_vote_response of (node_id * request_vote_resp)
      (** Received response to our RequestVote *)
  | Received_append_entries of (node_id * 'a append_entries_req)
      (** Received AppendEntries RPC from leader *)
  | Received_append_entries_response of (node_id * append_entries_resp)
      (** Received response to our AppendEntries *)
  | Client_command of 'a
      (** Client submitted a command to replicate *)
