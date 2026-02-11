(** Subscriptions - Durable event subscriptions with filtering

    Subscription types:
    - Durable: Named, resumable subscriptions that survive restarts
    - Ephemeral: Workflow-specific subscriptions with auto-cleanup
*)

open Cloud_events

(* ============================================
   Event Filters (Serializable DSL)
   ============================================ *)

type filter_value =
  | StringVal of string
  | IntVal of int
  | FloatVal of float
  | BoolVal of bool

type event_filter =
  (* Field comparisons *)
  | Eq of string * filter_value
  | Ne of string * filter_value
  | Gt of string * filter_value
  | Gte of string * filter_value
  | Lt of string * filter_value
  | Lte of string * filter_value
  (* Set membership *)
  | In of string * filter_value list
  | NotIn of string * filter_value list
  (* String matching *)
  | StartsWith of string * string
  | Contains of string * string
  (* Logical combinators *)
  | And of event_filter list
  | Or of event_filter list
  | Not of event_filter
  (* Match all *)
  | MatchAll

(* Filter builder helpers *)
let field_eq field value = Eq (field, StringVal value)
let field_eq_int field value = Eq (field, IntVal value)
let field_in field values = In (field, List.map (fun v -> StringVal v) values)
let ( &&& ) a b = And [a; b]
let ( ||| ) a b = Or [a; b]

(* ============================================
   Filter Evaluation
   ============================================ *)

(* Extract field value from CloudEvent *)
let get_field_value event field =
  match field with
  | "id" -> Some (StringVal event.id)
  | "source" -> Some (StringVal event.source)
  | "type" -> Some (StringVal event.type_)
  | "subject" -> Option.map (fun s -> StringVal s) event.subject
  | _ ->
      (* Check extensions *)
      match get_extension event field with
      | Some v -> Some (StringVal v)
      | None ->
          (* Try to extract from JSON data *)
          (try
            let json = Yojson.Basic.from_string (Bytes.to_string event.data) in
            match Yojson.Basic.Util.member field json with
            | `String s -> Some (StringVal s)
            | `Int i -> Some (IntVal i)
            | `Float f -> Some (FloatVal f)
            | `Bool b -> Some (BoolVal b)
            | _ -> None
          with _ -> None)

let compare_values v1 v2 =
  match v1, v2 with
  | StringVal s1, StringVal s2 -> String.compare s1 s2
  | IntVal i1, IntVal i2 -> compare i1 i2
  | FloatVal f1, FloatVal f2 -> compare f1 f2
  | BoolVal b1, BoolVal b2 -> compare b1 b2
  | _ -> -999  (* Type mismatch *)

let rec evaluate_filter event filter =
  match filter with
  | MatchAll -> true

  | Eq (field, expected) ->
      (match get_field_value event field with
       | Some actual -> compare_values actual expected = 0
       | None -> false)

  | Ne (field, expected) ->
      (match get_field_value event field with
       | Some actual -> compare_values actual expected <> 0
       | None -> true)

  | Gt (field, expected) ->
      (match get_field_value event field with
       | Some actual -> compare_values actual expected > 0
       | None -> false)

  | Gte (field, expected) ->
      (match get_field_value event field with
       | Some actual -> compare_values actual expected >= 0
       | None -> false)

  | Lt (field, expected) ->
      (match get_field_value event field with
       | Some actual -> compare_values actual expected < 0
       | None -> false)

  | Lte (field, expected) ->
      (match get_field_value event field with
       | Some actual -> compare_values actual expected <= 0
       | None -> false)

  | In (field, values) ->
      (match get_field_value event field with
       | Some actual -> List.exists (fun v -> compare_values actual v = 0) values
       | None -> false)

  | NotIn (field, values) ->
      (match get_field_value event field with
       | Some actual -> not (List.exists (fun v -> compare_values actual v = 0) values)
       | None -> true)

  | StartsWith (field, prefix) ->
      (match get_field_value event field with
       | Some (StringVal s) ->
           String.length s >= String.length prefix &&
           String.sub s 0 (String.length prefix) = prefix
       | _ -> false)

  | Contains (field, substring) ->
      (match get_field_value event field with
       | Some (StringVal s) ->
           (try let _ = Str.search_forward (Str.regexp_string substring) s 0 in true
            with Not_found -> false)
       | _ -> false)

  | And filters ->
      List.for_all (evaluate_filter event) filters

  | Or filters ->
      List.exists (evaluate_filter event) filters

  | Not f ->
      not (evaluate_filter event f)

(* ============================================
   Receiver Types
   ============================================ *)

type id_strategy =
  | FromEventField of string         (* Extract ID from event field *)
  | FromCorrelationId                (* Use correlation ID *)
  | Generated                        (* Generate new ID *)
  | Constant of string               (* Fixed ID *)

type receiver =
  | SpawnActor of { actor_type: string; id_from: id_strategy }
  | SendToActor of { actor_type: string; actor_id: string }
  | SpawnWorkflow of { workflow_type: string; id_from: id_strategy }
  | SignalWorkflow of { workflow_type: string; id_from: id_strategy; signal: string }
  | Callback of { handler_name: string }

(* ============================================
   Subscription Types
   ============================================ *)

type start_position =
  | Beginning                        (* From first event *)
  | End                              (* From now on *)
  | AtTimestamp of float             (* From specific time *)
  | AtSequence of int64              (* From specific sequence *)

type subscription_config = {
  name: string;                      (* Unique subscription name *)
  topic_pattern: string;             (* Topic or pattern to subscribe to *)
  filter: event_filter;              (* Content filter *)
  receiver: receiver;                (* What to do with matched events *)
  start_position: start_position;
  batch_size: int;                   (* Max events per delivery *)
  batch_timeout_ms: int;             (* Max wait time for batch *)
  max_in_flight: int;                (* Max unacked events *)
  ack_timeout_ms: int;               (* Time to ack before redelivery *)
  max_retries: int;                  (* Max delivery attempts *)
  owner_context: string option;      (* Which BC owns this subscription *)
}

type subscription_state =
  | Active
  | Paused
  | Failed of string

type pending_event = {
  event: cloud_event;
  delivered_at: float;
  delivery_count: int;
}

type subscription_info = {
  config: subscription_config;
  state: subscription_state;
  created_at: float;
  last_event_at: float option;
  last_acked_sequence: int64;
  pending: pending_event list;       (* Events awaiting ack *)
  stats: subscription_stats;
}

and subscription_stats = {
  mutable events_delivered: int64;
  mutable events_acked: int64;
  mutable events_nacked: int64;
  mutable events_expired: int64;
  mutable last_delivery_latency_ms: int;
}

(* ============================================
   Subscription Registry
   ============================================ *)

module SubscriptionRegistry = struct
  type t = {
    subscriptions: (string, subscription_info) Hashtbl.t;
    lock: Mutex.t;
  }

  let create () = {
    subscriptions = Hashtbl.create 64;
    lock = Mutex.create ();
  }

  let with_lock t f =
    Mutex.lock t.lock;
    match f () with
    | result -> Mutex.unlock t.lock; result
    | exception e -> Mutex.unlock t.lock; raise e

  let create_subscription t config =
    with_lock t (fun () ->
      if Hashtbl.mem t.subscriptions config.name then
        Error (Printf.sprintf "Subscription '%s' already exists" config.name)
      else begin
        let info = {
          config;
          state = Active;
          created_at = Unix.gettimeofday ();
          last_event_at = None;
          last_acked_sequence = 0L;
          pending = [];
          stats = {
            events_delivered = 0L;
            events_acked = 0L;
            events_nacked = 0L;
            events_expired = 0L;
            last_delivery_latency_ms = 0;
          };
        } in
        Hashtbl.add t.subscriptions config.name info;
        Ok info
      end
    )

  let get t name =
    with_lock t (fun () ->
      Hashtbl.find_opt t.subscriptions name
    )

  let list t =
    with_lock t (fun () ->
      Hashtbl.fold (fun _ info acc -> info :: acc) t.subscriptions []
    )

  let list_for_topic t topic_name =
    with_lock t (fun () ->
      Hashtbl.fold (fun _ info acc ->
        let pattern = Topics.parse_pattern info.config.topic_pattern in
        if Topics.pattern_matches pattern topic_name then
          info :: acc
        else
          acc
      ) t.subscriptions []
    )

  let pause t name =
    with_lock t (fun () ->
      match Hashtbl.find_opt t.subscriptions name with
      | Some info ->
          let updated = { info with state = Paused } in
          Hashtbl.replace t.subscriptions name updated;
          Ok updated
      | None ->
          Error (Printf.sprintf "Subscription '%s' not found" name)
    )

  let resume t name =
    with_lock t (fun () ->
      match Hashtbl.find_opt t.subscriptions name with
      | Some info ->
          let updated = { info with state = Active } in
          Hashtbl.replace t.subscriptions name updated;
          Ok updated
      | None ->
          Error (Printf.sprintf "Subscription '%s' not found" name)
    )

  let delete t name =
    with_lock t (fun () ->
      if Hashtbl.mem t.subscriptions name then begin
        Hashtbl.remove t.subscriptions name;
        true
      end else
        false
    )

  let update_acked t name sequence =
    with_lock t (fun () ->
      match Hashtbl.find_opt t.subscriptions name with
      | Some info ->
          info.stats.events_acked <- Int64.add info.stats.events_acked 1L;
          let updated = {
            info with
            last_acked_sequence = max info.last_acked_sequence sequence;
            pending = List.filter (fun p -> p.event.id <> "") info.pending;
          } in
          Hashtbl.replace t.subscriptions name updated
      | None -> ()
    )

  let add_pending t name event =
    with_lock t (fun () ->
      match Hashtbl.find_opt t.subscriptions name with
      | Some info ->
          info.stats.events_delivered <- Int64.add info.stats.events_delivered 1L;
          let pending_event = {
            event;
            delivered_at = Unix.gettimeofday ();
            delivery_count = 1;
          } in
          let updated = {
            info with
            pending = pending_event :: info.pending;
            last_event_at = Some (Unix.gettimeofday ());
          } in
          Hashtbl.replace t.subscriptions name updated
      | None -> ()
    )
end

(* ============================================
   Default Configuration
   ============================================ *)

let default_config ~name ~topic_pattern ~receiver = {
  name;
  topic_pattern;
  filter = MatchAll;
  receiver;
  start_position = End;
  batch_size = 100;
  batch_timeout_ms = 1000;
  max_in_flight = 1000;
  ack_timeout_ms = 30000;
  max_retries = 3;
  owner_context = None;
}

let with_filter config filter =
  { config with filter }

let with_start_position config start_position =
  { config with start_position }

let with_batch_size config batch_size =
  { config with batch_size = max 1 batch_size }

let with_owner config owner_context =
  { config with owner_context = Some owner_context }
