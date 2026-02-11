(** Event Bus - Core pub/sub event routing

    The event bus routes published events to matching subscriptions.
    It supports:
    - Topic-based routing with pattern matching
    - Content-based filtering
    - Durable subscriptions with at-least-once delivery
    - Dead letter queues for failed deliveries
*)

(* Re-export sub-modules for external access *)
module Cloud_events = Cloud_events
module Topics = Topics
module Subscriptions = Subscriptions

open Cloud_events
open Subscriptions

(* ============================================
   Event Bus Types
   ============================================ *)

type delivery_result =
  | Delivered
  | Filtered                         (* Event didn't match filter *)
  | Paused                           (* Subscription is paused *)
  | Failed of string                 (* Delivery failed *)

type publish_result = {
  event_id: string;
  topic: string;
  sequence: int64;
  deliveries: (string * delivery_result) list;  (* subscription -> result *)
}

type ack_result =
  | Acked
  | AckNotFound
  | AlreadyAcked

type nack_result =
  | Requeued of { retry_at: float }
  | MovedToDLQ of { reason: string }
  | NackNotFound

(* ============================================
   Event Storage
   ============================================ *)

module EventLog = struct
  (* Simple append-only event log per topic *)
  type t = {
    events: (string, (int64 * cloud_event) list) Hashtbl.t;  (* topic -> events *)
    sequences: (string, int64) Hashtbl.t;                    (* topic -> sequence *)
    lock: Mutex.t;
  }

  let create () = {
    events = Hashtbl.create 64;
    sequences = Hashtbl.create 64;
    lock = Mutex.create ();
  }

  let with_lock t f =
    Mutex.lock t.lock;
    match f () with
    | result -> Mutex.unlock t.lock; result
    | exception e -> Mutex.unlock t.lock; raise e

  let append t ~topic ~event =
    with_lock t (fun () ->
      let seq = match Hashtbl.find_opt t.sequences topic with
        | Some s -> Int64.add s 1L
        | None -> 1L
      in
      Hashtbl.replace t.sequences topic seq;
      let existing = Hashtbl.find_opt t.events topic |> Option.value ~default:[] in
      Hashtbl.replace t.events topic ((seq, event) :: existing);
      seq
    )

  let read_from t ~topic ~from_sequence ~limit =
    with_lock t (fun () ->
      match Hashtbl.find_opt t.events topic with
      | None -> []
      | Some events ->
          events
          |> List.rev
          |> List.filter (fun (seq, _) -> seq >= from_sequence)
          |> (fun lst ->
               let rec take n acc = function
                 | [] -> List.rev acc
                 | _ when n <= 0 -> List.rev acc
                 | x :: xs -> take (n - 1) (x :: acc) xs
               in
               take limit [] lst)
    )

  let get_sequence t ~topic =
    with_lock t (fun () ->
      Hashtbl.find_opt t.sequences topic |> Option.value ~default:0L
    )
end

(* ============================================
   Dead Letter Queue
   ============================================ *)

module DLQ = struct
  type dlq_entry = {
    event: cloud_event;
    subscription: string;
    failed_at: float;
    reason: string;
    delivery_attempts: int;
  }

  type t = {
    entries: dlq_entry list ref;
    lock: Mutex.t;
  }

  let create () = {
    entries = ref [];
    lock = Mutex.create ();
  }

  let with_lock t f =
    Mutex.lock t.lock;
    match f () with
    | result -> Mutex.unlock t.lock; result
    | exception e -> Mutex.unlock t.lock; raise e

  let add t ~event ~subscription ~reason ~delivery_attempts =
    with_lock t (fun () ->
      let entry = {
        event;
        subscription;
        failed_at = Unix.gettimeofday ();
        reason;
        delivery_attempts;
      } in
      t.entries := entry :: !(t.entries)
    )

  let list t ?subscription () =
    with_lock t (fun () ->
      match subscription with
      | None -> !(t.entries)
      | Some name ->
          List.filter (fun e -> e.subscription = name) !(t.entries)
    )

  let retry t ~event_id =
    with_lock t (fun () ->
      match List.partition (fun e -> e.event.id = event_id) !(t.entries) with
      | [entry], rest ->
          t.entries := rest;
          Some entry.event
      | _ -> None
    )

  let delete t ~event_id =
    with_lock t (fun () ->
      let before = List.length !(t.entries) in
      t.entries := List.filter (fun e -> e.event.id <> event_id) !(t.entries);
      List.length !(t.entries) < before
    )
end

(* ============================================
   Event Bus
   ============================================ *)

type delivery_handler = subscription_info -> cloud_event -> delivery_result

type t = {
  topics: Topics.TopicRegistry.t;
  subscriptions: SubscriptionRegistry.t;
  event_log: EventLog.t;
  dlq: DLQ.t;
  delivery_handler: delivery_handler option ref;
  lock: Mutex.t;
}

let create () = {
  topics = Topics.TopicRegistry.create ();
  subscriptions = SubscriptionRegistry.create ();
  event_log = EventLog.create ();
  dlq = DLQ.create ();
  delivery_handler = ref None;
  lock = Mutex.create ();
}

(* Set custom delivery handler *)
let set_delivery_handler t handler =
  t.delivery_handler := Some handler

(* Default delivery handler - just logs *)
let default_delivery_handler _info _event =
  Delivered

(* ============================================
   Topic Operations
   ============================================ *)

let register_topic t config =
  Topics.TopicRegistry.register t.topics config

let get_topic t name =
  Topics.TopicRegistry.get t.topics name

let list_topics t =
  Topics.TopicRegistry.list t.topics

(* ============================================
   Subscription Operations
   ============================================ *)

let subscribe t config =
  (* Validate topic exists or is a wildcard *)
  let pattern = Topics.parse_pattern config.topic_pattern in
  match pattern with
  | Topics.Exact name when not (Topics.TopicRegistry.exists t.topics name) ->
      Error (Printf.sprintf "Topic '%s' does not exist" name)
  | _ ->
      SubscriptionRegistry.create_subscription t.subscriptions config

let unsubscribe t name =
  SubscriptionRegistry.delete t.subscriptions name

let get_subscription t name =
  SubscriptionRegistry.get t.subscriptions name

let list_subscriptions t =
  SubscriptionRegistry.list t.subscriptions

let pause_subscription t name =
  SubscriptionRegistry.pause t.subscriptions name

let resume_subscription t name =
  SubscriptionRegistry.resume t.subscriptions name

(* ============================================
   Publishing
   ============================================ *)

let publish t ~topic ~event =
  (* Validate topic exists *)
  if not (Topics.TopicRegistry.exists t.topics topic) then
    Error (Printf.sprintf "Topic '%s' does not exist" topic)
  else begin
    (* Append to event log *)
    let sequence = EventLog.append t.event_log ~topic ~event in

    (* Update topic stats *)
    let _ = Topics.TopicRegistry.update_stats t.topics topic
      ~event_count:sequence
      ~last_event_at:(Unix.gettimeofday ()) in

    (* Find matching subscriptions *)
    let matching_subs = SubscriptionRegistry.list_for_topic t.subscriptions topic in

    (* Deliver to each subscription *)
    let deliveries = List.map (fun sub ->
      let result =
        match sub.state with
        | Paused -> Paused
        | Failed reason -> Failed reason
        | Active ->
            (* Apply content filter *)
            if evaluate_filter event sub.config.filter then begin
              (* Track pending *)
              SubscriptionRegistry.add_pending t.subscriptions sub.config.name event;
              (* Deliver *)
              let handler = match !(t.delivery_handler) with
                | Some h -> h
                | None ->
                    Printf.eprintf "[event-bus] WARNING: No delivery handler set, using default (no-op)\n%!";
                    default_delivery_handler
              in
              handler sub event
            end else
              Filtered
      in
      (sub.config.name, result)
    ) matching_subs in

    Ok {
      event_id = event.id;
      topic;
      sequence;
      deliveries;
    }
  end

(* Convenience: publish with auto-created CloudEvent *)
let publish_event t ~topic ~source ~type_ ~data =
  let event = Cloud_events.create ~source ~type_ ~data () in
  publish t ~topic ~event

(* ============================================
   Acknowledgment
   ============================================ *)

let ack t ~subscription ~event_id =
  match SubscriptionRegistry.get t.subscriptions subscription with
  | None -> AckNotFound
  | Some info ->
      let found = List.exists (fun p -> p.event.id = event_id) info.pending in
      if found then begin
        (* For now, just update stats - real impl would track per-event *)
        SubscriptionRegistry.update_acked t.subscriptions subscription 0L;
        Acked
      end else
        AlreadyAcked

let nack t ~subscription ~event_id ~delay_ms =
  match SubscriptionRegistry.get t.subscriptions subscription with
  | None -> NackNotFound
  | Some info ->
      let found = List.find_opt (fun p -> p.event.id = event_id) info.pending in
      match found with
      | None -> NackNotFound
      | Some pending ->
          if pending.delivery_count >= info.config.max_retries then begin
            (* Move to DLQ *)
            DLQ.add t.dlq
              ~event:pending.event
              ~subscription
              ~reason:"Max retries exceeded"
              ~delivery_attempts:pending.delivery_count;
            info.stats.events_expired <- Int64.add info.stats.events_expired 1L;
            MovedToDLQ { reason = "Max retries exceeded" }
          end else begin
            (* Requeue with delay *)
            info.stats.events_nacked <- Int64.add info.stats.events_nacked 1L;
            let retry_at = Unix.gettimeofday () +. (float_of_int delay_ms /. 1000.0) in
            Requeued { retry_at }
          end

(* ============================================
   Event Replay
   ============================================ *)

let replay_events t ~topic ~from_sequence ~limit ~handler =
  let events = EventLog.read_from t.event_log ~topic ~from_sequence ~limit in
  List.iter (fun (seq, event) ->
    handler seq event
  ) events;
  List.length events

(* ============================================
   DLQ Operations
   ============================================ *)

let list_dlq t ?subscription () =
  DLQ.list t.dlq ?subscription ()

let retry_dlq_event t ~event_id =
  DLQ.retry t.dlq ~event_id

let delete_dlq_event t ~event_id =
  DLQ.delete t.dlq ~event_id

(* ============================================
   Statistics
   ============================================ *)

type bus_stats = {
  topic_count: int;
  subscription_count: int;
  active_subscriptions: int;
  paused_subscriptions: int;
  dlq_size: int;
  total_events_published: int64;
}

let stats t =
  let topics = list_topics t in
  let subs = list_subscriptions t in
  let dlq_entries = list_dlq t () in
  {
    topic_count = List.length topics;
    subscription_count = List.length subs;
    active_subscriptions = List.length (List.filter (fun s -> s.state = Active) subs);
    paused_subscriptions = List.length (List.filter (fun s -> s.state = Paused) subs);
    dlq_size = List.length dlq_entries;
    total_events_published =
      List.fold_left (fun acc (ti : Topics.topic_info) ->
        Int64.add acc ti.event_count) 0L topics;
  }

(* ============================================
   Global Instance
   ============================================ *)

(* Module-level event bus instance for runtime *)
let global_bus : t option ref = ref None

let init_global () =
  global_bus := Some (create ())

let get_global () =
  match !global_bus with
  | Some bus -> bus
  | None ->
      let bus = create () in
      global_bus := Some bus;
      bus

let shutdown_global () =
  global_bus := None

(* ============================================
   Topic Registration Helpers
   ============================================ *)

let register_topic_simple ~name ?schema_type ?schema_version ?owner () =
  let bus = get_global () in
  let config = Topics.default_config name in
  let config = match schema_type with
    | Some st ->
        let sv = Option.value schema_version ~default:"1.0.0" in
        Topics.with_schema config ~schema_type:st ~schema_version:sv
    | None -> config
  in
  let config = match owner with
    | Some o -> Topics.with_owner config o
    | None -> config
  in
  register_topic bus config

(* ============================================
   Topic Ensure Helper
   ============================================ *)

(** Ensure a topic exists, creating it if it doesn't *)
let ensure_topic ~name ?owner () =
  let bus = get_global () in
  if not (Topics.TopicRegistry.exists bus.topics name) then begin
    let config = Topics.default_config name in
    let config = match owner with
      | Some o -> Topics.with_owner config o
      | None -> config
    in
    let _ = register_topic bus config in
    Printf.printf "[event-bus] Auto-registered topic: %s\n%!" name
  end

(* ============================================
   Actor Publish Helper
   ============================================ *)

(* Publish an event from actor *)
let publish_from_actor ~actor_type ~actor_id ~topic ~event_type ~payload =
  (* Ensure the topic exists before publishing *)
  ensure_topic ~name:topic ~owner:actor_type ();
  let bus = get_global () in
  let data = Bytes.of_string payload in
  let event = Cloud_events.from_actor_publish
    ~actor_type
    ~actor_id
    ~event_type
    ~schema_version:"1.0.0"
    ~sequence:0L  (* Would come from actor state *)
    ~data
    ()
  in
  publish bus ~topic ~event

(* ============================================
   Event Delivery Execution
   ============================================ *)

(** Try to extract a string value from a JSON field, handling wrapped constructors
    like {"_type":"OrderId","value":"order-123"} in addition to plain strings. *)
let json_field_to_string = function
  | `String s -> Some s
  | `Int i -> Some (string_of_int i)
  | `Assoc fields ->
      (* Try "value" field (common in Latis constructor wrappers) *)
      (match List.assoc_opt "value" fields with
       | Some (`String s) -> Some s
       | _ ->
           (* Try "_0" field (positional) *)
           match List.assoc_opt "_0" fields with
           | Some (`String s) -> Some s
           | _ -> None)
  | _ -> None

(** Convert camelCase to kebab-case: "orderId" -> "order-id" *)
let camel_to_kebab s =
  let buf = Buffer.create (String.length s + 4) in
  String.iteri (fun i c ->
    if c >= 'A' && c <= 'Z' then begin
      if i > 0 then Buffer.add_char buf '-';
      Buffer.add_char buf (Char.lowercase_ascii c)
    end else
      Buffer.add_char buf c
  ) s;
  Buffer.contents buf

let extract_id event (strategy : Subscriptions.id_strategy) =
  match strategy with
  | Subscriptions.FromEventField field ->
      (* Extract field from event data, trying both camelCase and kebab-case *)
      (try
        let json = Yojson.Basic.from_string (Bytes.to_string event.Cloud_events.data) in
        let kebab_field = camel_to_kebab field in
        let result = match json_field_to_string (Yojson.Basic.Util.member field json) with
          | Some _ as r -> r
          | None ->
              (* Try kebab-case variant *)
              if kebab_field <> field then
                json_field_to_string (Yojson.Basic.Util.member kebab_field json)
              else None
        in
        result
      with _ -> None)
  | Subscriptions.FromCorrelationId ->
      Cloud_events.get_extension event "correlationid"
  | Subscriptions.Generated ->
      Some (Printf.sprintf "gen-%s-%d" event.Cloud_events.type_ (Random.int 1000000))
  | Subscriptions.Constant id ->
      Some id

(** Delivery action result for tracking *)
type delivery_action = {
  subscription_name: string;
  action_type: string;
  entity_type: string;
  entity_id: string option;
  signal: string option;
  event_type: string;
  timestamp: float;
}

(** Global delivery log for debugging/testing *)
let delivery_log : delivery_action list ref = ref []

let clear_delivery_log () = delivery_log := []

let get_delivery_log () = List.rev !delivery_log

(** Workflow spawn callback - can be overridden by runtime *)
let workflow_spawn_handler : (string -> string -> string -> unit) ref =
  ref (fun workflow_type workflow_id _event_data ->
    Printf.eprintf "[EventDelivery] Would spawn workflow %s with id %s\n%!"
      workflow_type workflow_id)

(** Workflow signal callback - can be overridden by runtime *)
let workflow_signal_handler : (string -> string -> string -> string -> unit) ref =
  ref (fun workflow_type workflow_id signal _event_data ->
    Printf.eprintf "[EventDelivery] Would signal workflow %s/%s with %s\n%!"
      workflow_type workflow_id signal)

(** Actor spawn callback - can be overridden by runtime *)
let actor_spawn_handler : (string -> string -> string -> unit) ref =
  ref (fun actor_type actor_id _event_data ->
    Printf.eprintf "[EventDelivery] Would spawn actor %s with id %s\n%!"
      actor_type actor_id)

(** Actor send callback - can be overridden by runtime *)
let actor_send_handler : (string -> string -> string -> unit) ref =
  ref (fun actor_type actor_id _event_data ->
    Printf.eprintf "[EventDelivery] Would send to actor %s/%s\n%!"
      actor_type actor_id)

(** Register workflow runtime handlers *)
let register_workflow_handlers ~spawn ~signal =
  workflow_spawn_handler := spawn;
  workflow_signal_handler := signal

(** Register actor runtime handlers *)
let register_actor_handlers ~spawn ~send =
  actor_spawn_handler := spawn;
  actor_send_handler := send

(** Execute the delivery action based on receiver type *)
let execute_delivery (sub_info : Subscriptions.subscription_info) (event : Cloud_events.cloud_event) =
  let event_data = Bytes.to_string event.Cloud_events.data in
  let receiver = sub_info.config.receiver in
  let receiver_type = match receiver with
    | Subscriptions.SpawnWorkflow _ -> "SpawnWorkflow"
    | Subscriptions.SpawnActor _ -> "SpawnActor"
    | Subscriptions.SignalWorkflow _ -> "SignalWorkflow"
    | Subscriptions.SendToActor _ -> "SendToActor"
    | Subscriptions.Callback _ -> "Callback"
  in
  Printf.printf "[event-delivery] execute_delivery: sub=%s receiver=%s event_type=%s\n%!"
    sub_info.config.name receiver_type event.type_;
  let action = match receiver with
    | Subscriptions.SpawnWorkflow { workflow_type; id_from } ->
        let id = extract_id event id_from in
        let id_field = match id_from with
          | Subscriptions.FromEventField f -> f
          | _ -> "?"
        in
        Printf.printf "[event-delivery] SpawnWorkflow: type=%s id_field=%s id=%s data=%s\n%!"
          workflow_type id_field
          (match id with Some s -> s | None -> "NONE")
          (String.sub event_data 0 (min 200 (String.length event_data)));
        (match id with
         | Some entity_id ->
             (* Generate descriptive workflow ID: "{context_name}-{entity_id}" *)
             let context_name = match String.split_on_char '.' workflow_type with
               | [ctx; _] -> ctx
               | _ -> "wf"
             in
             let workflow_id = Printf.sprintf "%s-%s" context_name entity_id in
             Printf.printf "[event-delivery] Spawning %s/%s from %s (event_type=%s)\n%!"
               workflow_type workflow_id sub_info.config.name event.type_;
             (try
               !workflow_spawn_handler workflow_type workflow_id event_data
             with exn ->
               Printf.eprintf "[event-delivery] Exception in spawn handler: %s\n%!"
                 (Printexc.to_string exn));
             { subscription_name = sub_info.config.name;
               action_type = "spawn_workflow";
               entity_type = workflow_type;
               entity_id = Some workflow_id;
               signal = None;
               event_type = event.type_;
               timestamp = Unix.gettimeofday () }
         | None ->
             { subscription_name = sub_info.config.name;
               action_type = "spawn_workflow_failed";
               entity_type = workflow_type;
               entity_id = None;
               signal = None;
               event_type = event.type_;
               timestamp = Unix.gettimeofday () })

    | Subscriptions.SignalWorkflow { workflow_type; id_from; signal } ->
        let id = extract_id event id_from in
        (match id with
         | Some workflow_id ->
             !workflow_signal_handler workflow_type workflow_id signal event_data;
             { subscription_name = sub_info.config.name;
               action_type = "signal_workflow";
               entity_type = workflow_type;
               entity_id = Some workflow_id;
               signal = Some signal;
               event_type = event.type_;
               timestamp = Unix.gettimeofday () }
         | None ->
             { subscription_name = sub_info.config.name;
               action_type = "signal_workflow_failed";
               entity_type = workflow_type;
               entity_id = None;
               signal = Some signal;
               event_type = event.type_;
               timestamp = Unix.gettimeofday () })

    | Subscriptions.SpawnActor { actor_type; id_from } ->
        let id = extract_id event id_from in
        (match id with
         | Some actor_id ->
             !actor_spawn_handler actor_type actor_id event_data;
             { subscription_name = sub_info.config.name;
               action_type = "spawn_actor";
               entity_type = actor_type;
               entity_id = Some actor_id;
               signal = None;
               event_type = event.type_;
               timestamp = Unix.gettimeofday () }
         | None ->
             { subscription_name = sub_info.config.name;
               action_type = "spawn_actor_failed";
               entity_type = actor_type;
               entity_id = None;
               signal = None;
               event_type = event.type_;
               timestamp = Unix.gettimeofday () })

    | Subscriptions.SendToActor { actor_type; actor_id } ->
        !actor_send_handler actor_type actor_id event_data;
        { subscription_name = sub_info.config.name;
          action_type = "send_to_actor";
          entity_type = actor_type;
          entity_id = Some actor_id;
          signal = None;
          event_type = event.type_;
          timestamp = Unix.gettimeofday () }

    | Subscriptions.Callback { handler_name } ->
        (* Callbacks are for custom handlers - just log for now *)
        { subscription_name = sub_info.config.name;
          action_type = "callback";
          entity_type = handler_name;
          entity_id = None;
          signal = None;
          event_type = event.type_;
          timestamp = Unix.gettimeofday () }
  in
  delivery_log := action :: !delivery_log;
  Delivered

(** Install the delivery handler on the global event bus *)
let install_delivery_handler () =
  let bus = get_global () in
  Printf.printf "[event-bus] Installing delivery handler (execute_delivery)\n%!";
  set_delivery_handler bus execute_delivery

(** Initialize event bus with delivery handler *)
let init_with_delivery () =
  let _ = get_global () in
  install_delivery_handler ()
