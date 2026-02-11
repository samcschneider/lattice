(** Subscription Registry - Durable subscription management for event subsystem

    Manages durable subscriptions with position tracking, delivery modes,
    and optional content filters. Subscriptions are persisted to PostgreSQL
    in the context schema.
*)

module EE = Event_envelope

(* ============================================
   Types
   ============================================ *)

(** Delivery mode for event processing *)
type delivery_mode =
  | AtLeastOnce    (* Ack after processing, may redeliver on failure *)
  | AtMostOnce     (* Ack before processing, never redelivers *)

(** Convert delivery mode to string for storage *)
let delivery_mode_to_string = function
  | AtLeastOnce -> "at_least_once"
  | AtMostOnce -> "at_most_once"

(** Parse delivery mode from string *)
let delivery_mode_of_string = function
  | "at_least_once" -> AtLeastOnce
  | "at_most_once" -> AtMostOnce
  | _ -> AtLeastOnce  (* Default *)

(** Subscription definition *)
type subscription = {
  id: string;                      (* Unique subscription identifier *)
  topic: EE.topic;                 (* Topic being subscribed to *)
  subscriber: string;              (* Subscriber identifier (e.g., projection name) *)
  position: int64;                 (* Last acknowledged position (0 = start) *)
  delivery_mode: delivery_mode;    (* Delivery guarantees *)
  filter: string option;           (* Optional JSONPath filter expression *)
  created_at: string;              (* Creation timestamp *)
  paused: bool;                    (* Whether subscription is paused *)
}

(** Create a new subscription record *)
let create_subscription
    ~topic
    ~subscriber
    ?(delivery_mode=AtLeastOnce)
    ?filter
    ()
  =
  let id = Printf.sprintf "%s.%s.%s" topic.EE.context topic.EE.name subscriber in
  {
    id;
    topic;
    subscriber;
    position = 0L;
    delivery_mode;
    filter;
    created_at = "";  (* Will be set by DB *)
    paused = false;
  }

(* ============================================
   Table Schema Management
   ============================================ *)

(** Ensure the subscriptions table exists in a context schema *)
let ensure_subscriptions_table conn ~context_name =
  Pg_target.ensure_context_schema conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._subscriptions (
      id TEXT PRIMARY KEY,
      topic TEXT NOT NULL,
      subscriber TEXT NOT NULL,
      position BIGINT NOT NULL DEFAULT 0,
      delivery_mode TEXT NOT NULL DEFAULT 'at_least_once',
      filter TEXT,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      paused BOOLEAN DEFAULT FALSE,
      UNIQUE(topic, subscriber)
    )
  |} schema in
  Pg_target.execute conn sql [];
  (* Create index on topic for listing *)
  let idx_sql = Printf.sprintf {|
    CREATE INDEX IF NOT EXISTS %s_subscriptions_topic_idx
    ON %s._subscriptions (topic)
  |} context_name schema in
  Pg_target.execute conn idx_sql []

(** Drop subscriptions table (for testing) *)
let drop_subscriptions_table conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "DROP TABLE IF EXISTS %s._subscriptions CASCADE" schema in
  Pg_target.execute conn sql []

(* ============================================
   Subscription CRUD Operations
   ============================================ *)

(** Parse a subscription from a query row *)
let parse_subscription_row row =
  match row with
  | [id_val; topic_val; subscriber_val; pos_val; mode_val; filter_val; created_val; paused_val] ->
      let id = Pg_target.Value.to_string id_val |> Option.value ~default:"" in
      let topic_str = Pg_target.Value.to_string topic_val |> Option.value ~default:"" in
      let subscriber = Pg_target.Value.to_string subscriber_val |> Option.value ~default:"" in
      let position = Pg_target.Value.to_int64 pos_val |> Option.value ~default:0L in
      let mode_str = Pg_target.Value.to_string mode_val |> Option.value ~default:"at_least_once" in
      let filter = Pg_target.Value.to_string filter_val in
      let created_at = Pg_target.Value.to_string created_val |> Option.value ~default:"" in
      let paused = Pg_target.Value.to_bool paused_val |> Option.value ~default:false in
      (* Parse topic from "context.name" format *)
      let topic = EE.topic_of_string topic_str in
      Some {
        id;
        topic;
        subscriber;
        position;
        delivery_mode = delivery_mode_of_string mode_str;
        filter;
        created_at;
        paused;
      }
  | _ -> None

(** Create a new subscription.
    Returns the created subscription or None if it already exists. *)
let create conn ~subscription =
  ensure_subscriptions_table conn ~context_name:subscription.topic.EE.context;
  let schema = Pg_target.escape_identifier subscription.topic.EE.context in
  let topic_str = EE.topic_to_string subscription.topic in
  let filter_param = match subscription.filter with
    | Some f -> Pg_target.Value.of_string f
    | None -> Pg_target.Value.null
  in
  let sql = Printf.sprintf {|
    INSERT INTO %s._subscriptions (id, topic, subscriber, position, delivery_mode, filter, paused)
    VALUES ($1, $2, $3, $4, $5, $6, $7)
    ON CONFLICT (id) DO NOTHING
    RETURNING id, topic, subscriber, position, delivery_mode, filter, created_at::text, paused
  |} schema in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_string subscription.id;
    Pg_target.Value.of_string topic_str;
    Pg_target.Value.of_string subscription.subscriber;
    Pg_target.Value.of_int64 subscription.position;
    Pg_target.Value.of_string (delivery_mode_to_string subscription.delivery_mode);
    filter_param;
    Pg_target.Value.of_bool subscription.paused;
  ] in
  match rows with
  | [row] -> parse_subscription_row row
  | _ -> None

(** Get a subscription by ID *)
let get conn ~context_name ~id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT id, topic, subscriber, position, delivery_mode, filter, created_at::text, paused
    FROM %s._subscriptions
    WHERE id = $1
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string id] in
    match rows with
    | [row] -> parse_subscription_row row
    | _ -> None
  with _ -> None

(** Get a subscription by topic and subscriber *)
let get_by_subscriber conn ~topic ~subscriber =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let topic_str = EE.topic_to_string topic in
  let sql = Printf.sprintf {|
    SELECT id, topic, subscriber, position, delivery_mode, filter, created_at::text, paused
    FROM %s._subscriptions
    WHERE topic = $1 AND subscriber = $2
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string topic_str;
      Pg_target.Value.of_string subscriber;
    ] in
    match rows with
    | [row] -> parse_subscription_row row
    | _ -> None
  with _ -> None

(** Update the position of a subscription (acknowledge up to position) *)
let update_position conn ~context_name ~id ~position =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    UPDATE %s._subscriptions
    SET position = $1
    WHERE id = $2
    RETURNING id
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_int64 position;
      Pg_target.Value.of_string id;
    ] in
    List.length rows > 0
  with _ -> false

(** Update position within a transaction *)
let update_position_in_txn txn ~context_name ~id ~position =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    UPDATE %s._subscriptions
    SET position = $1
    WHERE id = $2
  |} schema in
  Pg_target.execute_in_txn txn sql [
    Pg_target.Value.of_int64 position;
    Pg_target.Value.of_string id;
  ]

(** List all subscriptions for a topic *)
let list_by_topic conn ~topic =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let topic_str = EE.topic_to_string topic in
  let sql = Printf.sprintf {|
    SELECT id, topic, subscriber, position, delivery_mode, filter, created_at::text, paused
    FROM %s._subscriptions
    WHERE topic = $1
    ORDER BY subscriber
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string topic_str] in
    List.filter_map parse_subscription_row rows
  with _ -> []

(** List all subscriptions in a context *)
let list_in_context conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT id, topic, subscriber, position, delivery_mode, filter, created_at::text, paused
    FROM %s._subscriptions
    ORDER BY topic, subscriber
  |} schema in
  try
    let rows = Pg_target.query conn sql [] in
    List.filter_map parse_subscription_row rows
  with _ -> []

(** List active (non-paused) subscriptions for a topic *)
let list_active conn ~topic =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let topic_str = EE.topic_to_string topic in
  let sql = Printf.sprintf {|
    SELECT id, topic, subscriber, position, delivery_mode, filter, created_at::text, paused
    FROM %s._subscriptions
    WHERE topic = $1 AND paused = FALSE
    ORDER BY subscriber
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string topic_str] in
    List.filter_map parse_subscription_row rows
  with _ -> []

(** Delete a subscription *)
let delete conn ~context_name ~id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "DELETE FROM %s._subscriptions WHERE id = $1 RETURNING id" schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string id] in
    List.length rows > 0
  with _ -> false

(** Pause a subscription *)
let pause conn ~context_name ~id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    UPDATE %s._subscriptions
    SET paused = TRUE
    WHERE id = $1
    RETURNING id
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string id] in
    List.length rows > 0
  with _ -> false

(** Resume a subscription *)
let resume conn ~context_name ~id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    UPDATE %s._subscriptions
    SET paused = FALSE
    WHERE id = $1
    RETURNING id
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string id] in
    List.length rows > 0
  with _ -> false

(* ============================================
   Subscription Statistics
   ============================================ *)

(** Get subscription lag (difference between current topic position and subscription position) *)
let get_lag conn ~subscription =
  let module ES = Context_event_bus_store in
  let current_pos = ES.current_position conn ~topic:subscription.topic in
  Int64.sub current_pos subscription.position

(** Subscription stats *)
type subscription_stats = {
  subscription_id: string;
  topic: string;
  subscriber: string;
  current_position: int64;
  topic_position: int64;
  lag: int64;
  paused: bool;
}

(** Get stats for a subscription *)
let get_stats conn ~context_name ~id =
  match get conn ~context_name ~id with
  | Some sub ->
      let module ES = Context_event_bus_store in
      let topic_pos = ES.current_position conn ~topic:sub.topic in
      let lag = Int64.sub topic_pos sub.position in
      Some {
        subscription_id = sub.id;
        topic = EE.topic_to_string sub.topic;
        subscriber = sub.subscriber;
        current_position = sub.position;
        topic_position = topic_pos;
        lag;
        paused = sub.paused;
      }
  | None -> None

(* ============================================
   Utility Functions
   ============================================ *)

(** Check if subscription exists *)
let exists conn ~context_name ~id =
  Option.is_some (get conn ~context_name ~id)

(** Update subscription filter *)
let update_filter conn ~context_name ~id ~filter =
  let schema = Pg_target.escape_identifier context_name in
  let filter_param = match filter with
    | Some f -> Pg_target.Value.of_string f
    | None -> Pg_target.Value.null
  in
  let sql = Printf.sprintf {|
    UPDATE %s._subscriptions
    SET filter = $1
    WHERE id = $2
    RETURNING id
  |} schema in
  try
    let rows = Pg_target.query conn sql [filter_param; Pg_target.Value.of_string id] in
    List.length rows > 0
  with _ -> false

(** Reset subscription position to beginning (for replay) *)
let reset_position conn ~context_name ~id =
  update_position conn ~context_name ~id ~position:0L

(** Count subscriptions in a context *)
let count_in_context conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "SELECT COUNT(*) FROM %s._subscriptions" schema in
  try
    let rows = Pg_target.query conn sql [] in
    match rows with
    | [[cnt_val]] -> Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L |> Int64.to_int
    | _ -> 0
  with _ -> 0
