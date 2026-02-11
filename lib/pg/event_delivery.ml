(** Event Delivery Engine - Batch delivery with ack/nack and dead letter queue

    Provides the core delivery loop for the event subsystem, including:
    - Batch fetching of events for subscriptions
    - Acknowledgment tracking
    - Negative acknowledgment with retry scheduling
    - Dead letter queue for failed events
*)

module EE = Event_envelope
module ES = Context_event_bus_store
module SR = Subscription_registry

(* ============================================
   Types
   ============================================ *)

(** A batch of events ready for delivery *)
type delivery_batch = {
  subscription_id: string;
  events: ES.stored_event list;
  from_position: int64;
  to_position: int64;
}

(** Result of a delivery attempt *)
type delivery_result =
  | Delivered of int64           (* New position after successful delivery *)
  | PartialDelivery of int64     (* Position of last successful event *)
  | Failed of string             (* Error message *)

(** Dead letter entry *)
type dead_letter_entry = {
  id: int64;
  subscription_id: string;
  envelope: EE.event_envelope;
  original_seq: int64;
  reason: string;
  retry_count: int;
  created_at: string;
}

(** Retry scheduling info *)
type retry_info = {
  subscription_id: string;
  position: int64;
  retry_at: float;       (* Unix timestamp *)
  retry_count: int;
}

(* ============================================
   Dead Letter Queue Schema
   ============================================ *)

(** Ensure DLQ table exists in context schema *)
let ensure_dlq_table conn ~context_name =
  Pg_target.ensure_context_schema conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._dead_letters (
      id BIGSERIAL PRIMARY KEY,
      subscription_id TEXT NOT NULL,
      original_seq BIGINT NOT NULL,
      envelope JSONB NOT NULL,
      reason TEXT NOT NULL,
      retry_count INT NOT NULL DEFAULT 0,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  |} schema in
  Pg_target.execute conn sql [];
  (* Index for subscription lookup *)
  let idx_sql = Printf.sprintf {|
    CREATE INDEX IF NOT EXISTS %s_dlq_subscription_idx
    ON %s._dead_letters (subscription_id)
  |} context_name schema in
  Pg_target.execute conn idx_sql []

(** Ensure retry queue table exists *)
let ensure_retry_table conn ~context_name =
  Pg_target.ensure_context_schema conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._delivery_retries (
      id BIGSERIAL PRIMARY KEY,
      subscription_id TEXT NOT NULL,
      position BIGINT NOT NULL,
      retry_at TIMESTAMPTZ NOT NULL,
      retry_count INT NOT NULL DEFAULT 1,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      UNIQUE(subscription_id, position)
    )
  |} schema in
  Pg_target.execute conn sql [];
  (* Index for retry lookup *)
  let idx_sql = Printf.sprintf {|
    CREATE INDEX IF NOT EXISTS %s_retry_at_idx
    ON %s._delivery_retries (retry_at)
  |} context_name schema in
  Pg_target.execute conn idx_sql []

(** Drop DLQ and retry tables (for testing) *)
let drop_delivery_tables conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  Pg_target.execute conn (Printf.sprintf "DROP TABLE IF EXISTS %s._dead_letters CASCADE" schema) [];
  Pg_target.execute conn (Printf.sprintf "DROP TABLE IF EXISTS %s._delivery_retries CASCADE" schema) []

(* ============================================
   Batch Fetching
   ============================================ *)

(** Fetch the next batch of events for a subscription.
    Returns None if the subscription is at the latest position or paused. *)
let fetch_batch conn ~(subscription : SR.subscription) ~batch_size =
  if subscription.paused then None
  else begin
    let from_pos = Int64.add subscription.position 1L in
    let events = ES.read_from conn
      ~topic:subscription.topic
      ~from_pos
      ~limit:batch_size
    in
    if events = [] then None
    else begin
      let to_pos = (List.hd (List.rev events)).ES.seq in
      Some {
        subscription_id = subscription.id;
        events;
        from_position = from_pos;
        to_position = to_pos;
      }
    end
  end

(** Fetch batch by subscription ID *)
let fetch_batch_by_id conn ~context_name ~subscription_id ~batch_size =
  match SR.get conn ~context_name ~id:subscription_id with
  | Some sub -> fetch_batch conn ~subscription:sub ~batch_size
  | None -> None

(* ============================================
   Acknowledgment
   ============================================ *)

(** Acknowledge delivery up to (and including) a position.
    Updates the subscription's position in a transaction. *)
let acknowledge conn ~context_name ~subscription_id ~position =
  ensure_retry_table conn ~context_name;
  Pg_target.with_context_transaction conn ~context_name (fun txn ->
    (* Update subscription position *)
    SR.update_position_in_txn txn ~context_name ~id:subscription_id ~position;
    (* Remove any pending retries up to this position *)
    let schema = Pg_target.escape_identifier context_name in
    let sql = Printf.sprintf {|
      DELETE FROM %s._delivery_retries
      WHERE subscription_id = $1 AND position <= $2
    |} schema in
    Pg_target.execute_in_txn txn sql [
      Pg_target.Value.of_string subscription_id;
      Pg_target.Value.of_int64 position;
    ]
  )

(** Acknowledge a single event position *)
let acknowledge_single conn ~context_name ~subscription_id ~position =
  acknowledge conn ~context_name ~subscription_id ~position

(** Acknowledge all events in a batch *)
let acknowledge_batch conn ~batch =
  if batch.events = [] then ()
  else begin
    (* Extract context from subscription_id (format: context.topic.subscriber) *)
    let parts = String.split_on_char '.' batch.subscription_id in
    let context_name = List.hd parts in
    acknowledge conn ~context_name ~subscription_id:batch.subscription_id ~position:batch.to_position
  end

(* ============================================
   Negative Acknowledgment (Retry)
   ============================================ *)

(** Schedule a retry for a failed position.
    The event will be redelivered after `retry_after` seconds. *)
let nack conn ~context_name ~subscription_id ~position ~retry_after =
  ensure_retry_table conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let retry_at = Unix.gettimeofday () +. retry_after in
  (* Insert or update retry record *)
  let sql = Printf.sprintf {|
    INSERT INTO %s._delivery_retries (subscription_id, position, retry_at, retry_count)
    VALUES ($1, $2, to_timestamp($3), 1)
    ON CONFLICT (subscription_id, position) DO UPDATE
    SET retry_at = to_timestamp($3), retry_count = %s._delivery_retries.retry_count + 1
    RETURNING retry_count
  |} schema schema in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_string subscription_id;
    Pg_target.Value.of_int64 position;
    Pg_target.Value.of_float retry_at;
  ] in
  match rows with
  | [[count_val]] ->
      let retry_count = Pg_target.Value.to_int count_val |> Option.value ~default:1 in
      Some { subscription_id; position; retry_at; retry_count }
  | _ -> None

(** Get pending retries that are ready to be processed *)
let get_pending_retries conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT subscription_id, position, EXTRACT(EPOCH FROM retry_at)::float8, retry_count
    FROM %s._delivery_retries
    WHERE retry_at <= NOW()
    ORDER BY retry_at ASC
    LIMIT 100
  |} schema in
  try
    let rows = Pg_target.query conn sql [] in
    List.filter_map (fun row ->
      match row with
      | [sub_val; pos_val; at_val; count_val] ->
          let subscription_id = Pg_target.Value.to_string sub_val |> Option.value ~default:"" in
          let position = Pg_target.Value.to_int64 pos_val |> Option.value ~default:0L in
          let retry_at = Pg_target.Value.to_float at_val |> Option.value ~default:0.0 in
          let retry_count = Pg_target.Value.to_int count_val |> Option.value ~default:0 in
          Some { subscription_id; position; retry_at; retry_count }
      | _ -> None
    ) rows
  with _ -> []

(** Clear a retry record (after successful processing or DLQ) *)
let clear_retry conn ~context_name ~subscription_id ~position =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    DELETE FROM %s._delivery_retries
    WHERE subscription_id = $1 AND position = $2
  |} schema in
  Pg_target.execute conn sql [
    Pg_target.Value.of_string subscription_id;
    Pg_target.Value.of_int64 position;
  ]

(* ============================================
   Dead Letter Queue Operations
   ============================================ *)

(** Move a failed event to the dead letter queue *)
let move_to_dlq conn ~context_name ~subscription_id ~envelope ~original_seq ~reason ~retry_count =
  ensure_dlq_table conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let envelope_json = EE.to_json envelope in
  let sql = Printf.sprintf {|
    INSERT INTO %s._dead_letters (subscription_id, original_seq, envelope, reason, retry_count)
    VALUES ($1, $2, $3::jsonb, $4, $5)
    RETURNING id
  |} schema in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_string subscription_id;
    Pg_target.Value.of_int64 original_seq;
    Pg_target.Value.of_string envelope_json;
    Pg_target.Value.of_string reason;
    Pg_target.Value.of_int retry_count;
  ] in
  match rows with
  | [[id_val]] -> Pg_target.Value.to_int64 id_val
  | _ -> None

(** Parse DLQ entry from row *)
let parse_dlq_entry row =
  match row with
  | [id_val; sub_val; seq_val; env_val; reason_val; retry_val; created_val] ->
      let id = Pg_target.Value.to_int64 id_val |> Option.value ~default:0L in
      let subscription_id = Pg_target.Value.to_string sub_val |> Option.value ~default:"" in
      let original_seq = Pg_target.Value.to_int64 seq_val |> Option.value ~default:0L in
      let envelope_json = Pg_target.Value.to_string env_val |> Option.value ~default:"{}" in
      let reason = Pg_target.Value.to_string reason_val |> Option.value ~default:"" in
      let retry_count = Pg_target.Value.to_int retry_val |> Option.value ~default:0 in
      let created_at = Pg_target.Value.to_string created_val |> Option.value ~default:"" in
      let envelope = EE.of_json envelope_json in
      Some { id; subscription_id; envelope; original_seq; reason; retry_count; created_at }
  | _ -> None

(** List dead letters for a subscription *)
let list_dead_letters conn ~context_name ~subscription_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT id, subscription_id, original_seq, envelope::text, reason, retry_count, created_at::text
    FROM %s._dead_letters
    WHERE subscription_id = $1
    ORDER BY created_at DESC
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string subscription_id] in
    List.filter_map parse_dlq_entry rows
  with _ -> []

(** List all dead letters in a context *)
let list_all_dead_letters conn ~context_name ~limit =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT id, subscription_id, original_seq, envelope::text, reason, retry_count, created_at::text
    FROM %s._dead_letters
    ORDER BY created_at DESC
    LIMIT $1
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_int limit] in
    List.filter_map parse_dlq_entry rows
  with _ -> []

(** Get a specific dead letter entry *)
let get_dead_letter conn ~context_name ~id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT id, subscription_id, original_seq, envelope::text, reason, retry_count, created_at::text
    FROM %s._dead_letters
    WHERE id = $1
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_int64 id] in
    match rows with
    | [row] -> parse_dlq_entry row
    | _ -> None
  with _ -> None

(** Delete a dead letter entry (after manual resolution) *)
let delete_dead_letter conn ~context_name ~id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "DELETE FROM %s._dead_letters WHERE id = $1 RETURNING id" schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_int64 id] in
    List.length rows > 0
  with _ -> false

(** Retry a dead letter by re-publishing to the topic *)
let retry_dead_letter conn ~context_name ~id =
  match get_dead_letter conn ~context_name ~id with
  | Some entry ->
      (* Get subscription to find topic *)
      (match SR.get conn ~context_name ~id:entry.subscription_id with
       | Some sub ->
           (* Re-append the event to the topic *)
           let _ = ES.append conn ~topic:sub.topic ~envelope:entry.envelope in
           (* Delete from DLQ *)
           let _ = delete_dead_letter conn ~context_name ~id in
           true
       | None -> false)
  | None -> false

(** Count dead letters for a subscription *)
let count_dead_letters conn ~context_name ~subscription_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT COUNT(*) FROM %s._dead_letters WHERE subscription_id = $1
  |} schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string subscription_id] in
    match rows with
    | [[cnt_val]] -> Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L |> Int64.to_int
    | _ -> 0
  with _ -> 0

(** Clear all dead letters for a subscription *)
let clear_dead_letters conn ~context_name ~subscription_id =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "DELETE FROM %s._dead_letters WHERE subscription_id = $1" schema in
  Pg_target.execute conn sql [Pg_target.Value.of_string subscription_id]

(* ============================================
   Delivery Processing
   ============================================ *)

(** Process a batch of events with a handler function.
    Returns the result indicating success or failure point. *)
let process_batch conn ~(batch : delivery_batch) ~handler =
  let context_name =
    let parts = String.split_on_char '.' batch.subscription_id in
    List.hd parts
  in
  let rec process_events position events =
    match events with
    | [] -> Delivered position
    | (event : ES.stored_event) :: rest ->
        (try
          handler event.envelope;
          process_events event.seq rest
        with e ->
          let msg = Printexc.to_string e in
          if position = Int64.sub batch.from_position 1L then
            Failed msg
          else
            PartialDelivery position)
  in
  let result = process_events (Int64.sub batch.from_position 1L) batch.events in
  (* Auto-acknowledge on success *)
  (match result with
   | Delivered pos ->
       acknowledge conn ~context_name ~subscription_id:batch.subscription_id ~position:pos
   | PartialDelivery pos ->
       acknowledge conn ~context_name ~subscription_id:batch.subscription_id ~position:pos
   | Failed _ -> ());
  result

(** Process with nack on failure *)
let process_batch_with_retry conn ~(batch : delivery_batch) ~handler ~max_retries ~retry_delay =
  let context_name =
    let parts = String.split_on_char '.' batch.subscription_id in
    List.hd parts
  in
  ensure_dlq_table conn ~context_name;
  let rec process_events last_good_pos events =
    match events with
    | [] -> Delivered last_good_pos
    | (event : ES.stored_event) :: rest ->
        (try
          handler event.envelope;
          process_events event.seq rest
        with e ->
          let msg = Printexc.to_string e in
          (* Check retry count *)
          let pending = get_pending_retries conn ~context_name in
          let existing_retry = List.find_opt (fun r ->
            r.subscription_id = batch.subscription_id && r.position = event.seq
          ) pending in
          let retry_count = match existing_retry with
            | Some r -> r.retry_count
            | None -> 0
          in
          if retry_count >= max_retries then begin
            (* Move to DLQ *)
            let _ = move_to_dlq conn ~context_name
              ~subscription_id:batch.subscription_id
              ~envelope:event.envelope
              ~original_seq:event.seq
              ~reason:msg
              ~retry_count
            in
            clear_retry conn ~context_name ~subscription_id:batch.subscription_id ~position:event.seq;
            (* Continue with next event *)
            process_events event.seq rest
          end else begin
            (* Schedule retry *)
            let _ = nack conn ~context_name
              ~subscription_id:batch.subscription_id
              ~position:event.seq
              ~retry_after:retry_delay
            in
            if last_good_pos = Int64.sub batch.from_position 1L then
              Failed msg
            else
              PartialDelivery last_good_pos
          end)
  in
  let result = process_events (Int64.sub batch.from_position 1L) batch.events in
  (* Acknowledge up to last good position *)
  (match result with
   | Delivered pos ->
       acknowledge conn ~context_name ~subscription_id:batch.subscription_id ~position:pos
   | PartialDelivery pos ->
       acknowledge conn ~context_name ~subscription_id:batch.subscription_id ~position:pos
   | Failed _ -> ());
  result
