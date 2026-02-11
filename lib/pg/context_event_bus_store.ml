(** Event Store - WAL-backed event persistence for the event subsystem

    Provides durable event storage per-topic using PostgreSQL tables within
    context schemas. Events are ordered by HLC timestamp and assigned
    sequential positions for subscription cursors.
*)

module EE = Event_envelope

(* ============================================
   Types
   ============================================ *)

(** Stored event with sequence position *)
type stored_event = {
  seq: int64;                     (* Sequence number for cursor positioning *)
  hlc_ts: int64;                  (* HLC timestamp as int64 for indexing *)
  envelope: EE.event_envelope;    (* The full event envelope *)
  created_at: string;             (* Server timestamp *)
}

(** Result of append operation *)
type append_result = {
  seq: int64;                     (* Assigned sequence number *)
  hlc: Hlc.t;                     (* HLC timestamp used *)
}

(* ============================================
   Table Schema Management
   ============================================ *)

(** Ensure the event table exists for a topic *)
let ensure_topic_table conn ~topic =
  Pg_target.ensure_context_schema conn ~context_name:topic.EE.context;
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s.%s (
      seq BIGSERIAL PRIMARY KEY,
      hlc_ts BIGINT NOT NULL,
      hlc_counter INT NOT NULL,
      hlc_node TEXT NOT NULL,
      envelope JSONB NOT NULL,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  |} schema table in
  Pg_target.execute conn sql [];
  (* Create index on HLC for time-based queries *)
  (* Index name needs to be escaped since topic names may contain special chars *)
  let idx_name = Pg_target.escape_identifier
    (Printf.sprintf "%s_%s_hlc_idx" topic.EE.context (EE.topic_table_name topic)) in
  let idx_sql = Printf.sprintf {|
    CREATE INDEX IF NOT EXISTS %s ON %s.%s (hlc_ts, hlc_counter)
  |} idx_name schema table in
  Pg_target.execute conn idx_sql []

(** Drop event table (for testing) *)
let drop_topic_table conn ~topic =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf "DROP TABLE IF EXISTS %s.%s CASCADE" schema table in
  Pg_target.execute conn sql []

(* ============================================
   Event Append Operations
   ============================================ *)

(** Append an event to a topic's event log.
    Returns the assigned sequence number and the HLC used.
    Automatically creates the topic table if it doesn't exist. *)
let append conn ~topic ~envelope =
  ensure_topic_table conn ~topic;
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let hlc_ts = Hlc.box_int64 envelope.EE.time.Hlc.wall_ms in
  let hlc_counter = envelope.EE.time.Hlc.logical in
  let hlc_node = string_of_int envelope.EE.time.Hlc.node_id in
  let envelope_json = EE.to_json envelope in
  let sql = Printf.sprintf {|
    INSERT INTO %s.%s (hlc_ts, hlc_counter, hlc_node, envelope)
    VALUES ($1, $2, $3, $4::jsonb)
    RETURNING seq
  |} schema table in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_int64 hlc_ts;
    Pg_target.Value.of_int hlc_counter;
    Pg_target.Value.of_string hlc_node;
    Pg_target.Value.of_string envelope_json;
  ] in
  match rows with
  | [[seq_val]] ->
      let seq = Pg_target.Value.to_int64 seq_val |> Option.value ~default:0L in
      { seq; hlc = envelope.EE.time }
  | _ ->
      failwith "Event append failed: no sequence returned"

(** Append multiple events in a single transaction *)
let append_batch conn ~topic ~envelopes =
  if envelopes = [] then []
  else begin
    ensure_topic_table conn ~topic;
    Pg_target.with_context_transaction conn ~context_name:topic.EE.context (fun txn ->
      List.map (fun envelope ->
        let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
        let hlc_ts = Hlc.box_int64 envelope.EE.time.Hlc.wall_ms in
        let hlc_counter = envelope.EE.time.Hlc.logical in
        let hlc_node = string_of_int envelope.EE.time.Hlc.node_id in
        let envelope_json = EE.to_json envelope in
        let sql = Printf.sprintf {|
          INSERT INTO %s (hlc_ts, hlc_counter, hlc_node, envelope)
          VALUES ($1, $2, $3, $4::jsonb)
          RETURNING seq
        |} table in
        let rows = Pg_target.query_in_txn txn sql [
          Pg_target.Value.of_int64 hlc_ts;
          Pg_target.Value.of_int hlc_counter;
          Pg_target.Value.of_string hlc_node;
          Pg_target.Value.of_string envelope_json;
        ] in
        match rows with
        | [[seq_val]] ->
            let seq = Pg_target.Value.to_int64 seq_val |> Option.value ~default:0L in
            { seq; hlc = envelope.EE.time }
        | _ ->
            failwith "Event append failed: no sequence returned"
      ) envelopes
    )
  end

(* ============================================
   Event Read Operations
   ============================================ *)

(** Parse a stored event from a query row *)
let parse_stored_event row =
  match row with
  | [seq_val; hlc_ts_val; hlc_counter_val; hlc_node_val; envelope_val; created_val] ->
      let seq = Pg_target.Value.to_int64 seq_val |> Option.value ~default:0L in
      let hlc_ts = Pg_target.Value.to_int64 hlc_ts_val |> Option.value ~default:0L in
      let hlc_counter = Pg_target.Value.to_int hlc_counter_val |> Option.value ~default:0 in
      let hlc_node_str = Pg_target.Value.to_string hlc_node_val |> Option.value ~default:"0" in
      let hlc_node = try int_of_string hlc_node_str with _ -> 0 in
      let envelope_json = Pg_target.Value.to_string envelope_val |> Option.value ~default:"{}" in
      let created_at = Pg_target.Value.to_string created_val |> Option.value ~default:"" in
      let envelope = EE.of_json envelope_json in
      (* Override envelope time with stored HLC values for accuracy *)
      let envelope = { envelope with time = { Hlc.wall_ms = Hlc.unbox_int64 hlc_ts; logical = hlc_counter; node_id = hlc_node } } in
      Some { seq; hlc_ts; envelope; created_at }
  | _ -> None

(** Read events from a specific sequence position.
    Returns up to `limit` events starting from (and including) `from_pos`. *)
let read_from conn ~topic ~from_pos ~limit =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf {|
    SELECT seq, hlc_ts, hlc_counter, hlc_node, envelope::text, created_at::text
    FROM %s.%s
    WHERE seq >= $1
    ORDER BY seq ASC
    LIMIT $2
  |} schema table in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_int64 from_pos;
      Pg_target.Value.of_int limit;
    ] in
    List.filter_map parse_stored_event rows
  with _ -> []  (* Table may not exist *)

(** Read events after a specific sequence position (exclusive).
    Returns up to `limit` events with seq > `after_pos`. *)
let read_after conn ~topic ~after_pos ~limit =
  read_from conn ~topic ~from_pos:(Int64.add after_pos 1L) ~limit

(** Read events in an HLC timestamp range (inclusive).
    Useful for time-based queries and replay. *)
let read_range conn ~topic ~from_hlc ~to_hlc =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let from_ts = Hlc.to_int64 from_hlc in
  let to_ts = Hlc.to_int64 to_hlc in
  let sql = Printf.sprintf {|
    SELECT seq, hlc_ts, hlc_counter, hlc_node, envelope::text, created_at::text
    FROM %s.%s
    WHERE (hlc_ts * 65536 + hlc_counter) >= $1
      AND (hlc_ts * 65536 + hlc_counter) <= $2
    ORDER BY hlc_ts ASC, hlc_counter ASC
  |} schema table in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_int64 from_ts;
      Pg_target.Value.of_int64 to_ts;
    ] in
    List.filter_map parse_stored_event rows
  with _ -> []

(** Read events by event type filter.
    Returns up to `limit` events of the specified type(s). *)
let read_by_type conn ~topic ~event_types ~from_pos ~limit =
  if event_types = [] then
    read_from conn ~topic ~from_pos ~limit
  else begin
    let schema = Pg_target.escape_identifier topic.EE.context in
    let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
    (* Build type filter using JSON extraction *)
    let type_placeholders = List.mapi (fun i _ -> Printf.sprintf "$%d" (i + 3)) event_types in
    let type_filter = Printf.sprintf "envelope->>'type' IN (%s)" (String.concat ", " type_placeholders) in
    let sql = Printf.sprintf {|
      SELECT seq, hlc_ts, hlc_counter, hlc_node, envelope::text, created_at::text
      FROM %s.%s
      WHERE seq >= $1 AND %s
      ORDER BY seq ASC
      LIMIT $2
    |} schema table type_filter in
    let params = [
      Pg_target.Value.of_int64 from_pos;
      Pg_target.Value.of_int limit;
    ] @ List.map Pg_target.Value.of_string event_types in
    try
      let rows = Pg_target.query conn sql params in
      List.filter_map parse_stored_event rows
    with _ -> []
  end

(* ============================================
   Position & Stats Operations
   ============================================ *)

(** Get the current position (highest sequence number) for a topic.
    Returns 0 if topic has no events. *)
let current_position conn ~topic =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf "SELECT COALESCE(MAX(seq), 0) FROM %s.%s" schema table in
  try
    let rows = Pg_target.query conn sql [] in
    match rows with
    | [[max_val]] -> Pg_target.Value.to_int64 max_val |> Option.value ~default:0L
    | _ -> 0L
  with _ -> 0L  (* Table may not exist *)

(** Get the event count for a topic *)
let event_count conn ~topic =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf "SELECT COUNT(*) FROM %s.%s" schema table in
  try
    let rows = Pg_target.query conn sql [] in
    match rows with
    | [[count_val]] -> Pg_target.Value.to_int64 count_val |> Option.value ~default:0L
    | _ -> 0L
  with _ -> 0L

(** Get the latest event for a topic *)
let get_latest conn ~topic =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf {|
    SELECT seq, hlc_ts, hlc_counter, hlc_node, envelope::text, created_at::text
    FROM %s.%s
    ORDER BY seq DESC
    LIMIT 1
  |} schema table in
  try
    let rows = Pg_target.query conn sql [] in
    match rows with
    | [row] -> parse_stored_event row
    | _ -> None
  with _ -> None

(** Get a single event by sequence number *)
let get_by_seq conn ~topic ~seq =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf {|
    SELECT seq, hlc_ts, hlc_counter, hlc_node, envelope::text, created_at::text
    FROM %s.%s
    WHERE seq = $1
  |} schema table in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_int64 seq] in
    match rows with
    | [row] -> parse_stored_event row
    | _ -> None
  with _ -> None

(** Get a single event by ID *)
let get_by_id conn ~topic ~event_id =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf {|
    SELECT seq, hlc_ts, hlc_counter, hlc_node, envelope::text, created_at::text
    FROM %s.%s
    WHERE envelope->>'id' = $1
    LIMIT 1
  |} schema table in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string event_id] in
    match rows with
    | [row] -> parse_stored_event row
    | _ -> None
  with _ -> None

(* ============================================
   Topic Management
   ============================================ *)

(** Check if a topic table exists *)
let topic_exists conn ~topic =
  let rows = Pg_target.query conn {|
    SELECT 1 FROM information_schema.tables
    WHERE table_schema = $1 AND table_name = $2
  |} [
    Pg_target.Value.of_string topic.EE.context;
    Pg_target.Value.of_string (EE.topic_table_name topic);
  ] in
  List.length rows > 0

(** List all topics in a context by looking for _events_* tables *)
let list_topics_in_context conn ~context_name =
  let rows = Pg_target.query conn {|
    SELECT table_name FROM information_schema.tables
    WHERE table_schema = $1 AND table_name LIKE '_events_%'
    ORDER BY table_name
  |} [Pg_target.Value.of_string context_name] in
  List.filter_map (fun row ->
    match row with
    | [name_val] ->
        let table_name = Pg_target.Value.to_string name_val |> Option.value ~default:"" in
        (* Extract topic name from _events_<name> *)
        if String.length table_name > 8 then
          let topic_name = String.sub table_name 8 (String.length table_name - 8) in
          Some (EE.make_topic ~context:context_name ~name:topic_name)
        else None
    | _ -> None
  ) rows

(** Get topic stats *)
type topic_stats = {
  topic: EE.topic;
  event_count: int64;
  first_seq: int64 option;
  last_seq: int64 option;
  first_hlc: Hlc.t option;
  last_hlc: Hlc.t option;
}

let get_topic_stats conn ~topic =
  let schema = Pg_target.escape_identifier topic.EE.context in
  let table = Pg_target.escape_identifier (EE.topic_table_name topic) in
  let sql = Printf.sprintf {|
    SELECT
      COUNT(*) as cnt,
      MIN(seq) as first_seq,
      MAX(seq) as last_seq,
      MIN(hlc_ts) as first_hlc_ts,
      MAX(hlc_ts) as last_hlc_ts
    FROM %s.%s
  |} schema table in
  try
    let rows = Pg_target.query conn sql [] in
    match rows with
    | [[cnt_val; first_seq_val; last_seq_val; first_hlc_val; last_hlc_val]] ->
        let event_count = Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L in
        let first_seq = Pg_target.Value.to_int64 first_seq_val in
        let last_seq = Pg_target.Value.to_int64 last_seq_val in
        let first_hlc = Pg_target.Value.to_int64 first_hlc_val
          |> Option.map (fun ts -> Hlc.of_int64 ~node_id:0 ts) in
        let last_hlc = Pg_target.Value.to_int64 last_hlc_val
          |> Option.map (fun ts -> Hlc.of_int64 ~node_id:0 ts) in
        Some { topic; event_count; first_seq; last_seq; first_hlc; last_hlc }
    | _ -> None
  with _ -> None

(* ============================================
   Convenience Functions
   ============================================ *)

(** Create and append a new event in one call *)
let publish conn ~topic ~source ~event_type ~version ~data ?(metadata=[]) () =
  let envelope = EE.create_envelope
    ~source
    ~type_:event_type
    ~version
    ~data
    ~metadata
    ()
  in
  append conn ~topic ~envelope
