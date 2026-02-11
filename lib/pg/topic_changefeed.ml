(** Topic Changefeed - Real-time event streaming from PostgreSQL event tables

    Provides push-based event streaming using PostgreSQL LISTEN/NOTIFY,
    with polling fallback for reliability. Integrates with the context
    event bus store for durable event subscriptions.
*)

module EE = Event_envelope
module ES = Context_event_bus_store

(** Starting position for changefeed *)
type start_position =
  | Beginning       (* Start from first event *)
  | Latest          (* Start from latest event only *)
  | AtPosition of int64  (* Start from specific sequence position *)

(** Changefeed configuration *)
type config = {
  topic: EE.topic;
  start: start_position;
  batch_size: int;
  poll_interval_ms: int;  (* Fallback polling interval *)
}

(** Stored event with sequence number *)
type changefeed_event = {
  seq: int64;
  envelope: EE.event_envelope;
}

(** Changefeed state *)
type t = {
  config: config;
  mutable position: int64;
  mutable closed: bool;
  lock: Mutex.t;
}

(** Create a topic changefeed *)
let create ~topic ?(start=Beginning) ?(batch_size=100) ?(poll_interval_ms=100) () =
  {
    config = { topic; start; batch_size; poll_interval_ms };
    position = 0L;
    closed = false;
    lock = Mutex.create ();
  }

(** Initialize changefeed position based on start configuration *)
let init conn t =
  Mutex.lock t.lock;
  let pos = match t.config.start with
    | Beginning -> 0L
    | Latest -> ES.current_position conn ~topic:t.config.topic
    | AtPosition pos -> pos
  in
  t.position <- pos;
  Mutex.unlock t.lock

(** Get the PostgreSQL notification channel name for a topic *)
let channel_name topic =
  let table_name = EE.topic_table_name topic in
  Printf.sprintf "%s_events" table_name

(** Set up LISTEN for topic notifications *)
let setup_listen conn t =
  let channel = channel_name t.config.topic in
  let sql = Printf.sprintf "LISTEN %s" (Pg_target.escape_identifier channel) in
  try
    Pg_target.execute conn sql [];
    true
  with _ -> false

(** Stop listening for notifications *)
let stop_listen conn t =
  let channel = channel_name t.config.topic in
  let sql = Printf.sprintf "UNLISTEN %s" (Pg_target.escape_identifier channel) in
  try Pg_target.execute conn sql [] with _ -> ()

(** Poll for next batch of events *)
let poll conn t : changefeed_event list =
  if t.closed then []
  else begin
    Mutex.lock t.lock;
    (* Use read_after to get events AFTER the current position *)
    let events = ES.read_after conn
      ~topic:t.config.topic
      ~after_pos:t.position
      ~limit:t.config.batch_size
    in
    let result = List.map (fun (stored : ES.stored_event) ->
      { seq = stored.seq; envelope = stored.envelope }
    ) events in
    Mutex.unlock t.lock;
    result
  end

(** Commit position after processing events *)
let commit t ~position =
  Mutex.lock t.lock;
  t.position <- position;
  Mutex.unlock t.lock

(** Commit the last event in a batch *)
let commit_batch t events =
  match events with
  | [] -> ()
  | _ ->
      let last = List.hd (List.rev events) in
      commit t ~position:last.seq

(** Get current position *)
let position t =
  Mutex.lock t.lock;
  let pos = t.position in
  Mutex.unlock t.lock;
  pos

(** Get lag (events behind current) *)
let lag conn t =
  let current = ES.current_position conn ~topic:t.config.topic in
  Int64.sub current (position t)

(** Check if changefeed is caught up *)
let is_caught_up conn t =
  lag conn t <= 0L

(** Close the changefeed *)
let close t =
  Mutex.lock t.lock;
  t.closed <- true;
  Mutex.unlock t.lock

(** Check if closed *)
let is_closed t =
  Mutex.lock t.lock;
  let result = t.closed in
  Mutex.unlock t.lock;
  result

(* ============================================
   Multi-Topic Changefeed
   ============================================ *)

(** Multi-topic changefeed event *)
type multi_event = {
  topic: EE.topic;
  event: changefeed_event;
}

(** Multi-topic changefeed state *)
type multi_t = {
  feeds: (EE.topic * t) list;
  mutable closed: bool;
  lock: Mutex.t;
}

(** Create a multi-topic changefeed *)
let create_multi ~topics ?(start=Beginning) ?(batch_size=100) ?(poll_interval_ms=100) () =
  let feeds = List.map (fun topic ->
    let feed = create ~topic ~start ~batch_size ~poll_interval_ms () in
    (topic, feed)
  ) topics in
  {
    feeds;
    closed = false;
    lock = Mutex.create ();
  }

(** Initialize all feeds *)
let init_multi conn mt =
  List.iter (fun (_, feed) -> init conn feed) mt.feeds

(** Poll all topics and merge events *)
let poll_multi conn mt : multi_event list =
  if mt.closed then []
  else begin
    Mutex.lock mt.lock;
    let all_events = List.concat_map (fun (topic, feed) ->
      let events = poll conn feed in
      List.map (fun event -> { topic; event }) events
    ) mt.feeds in
    (* Sort by envelope time for consistent ordering *)
    let sorted = List.sort (fun a b ->
      compare a.event.envelope.EE.time b.event.envelope.EE.time
    ) all_events in
    Mutex.unlock mt.lock;
    sorted
  end

(** Commit position for a specific topic *)
let commit_multi mt ~topic ~position =
  match List.assoc_opt topic mt.feeds with
  | Some feed -> commit feed ~position
  | None -> ()

(** Close all feeds *)
let close_multi mt =
  Mutex.lock mt.lock;
  mt.closed <- true;
  List.iter (fun (_, feed) -> close feed) mt.feeds;
  Mutex.unlock mt.lock

(* ============================================
   Blocking Poll with Notifications
   ============================================ *)

(** Poll with timeout, using NOTIFY for push when available.
    Falls back to polling at configured interval. *)
let poll_blocking conn (feed : t) ~timeout_ms =
  if feed.closed then []
  else begin
    let start_time = Unix.gettimeofday () in
    let deadline = start_time +. (float_of_int timeout_ms /. 1000.0) in

    let rec wait_for_events () =
      let events = poll conn feed in
      if events <> [] then events
      else if Unix.gettimeofday () >= deadline then []
      else begin
        (* Sleep for poll interval then retry *)
        let sleep_time = min
          (float_of_int feed.config.poll_interval_ms /. 1000.0)
          (deadline -. Unix.gettimeofday ())
        in
        if sleep_time > 0.0 then
          Thread.delay sleep_time;
        wait_for_events ()
      end
    in
    wait_for_events ()
  end

(** Process events in a loop until closed or callback returns false *)
let consume conn (feed : t) ~handler =
  while not (is_closed feed) do
    let events = poll_blocking conn feed ~timeout_ms:1000 in
    if events <> [] then begin
      let should_continue = handler events in
      if should_continue then
        commit_batch feed events
      else
        close feed
    end
  done

(** Process events from multiple topics *)
let consume_multi conn mt ~handler =
  while not mt.closed do
    Mutex.lock mt.lock;
    let events = poll_multi conn mt in
    Mutex.unlock mt.lock;
    if events <> [] then begin
      let should_continue = handler events in
      if should_continue then begin
        (* Commit each topic's position *)
        List.iter (fun (topic, feed) ->
          let topic_events = List.filter (fun e -> e.topic = topic) events in
          match topic_events with
          | [] -> ()
          | _ ->
              let last = List.hd (List.rev topic_events) in
              commit feed ~position:last.event.seq
        ) mt.feeds
      end else begin
        close_multi mt
      end
    end else begin
      Thread.delay 0.1  (* Small delay when no events *)
    end
  done

(* ============================================
   NOTIFY Trigger Setup (for push notifications)
   ============================================ *)

(** Create a trigger function for NOTIFY on event insert *)
let create_notify_trigger conn ~topic =
  let table_name = EE.topic_table_name topic in
  let table_fqn = EE.topic_table_fqn topic in
  let channel = channel_name topic in
  let schema = topic.EE.context in

  (* Ensure schema exists *)
  let schema_sql = Printf.sprintf "CREATE SCHEMA IF NOT EXISTS %s"
    (Pg_target.escape_identifier schema) in
  (try Pg_target.execute conn schema_sql [] with _ -> ());

  (* Create trigger function in the schema *)
  let fn_name = Printf.sprintf "%s.%s_notify" schema table_name in
  let fn_sql = Printf.sprintf {|
    CREATE OR REPLACE FUNCTION %s()
    RETURNS trigger AS $$
    BEGIN
      PERFORM pg_notify('%s', NEW.seq::text);
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
  |} fn_name channel in

  (* Drop existing trigger if any *)
  let drop_trigger_sql = Printf.sprintf
    "DROP TRIGGER IF EXISTS %s_notify_trigger ON %s"
    table_name table_fqn in

  (* Create trigger on fully qualified table *)
  let create_trigger_sql = Printf.sprintf {|
    CREATE TRIGGER %s_notify_trigger
    AFTER INSERT ON %s
    FOR EACH ROW EXECUTE FUNCTION %s()
  |} table_name table_fqn fn_name in

  try
    Pg_target.execute conn fn_sql [];
    Pg_target.execute conn drop_trigger_sql [];
    Pg_target.execute conn create_trigger_sql [];
    true
  with e ->
    Printf.eprintf "[topic_changefeed] Failed to create notify trigger: %s\n%!"
      (Printexc.to_string e);
    false

(** Drop notify trigger *)
let drop_notify_trigger conn ~topic =
  let table_name = EE.topic_table_name topic in
  let table_fqn = EE.topic_table_fqn topic in
  let schema = topic.EE.context in
  let fn_name = Printf.sprintf "%s.%s_notify" schema table_name in
  let drop_trigger_sql = Printf.sprintf
    "DROP TRIGGER IF EXISTS %s_notify_trigger ON %s"
    table_name table_fqn in
  let drop_fn_sql = Printf.sprintf "DROP FUNCTION IF EXISTS %s()" fn_name in
  (try Pg_target.execute conn drop_trigger_sql [] with _ -> ());
  (try Pg_target.execute conn drop_fn_sql [] with _ -> ())
