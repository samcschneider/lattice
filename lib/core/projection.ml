(** Projection Framework - Materialize event streams to external stores

    Projections consume events from the changefeed and materialize views
    to external databases (PostgreSQL, Elasticsearch, Redis, etc.).

    Key features:
    - Exactly-once semantics via transactional checkpointing
    - Resolved timestamp integration for consistency
    - Multiple projection targets
    - Automatic recovery and replay

    Architecture:
      Changefeed → Projection Runtime → Target Backend
                         ↓
                   Checkpoint (in target DB for exactly-once)
*)

(** Projection state *)
type status =
  | Starting
  | Running
  | Paused
  | Stopped
  | Failed of string

(** Event handler result *)
type handler_result =
  | Continue
  | Skip
  | Abort of string

(** Target backend interface for exactly-once semantics *)
module type TARGET = sig
  type t
  type connection
  type transaction

  (** Connect to the target *)
  val connect : t -> connection

  (** Disconnect *)
  val disconnect : connection -> unit

  (** Begin a transaction *)
  val begin_transaction : connection -> transaction

  (** Commit transaction *)
  val commit : transaction -> unit

  (** Rollback transaction *)
  val rollback : transaction -> unit

  (** Load checkpoint from target (for exactly-once) *)
  val load_checkpoint : connection -> projection_name:string -> Hlc.t option

  (** Save checkpoint within transaction *)
  val save_checkpoint : transaction -> projection_name:string -> Hlc.t -> unit
end

(** PostgreSQL target implementation *)
module PostgresTarget = struct
  type t = {
    host: string;
    port: int;
    database: string;
    user: string;
    password: string;
  }

  type connection = {
    config: t;
    mutable connected: bool;
    (* In real impl, would hold actual PG connection *)
  }

  type transaction = {
    conn: connection;
    mutable active: bool;
  }

  let connect config = {
    config;
    connected = true;  (* Simulated *)
  }

  let disconnect conn =
    conn.connected <- false

  let begin_transaction conn =
    if not conn.connected then failwith "Not connected";
    (* In real impl: execute "BEGIN" *)
    { conn; active = true }

  let commit txn =
    if not txn.active then failwith "Transaction not active";
    (* In real impl: execute "COMMIT" *)
    txn.active <- false

  let rollback txn =
    if txn.active then begin
      (* In real impl: execute "ROLLBACK" *)
      txn.active <- false
    end

  let load_checkpoint conn ~projection_name =
    ignore (conn, projection_name);
    (* In real impl:
       SELECT last_hlc FROM projection_checkpoints WHERE name = $1 *)
    None

  let save_checkpoint txn ~projection_name ~hlc =
    ignore (txn, projection_name, hlc)
    (* In real impl:
       INSERT INTO projection_checkpoints (name, last_hlc, updated_at)
       VALUES ($1, $2, NOW())
       ON CONFLICT (name) DO UPDATE SET last_hlc = $2, updated_at = NOW() *)
end

(** Generic projection runner *)
module type PROJECTION = sig
  type state
  type target

  val name : string
  val filter : Changefeed.filter
  val init_state : unit -> state
  val handle : state -> Wal_entry.t -> target -> (state * handler_result)
end

(** Projection instance *)
type ('state, 'target) t = {
  name: string;
  filter: Changefeed.filter;
  mutable state: 'state;
  mutable status: status;
  mutable position: Hlc.t;
  resolved_tracker: Resolved.t option;
  batch_size: int;
  mutable running: bool;
  mutable stats: projection_stats;
  lock: Mutex.t;
}

and projection_stats = {
  mutable events_processed: int64;
  mutable batches_processed: int64;
  mutable errors: int64;
  mutable last_event_time: float;
  mutable lag_ms: float;
}

(** Create a projection *)
let create ~name ~filter ~init_state ?(batch_size=1000) ?resolved_tracker () = {
  name;
  filter;
  state = init_state ();
  status = Stopped;
  position = Hlc.create ~node_id:0;
  resolved_tracker;
  batch_size;
  running = false;
  stats = {
    events_processed = 0L;
    batches_processed = 0L;
    errors = 0L;
    last_event_time = 0.0;
    lag_ms = 0.0;
  };
  lock = Mutex.create ();
}

(** Run projection with a target and handler *)
let run (type target_t conn_t txn_t)
    (t : ('state, target_t) t)
    ~(target_module : (module TARGET with type t = target_t
                                      and type connection = conn_t
                                      and type transaction = txn_t))
    ~(target_config : target_t)
    ~(handler : 'state -> Wal_entry.t -> txn_t -> ('state * handler_result))
    ~(buffer : Wal_buffer.t)
    () =
  let module T = (val target_module) in

  Mutex.lock t.lock;
  if t.running then begin
    Mutex.unlock t.lock;
    failwith "Projection already running"
  end;
  t.running <- true;
  t.status <- Starting;
  Mutex.unlock t.lock;

  (* Connect to target *)
  let conn = T.connect target_config in

  (* Load checkpoint *)
  let start_position = match T.load_checkpoint conn ~projection_name:t.name with
    | Some hlc -> hlc
    | None -> t.position
  in

  Mutex.lock t.lock;
  t.position <- start_position;
  t.status <- Running;
  Mutex.unlock t.lock;

  (* Main processing loop *)
  let rec process_loop () =
    if not t.running then ()
    else begin
      (* Get batch of events from buffer *)
      let all_events = Wal_buffer.drain_up_to buffer ~limit:t.batch_size in
      let events = List.filter (fun evt ->
        Hlc.gt evt.Wal_buffer.entry.Wal_entry.hlc t.position &&
        Changefeed.matches_filter t.filter evt.Wal_buffer.entry.Wal_entry.stream_id
      ) all_events in

      if events = [] then begin
        (* No events, wait a bit *)
        Thread.delay 0.01;
        process_loop ()
      end else begin
        (* Begin transaction for exactly-once *)
        let txn = T.begin_transaction conn in

        try
          (* Process each event *)
          let final_state, final_hlc, should_abort = List.fold_left
            (fun (state, max_hlc, abort) evt ->
              if abort <> None then (state, max_hlc, abort)
              else begin
                let entry = evt.Wal_buffer.entry in
                let new_state, result = handler state entry txn in
                let new_hlc = if Hlc.gt entry.Wal_entry.hlc max_hlc
                              then entry.Wal_entry.hlc else max_hlc in
                match result with
                | Continue ->
                    Mutex.lock t.lock;
                    t.stats.events_processed <- Int64.add t.stats.events_processed 1L;
                    t.stats.last_event_time <- Unix.gettimeofday ();
                    Mutex.unlock t.lock;
                    (new_state, new_hlc, None)
                | Skip -> (state, new_hlc, None)
                | Abort reason -> (state, max_hlc, Some reason)
              end
            ) (t.state, t.position, None) events
          in

          match should_abort with
          | Some reason ->
              T.rollback txn;
              Mutex.lock t.lock;
              t.status <- Failed reason;
              t.stats.errors <- Int64.add t.stats.errors 1L;
              Mutex.unlock t.lock
          | None ->
              (* Save checkpoint in same transaction *)
              T.save_checkpoint txn ~projection_name:t.name final_hlc;
              T.commit txn;

              Mutex.lock t.lock;
              t.state <- final_state;
              t.position <- final_hlc;
              t.stats.batches_processed <- Int64.add t.stats.batches_processed 1L;

              (* Update lag *)
              (match t.resolved_tracker with
               | Some tracker ->
                   let resolved = Resolved.get_global_resolved tracker in
                   let resolved_ts = Int64.to_float (Hlc.to_int64 resolved) /. 1_000_000.0 in
                   let position_ts = Int64.to_float (Hlc.to_int64 t.position) /. 1_000_000.0 in
                   t.stats.lag_ms <- (resolved_ts -. position_ts) *. 1000.0
               | None -> ());

              Mutex.unlock t.lock;
              process_loop ()

        with exn ->
          T.rollback txn;
          Mutex.lock t.lock;
          t.status <- Failed (Printexc.to_string exn);
          t.stats.errors <- Int64.add t.stats.errors 1L;
          Mutex.unlock t.lock
      end
    end
  in

  (* Run in thread *)
  let _ = Thread.create (fun () ->
    try process_loop ()
    with _ -> ()
  ) () in
  ()

(** Stop projection *)
let stop t =
  Mutex.lock t.lock;
  t.running <- false;
  t.status <- Stopped;
  Mutex.unlock t.lock

(** Pause projection *)
let pause t =
  Mutex.lock t.lock;
  t.status <- Paused;
  Mutex.unlock t.lock

(** Resume projection *)
let resume t =
  Mutex.lock t.lock;
  if t.status = Paused then t.status <- Running;
  Mutex.unlock t.lock

(** Reset projection to beginning *)
let reset t =
  Mutex.lock t.lock;
  t.position <- Hlc.create ~node_id:0;
  t.stats <- {
    events_processed = 0L;
    batches_processed = 0L;
    errors = 0L;
    last_event_time = 0.0;
    lag_ms = 0.0;
  };
  Mutex.unlock t.lock

(** Get current status *)
let status t =
  Mutex.lock t.lock;
  let s = t.status in
  Mutex.unlock t.lock;
  s

(** Get current position *)
let position t =
  Mutex.lock t.lock;
  let p = t.position in
  Mutex.unlock t.lock;
  p

(** Get lag behind resolved timestamp *)
let lag t =
  Mutex.lock t.lock;
  let l = t.stats.lag_ms in
  Mutex.unlock t.lock;
  l

(** Check if caught up to resolved timestamp *)
let is_caught_up t =
  match t.resolved_tracker with
  | Some tracker ->
      let resolved = Resolved.get_global_resolved tracker in
      Hlc.gt t.position resolved || Hlc.equal t.position resolved
  | None -> true

(** Get statistics *)
let stats t =
  Mutex.lock t.lock;
  let result = [
    ("events_processed", Int64.to_int t.stats.events_processed);
    ("batches_processed", Int64.to_int t.stats.batches_processed);
    ("errors", Int64.to_int t.stats.errors);
    ("lag_ms", int_of_float t.stats.lag_ms);
    ("running", if t.running then 1 else 0);
  ] in
  Mutex.unlock t.lock;
  result


(** Example: Order summary projection to PostgreSQL *)
module OrderSummaryProjection = struct
  type state = unit

  let name = "order-summaries"

  let filter = Changefeed.StreamPrefix "order-"

  let init_state () = ()

  (* In real impl, this would execute SQL *)
  let handle () entry txn =
    ignore txn;
    match entry.Wal_entry.event_type with
    | "OrderPlaced" ->
        (* INSERT INTO order_summaries (id, customer_id, total, status, created_at)
           VALUES ($1, $2, $3, 'placed', $4) *)
        Printf.eprintf "Projecting OrderPlaced: %s\n%!" entry.Wal_entry.stream_id;
        ((), Continue)
    | "OrderShipped" ->
        (* UPDATE order_summaries SET status = 'shipped', shipped_at = $1
           WHERE id = $2 *)
        Printf.eprintf "Projecting OrderShipped: %s\n%!" entry.Wal_entry.stream_id;
        ((), Continue)
    | "OrderDelivered" ->
        (* UPDATE order_summaries SET status = 'delivered', delivered_at = $1
           WHERE id = $2 *)
        Printf.eprintf "Projecting OrderDelivered: %s\n%!" entry.Wal_entry.stream_id;
        ((), Continue)
    | "OrderCancelled" ->
        (* UPDATE order_summaries SET status = 'cancelled', cancelled_at = $1
           WHERE id = $2 *)
        Printf.eprintf "Projecting OrderCancelled: %s\n%!" entry.Wal_entry.stream_id;
        ((), Continue)
    | _ ->
        ((), Skip)
end


(** Projection manager - manages multiple projections *)
module Manager = struct
  type projection_entry = {
    name: string;
    mutable status: status;
    stop: unit -> unit;
    stats: unit -> (string * int) list;
  }

  type t = {
    projections: (string, projection_entry) Hashtbl.t;
    lock: Mutex.t;
  }

  let create () = {
    projections = Hashtbl.create 16;
    lock = Mutex.create ();
  }

  let register t ~name ~stop ~stats =
    Mutex.lock t.lock;
    Hashtbl.replace t.projections name {
      name;
      status = Stopped;
      stop;
      stats;
    };
    Mutex.unlock t.lock

  let unregister t ~name =
    Mutex.lock t.lock;
    (match Hashtbl.find_opt t.projections name with
     | Some entry -> entry.stop ()
     | None -> ());
    Hashtbl.remove t.projections name;
    Mutex.unlock t.lock

  let stop_all t =
    Mutex.lock t.lock;
    Hashtbl.iter (fun _ entry -> entry.stop ()) t.projections;
    Mutex.unlock t.lock

  let list t =
    Mutex.lock t.lock;
    let result = Hashtbl.fold (fun name entry acc ->
      (name, entry.status, entry.stats ()) :: acc
    ) t.projections [] in
    Mutex.unlock t.lock;
    result

  let get_stats t ~name =
    Mutex.lock t.lock;
    let result = match Hashtbl.find_opt t.projections name with
      | Some entry -> Some (entry.stats ())
      | None -> None
    in
    Mutex.unlock t.lock;
    result
end
