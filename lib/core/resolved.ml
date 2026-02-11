(** Resolved Timestamps - Track cluster-wide consistency boundaries

    A "resolved timestamp" is the HLC below which no more events can be written.
    This allows consumers (projections, followers) to know when they have a
    complete, consistent view of all events up to that point.

    Inspired by CockroachDB's closed timestamps mechanism.

    How it works:
    1. Primary tracks in-flight writes per shard
    2. When a write completes, check if we can advance resolved
    3. Resolved advances to min(all in-flight HLCs) - 1
    4. During idle periods, heartbeat advances resolved
    5. Followers/projections use resolved to know when caught up
*)

(** Per-shard resolved state *)
type shard_state = {
  shard_id: int;
  mutable resolved_hlc: Hlc.t;
  mutable in_flight: Hlc.t list;  (* HLCs of writes not yet durable *)
  mutable last_write_time: float;
  lock: Mutex.t;
}

(** Cluster-wide resolved tracker *)
type t = {
  node_id: int;
  shards: (int, shard_state) Hashtbl.t;
  mutable global_resolved: Hlc.t;
  mutable callbacks: (Hlc.t -> unit) list;
  heartbeat_interval_ms: int;
  mutable running: bool;
  lock: Mutex.t;
  condition: Condition.t;
}

(** Exception-safe mutex helper *)
let with_lock mutex f =
  Mutex.lock mutex;
  Fun.protect ~finally:(fun () -> Mutex.unlock mutex) f

(** Create resolved tracker for a node *)
let create ~node_id ~num_shards ?(heartbeat_interval_ms=100) () =
  let shards = Hashtbl.create num_shards in
  let initial_hlc = Hlc.create ~node_id in
  for i = 0 to num_shards - 1 do
    Hashtbl.add shards i {
      shard_id = i;
      resolved_hlc = initial_hlc;
      in_flight = [];
      last_write_time = 0.0;
      lock = Mutex.create ();
    }
  done;
  {
    node_id;
    shards;
    global_resolved = initial_hlc;
    callbacks = [];
    heartbeat_interval_ms;
    running = false;
    lock = Mutex.create ();
    condition = Condition.create ();
  }

(** Mark a write as in-flight (call before WAL write) *)
let begin_write t ~shard_id ~hlc =
  match Hashtbl.find_opt t.shards shard_id with
  | Some state ->
      with_lock state.lock (fun () ->
        state.in_flight <- hlc :: state.in_flight;
        state.last_write_time <- Unix.gettimeofday ()
      )
  | None -> ()

(** Mark a write as complete (call after WAL sync) *)
let rec complete_write t ~shard_id ~hlc =
  match Hashtbl.find_opt t.shards shard_id with
  | Some state ->
      with_lock state.lock (fun () ->
        state.in_flight <- List.filter (fun h -> not (Hlc.equal h hlc)) state.in_flight;
        (* Advance resolved if possible *)
        let new_resolved = match state.in_flight with
          | [] -> hlc  (* No in-flight, resolved up to this write *)
          | in_flight ->
              (* Resolved is min(in_flight) - 1, but we use the previous resolved
                 if there are still older writes pending *)
              let min_in_flight = List.fold_left
                (fun acc h -> if Hlc.lt h acc then h else acc)
                (List.hd in_flight) (List.tl in_flight) in
              if Hlc.lt min_in_flight hlc then state.resolved_hlc
              else hlc
        in
        if Hlc.gt new_resolved state.resolved_hlc then
          state.resolved_hlc <- new_resolved
      );
      (* Check if global resolved can advance *)
      maybe_advance_global t
  | None -> ()

(** Compute and maybe advance global resolved timestamp *)
and maybe_advance_global t =
  (* Compute min resolved across all shards *)
  let min_resolved = Hashtbl.fold (fun _ (state : shard_state) acc ->
    let resolved = with_lock state.lock (fun () -> state.resolved_hlc) in
    match acc with
    | None -> Some resolved
    | Some prev -> Some (if Hlc.lt resolved prev then resolved else prev)
  ) t.shards None in
  (* Update global and get callbacks to invoke outside lock *)
  let callbacks_to_invoke = with_lock t.lock (fun () ->
    match min_resolved with
    | Some resolved when Hlc.gt resolved t.global_resolved ->
        t.global_resolved <- resolved;
        (* Notify waiters *)
        Condition.broadcast t.condition;
        (* Return callbacks to invoke outside lock *)
        Some (t.callbacks, resolved)
    | _ -> None
  ) in
  (* Call callbacks outside the lock *)
  match callbacks_to_invoke with
  | Some (callbacks, resolved) -> List.iter (fun cb -> cb resolved) callbacks
  | None -> ()

(** Get current resolved timestamp for a shard *)
let get_shard_resolved t ~shard_id =
  match Hashtbl.find_opt t.shards shard_id with
  | Some state -> with_lock state.lock (fun () -> state.resolved_hlc)
  | None -> t.global_resolved

(** Get global resolved timestamp (min across all shards) *)
let get_global_resolved t =
  with_lock t.lock (fun () -> t.global_resolved)

(** Wait until global resolved advances past given HLC *)
let wait_for t ~hlc ~timeout_ms =
  let deadline = Unix.gettimeofday () +. (float_of_int timeout_ms /. 1000.0) in
  let rec wait () =
    let resolved = with_lock t.lock (fun () -> t.global_resolved) in
    if Hlc.gt resolved hlc then
      true
    else if Unix.gettimeofday () >= deadline then
      false
    else begin
      (* Wait with timeout - polling outside the lock *)
      Thread.delay 0.001;  (* 1ms polling *)
      wait ()
    end
  in
  wait ()

(** Register callback for resolved timestamp advances *)
let on_advance t callback =
  with_lock t.lock (fun () ->
    t.callbacks <- callback :: t.callbacks
  )

(** Remove callback *)
let remove_callback t callback =
  with_lock t.lock (fun () ->
    t.callbacks <- List.filter (fun cb -> cb != callback) t.callbacks
  )

(** Heartbeat to advance resolved during idle periods *)
let heartbeat t ~hlc =
  (* For each shard with no in-flight writes, advance resolved *)
  let now = Unix.gettimeofday () in
  Hashtbl.iter (fun _ (state : shard_state) ->
    with_lock state.lock (fun () ->
      if state.in_flight = [] then begin
        (* No in-flight writes, can advance to heartbeat HLC *)
        if Hlc.gt hlc state.resolved_hlc then
          state.resolved_hlc <- hlc;
        state.last_write_time <- now
      end
    )
  ) t.shards;
  maybe_advance_global t

(** Start background heartbeat thread *)
let start_heartbeat t ~clock =
  t.running <- true;
  let _ = Thread.create (fun () ->
    while t.running do
      Thread.delay (float_of_int t.heartbeat_interval_ms /. 1000.0);
      if t.running then begin
        let hlc = Hlc.tick clock in
        heartbeat t ~hlc
      end
    done
  ) () in
  ()

(** Stop heartbeat thread *)
let stop_heartbeat t =
  t.running <- false

(** Get statistics *)
let stats t =
  (* Gather per-shard stats first *)
  let total_in_flight = Hashtbl.fold (fun _ (state : shard_state) acc ->
    let count = with_lock state.lock (fun () -> List.length state.in_flight) in
    acc + count
  ) t.shards 0 in
  (* Then get global stats *)
  with_lock t.lock (fun () ->
    [
      ("global_resolved_hlc", Hlc.to_int64 t.global_resolved |> Int64.to_int);
      ("total_in_flight", total_in_flight);
      ("num_shards", Hashtbl.length t.shards);
    ]
  )
