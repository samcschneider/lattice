(** WAL Writer - Per-shard WAL writer with batching and sync

    Handles:
    - Batched writes with configurable sync
    - Segment rollover at configurable size
    - Pending waiters for sync completion
*)

type sync_mode = Wal_segment.sync_mode

type config = {
  segment_max_bytes: int64;  (* 64MB default *)
  batch_max_events: int;     (* trigger sync after N events *)
  batch_max_wait_ms: int;    (* trigger sync after N ms *)
  sync_mode: sync_mode;
}

let default_config = {
  segment_max_bytes = Int64.mul (Int64.mul 64L 1024L) 1024L;
  batch_max_events = 100;
  batch_max_wait_ms = 10;
  sync_mode = Wal_segment.Fdatasync;
}

(* Pending entry awaiting sync *)
type pending_entry = {
  entry: Wal_entry.t;
  offset: int64;
  mutable synced: bool;
  condition: Condition.t;
}

type t = {
  dir: string;
  shard_id: int;
  config: config;
  mutable current_segment: Wal_segment.t option;
  mutable pending: pending_entry list;  (* entries awaiting sync *)
  mutable last_sync_time_ms: float;
  lock: Mutex.t;
  sync_condition: Condition.t;  (* for batch timeout *)
}

(* Create directory if it doesn't exist *)
let ensure_dir path =
  let rec mkdir_p path =
    if not (Sys.file_exists path) then begin
      mkdir_p (Filename.dirname path);
      try Unix.mkdir path 0o755 with Unix.Unix_error (Unix.EEXIST, _, _) -> ()
    end
  in
  mkdir_p path

(* Get current time in milliseconds *)
let time_ms () = Unix.gettimeofday () *. 1000.0

(* Create a new WAL writer *)
let create ~dir ~shard_id ?(config=default_config) () : t =
  ensure_dir dir;
  {
    dir;
    shard_id;
    config;
    current_segment = None;
    pending = [];
    last_sync_time_ms = time_ms ();
    lock = Mutex.create ();
    sync_condition = Condition.create ();
  }

(* Get or create current segment *)
let get_current_segment t ~first_hlc =
  match t.current_segment with
  | Some seg when Wal_segment.is_active seg &&
                  Int64.compare (Wal_segment.size seg) t.config.segment_max_bytes < 0 ->
      seg
  | Some seg ->
      (* Seal current and create new *)
      Wal_segment.seal seg;
      let new_seg = Wal_segment.create ~dir:t.dir ~shard_id:t.shard_id ~first_hlc in
      t.current_segment <- Some new_seg;
      new_seg
  | None ->
      (* Create first segment *)
      let new_seg = Wal_segment.create ~dir:t.dir ~shard_id:t.shard_id ~first_hlc in
      t.current_segment <- Some new_seg;
      new_seg

(* Perform sync and wake waiters *)
let do_sync t =
  match t.current_segment with
  | Some seg ->
      Wal_segment.sync seg t.config.sync_mode;
      (* Wake all pending waiters *)
      List.iter (fun p ->
        p.synced <- true;
        Condition.signal p.condition
      ) t.pending;
      t.pending <- [];
      t.last_sync_time_ms <- time_ms ()
  | None -> ()

(* Check if we should sync *)
let should_sync t =
  let batch_full = List.length t.pending >= t.config.batch_max_events in
  let timeout_expired =
    t.config.batch_max_wait_ms > 0 &&
    time_ms () -. t.last_sync_time_ms >= float_of_int t.config.batch_max_wait_ms
  in
  batch_full || timeout_expired

(* Write an entry, wait for sync *)
let write t (entry : Wal_entry.t) : int64 =
  Mutex.lock t.lock;

  (* Get/create segment and append *)
  let seg = get_current_segment t ~first_hlc:entry.hlc in
  let offset = Wal_segment.append seg entry in

  (* Check if segment needs rollover after this write *)
  if Int64.compare (Wal_segment.size seg) t.config.segment_max_bytes >= 0 then begin
    (* Sync before rolling over *)
    do_sync t;
    Wal_segment.seal seg;
    t.current_segment <- None;
    Mutex.unlock t.lock;
    offset
  end else if t.config.sync_mode = Wal_segment.None_ then begin
    (* No sync mode - return immediately *)
    Mutex.unlock t.lock;
    offset
  end else begin
    (* Add to pending and check sync conditions *)
    let pending = {
      entry;
      offset;
      synced = false;
      condition = Condition.create ();
    } in
    t.pending <- pending :: t.pending;

    if should_sync t then
      do_sync t;

    (* Wait for sync if not already done - simple busy wait with condition *)
    while not pending.synced do
      (* Check if batch is ready to sync *)
      if should_sync t then
        do_sync t
      else begin
        (* Brief wait then re-check *)
        Mutex.unlock t.lock;
        Thread.delay 0.001;  (* 1ms *)
        Mutex.lock t.lock
      end
    done;
    Mutex.unlock t.lock;
    offset
  end

(* Write multiple entries as a batch *)
let write_batch t (entries : Wal_entry.t list) : int64 list =
  if entries = [] then []
  else begin
    Mutex.lock t.lock;

    let first_entry = List.hd entries in
    let seg = get_current_segment t ~first_hlc:first_entry.hlc in
    let offsets = Wal_segment.append_batch seg entries in

    (* Check if segment needs rollover *)
    if Int64.compare (Wal_segment.size seg) t.config.segment_max_bytes >= 0 then begin
      do_sync t;
      Wal_segment.seal seg;
      t.current_segment <- None;
      Mutex.unlock t.lock;
      offsets
    end else if t.config.sync_mode = Wal_segment.None_ then begin
      Mutex.unlock t.lock;
      offsets
    end else begin
      (* Add all to pending *)
      let pendings = List.map2 (fun entry offset ->
        let p = {
          entry;
          offset;
          synced = false;
          condition = Condition.create ();
        } in
        t.pending <- p :: t.pending;
        p
      ) entries offsets in

      if should_sync t then
        do_sync t;

      (* Wait for sync of all entries *)
      let first_pending = List.hd pendings in
      while not first_pending.synced do
        if should_sync t then
          do_sync t
        else begin
          Mutex.unlock t.lock;
          Thread.delay 0.001;  (* 1ms *)
          Mutex.lock t.lock
        end
      done;

      Mutex.unlock t.lock;
      offsets
    end
  end

(* Force sync any pending entries *)
let flush t =
  Mutex.lock t.lock;
  if t.pending <> [] then
    do_sync t;
  Mutex.unlock t.lock

(* Seal current segment and close *)
let close t =
  Mutex.lock t.lock;
  do_sync t;
  (match t.current_segment with
   | Some seg ->
       Wal_segment.seal seg;
       t.current_segment <- None
   | None -> ());
  Mutex.unlock t.lock

(* Get the last HLC written *)
let last_hlc t =
  Mutex.lock t.lock;
  let result = match t.current_segment with
    | Some seg -> Wal_segment.last_hlc seg
    | None -> None
  in
  Mutex.unlock t.lock;
  result

(* Get current segment path *)
let current_segment_path t =
  match t.current_segment with
  | Some seg -> Some (Wal_segment.path seg)
  | None -> None

(* Get WAL directory *)
let wal_dir t = t.dir

(* Recover: scan WAL directory and open last active segment *)
let recover ~dir ~shard_id ?(config=default_config) () : t =
  ensure_dir dir;
  let segments = Wal_segment.list_segments ~dir ~shard_id in
  let t = {
    dir;
    shard_id;
    config;
    current_segment = None;
    pending = [];
    last_sync_time_ms = time_ms ();
    lock = Mutex.create ();
    sync_condition = Condition.create ();
  } in
  (* If there are existing segments, open the last one for append *)
  (match List.rev segments with
   | [] -> ()
   | last_path :: _ ->
       (* Check if it might be incomplete (not cleanly sealed) *)
       let seg = Wal_segment.open_for_append ~path:last_path in
       t.current_segment <- Some seg);
  t

(* Iterate over all entries in all segments *)
let iter_all ?(node_id=0) t (f : Wal_entry.t -> int64 -> bool) : unit =
  let segments = Wal_segment.list_segments ~dir:t.dir ~shard_id:t.shard_id in
  let continue = ref true in
  List.iter (fun path ->
    if !continue then begin
      let seg = Wal_segment.open_for_read ~path in
      Wal_segment.iter ~node_id seg (fun entry offset ->
        if !continue then begin
          continue := f entry offset;
          !continue
        end else false
      );
      Wal_segment.close seg
    end
  ) segments

(* Iterate over entries after a given HLC *)
let iter_from ?(node_id=0) t ~after_hlc (f : Wal_entry.t -> int64 -> bool) : unit =
  let segments = Wal_segment.list_segments ~dir:t.dir ~shard_id:t.shard_id in
  let continue = ref true in
  let past_hlc = ref false in

  List.iter (fun path ->
    if !continue then begin
      let seg = Wal_segment.open_for_read ~path in
      Wal_segment.iter ~node_id seg (fun entry offset ->
        if !continue then begin
          if !past_hlc then begin
            continue := f entry offset;
            !continue
          end else if Hlc.gt entry.hlc after_hlc then begin
            past_hlc := true;
            continue := f entry offset;
            !continue
          end else
            true  (* skip this entry, continue scanning *)
        end else false
      );
      Wal_segment.close seg
    end
  ) segments
