(** WAL Buffer - In-memory buffer for events not yet flushed to RocksDB

    Maintains an index of events that have been written to WAL but not
    yet persisted to RocksDB. This allows reads to see recent writes
    without waiting for the async RocksDB flush.
*)

external unbox_int64 : (int64[@local_opt]) -> int64# = "%unbox_int64"

type buffered_event = {
  entry: Wal_entry.t;
  wal_offset: int64#;  (* offset in WAL segment, unboxed *)
}

type t = {
  (* stream_id -> events ordered by HLC *)
  by_stream: (string, buffered_event list) Hashtbl.t;
  (* Two-list amortized queue for flush ordering:
     - incoming: newest-first (O(1) prepend on add)
     - drain_ready: oldest-first (rotated from incoming when empty)
     drain_ready is ONLY accessed by the flush thread, so rotation
     (List.rev) happens outside the lock. *)
  mutable incoming: buffered_event list;
  mutable drain_ready: buffered_event list;
  (* HLC of last event flushed to RocksDB *)
  mutable flushed_up_to: Hlc.t option;
  (* total buffered events count (in incoming + drain_ready) *)
  mutable count: int;
  (* flush cycles since last by_stream cleanup *)
  mutable cleanup_counter: int;
  lock: Mutex.t;
}

(* Create an empty buffer *)
let create () : t = {
  by_stream = Hashtbl.create 256;
  incoming = [];
  drain_ready = [];
  flushed_up_to = None;
  count = 0;
  cleanup_counter = 0;
  lock = Mutex.create ();
}

(* Add an event to the buffer after WAL write *)
let add t ~entry ~wal_offset : unit =
  Mutex.lock t.lock;
  let event = { entry; wal_offset = unbox_int64 wal_offset } in

  (* Add to stream index - prepend (events come in HLC order anyway) *)
  let stream_events = match Hashtbl.find_opt t.by_stream entry.Wal_entry.stream_id with
    | Some events -> events
    | None -> []
  in
  (* Prepend - we'll reverse when querying if needed *)
  Hashtbl.replace t.by_stream entry.Wal_entry.stream_id (event :: stream_events);

  (* Add to global queue - prepend to incoming (newest-first) *)
  t.incoming <- event :: t.incoming;

  t.count <- t.count + 1;
  Mutex.unlock t.lock

(* Add a batch of events - optimized to add all at once *)
let add_batch t (events : (Wal_entry.t * int64) list) : unit =
  if events = [] then ()
  else begin
    Mutex.lock t.lock;
    (* Group events by stream for efficient hashtable updates *)
    let by_stream = Hashtbl.create 16 in
    List.iter (fun (entry, wal_offset) ->
      let event = { entry; wal_offset = unbox_int64 wal_offset } in
      let stream_id = entry.Wal_entry.stream_id in
      let existing = match Hashtbl.find_opt by_stream stream_id with
        | Some lst -> lst
        | None -> []
      in
      Hashtbl.replace by_stream stream_id (event :: existing);
      t.incoming <- event :: t.incoming;
      t.count <- t.count + 1
    ) events;
    (* Merge grouped events into main hashtable *)
    Hashtbl.iter (fun stream_id new_events ->
      let existing = match Hashtbl.find_opt t.by_stream stream_id with
        | Some lst -> lst
        | None -> []
      in
      (* New events are in reverse order, existing are in reverse order *)
      Hashtbl.replace t.by_stream stream_id (new_events @ existing)
    ) by_stream;
    Mutex.unlock t.lock
  end

(* Add a batch of events to the flush queue ONLY — no by_stream index.
   Use when the caller has a separate read cache (e.g., ring buffer). *)
let add_batch_queue_only t (events : (Wal_entry.t * int64) list) : unit =
  if events = [] then ()
  else begin
    Mutex.lock t.lock;
    List.iter (fun (entry, wal_offset) ->
      let event = { entry; wal_offset = unbox_int64 wal_offset } in
      t.incoming <- event :: t.incoming;
      t.count <- t.count + 1
    ) events;
    Mutex.unlock t.lock
  end

(* Query events for a stream from the buffer *)
let query_stream t ~stream_id ?after_hlc ?(limit=1000) () : Sharded_store.event_record list =
  Mutex.lock t.lock;
  let events = match Hashtbl.find_opt t.by_stream stream_id with
    | Some events -> List.rev events  (* Events stored newest-first, reverse for oldest-first *)
    | None -> []
  in
  let filtered = match after_hlc with
    | Some hlc -> List.filter (fun e -> Hlc.gt e.entry.Wal_entry.hlc hlc) events
    | None -> events
  in
  let limited =
    let rec take n acc = function
      | [] -> List.rev acc
      | _ when n <= 0 -> List.rev acc
      | x :: xs -> take (n - 1) (x :: acc) xs
    in
    take limit [] filtered
  in
  let result = List.map (fun e -> Wal_entry.to_event_record e.entry) limited in
  Mutex.unlock t.lock;
  result

(* Get all buffered events for a stream *)
let get_stream_events t ~stream_id : buffered_event list =
  Mutex.lock t.lock;
  let result = match Hashtbl.find_opt t.by_stream stream_id with
    | Some events -> events
    | None -> []
  in
  Mutex.unlock t.lock;
  result

(* Get the latest HLC for a stream from the buffer *)
let get_stream_head t ~stream_id : Hlc.t option =
  Mutex.lock t.lock;
  let result = match Hashtbl.find_opt t.by_stream stream_id with
    | Some (first :: _) -> Some first.entry.Wal_entry.hlc  (* Events stored newest-first *)
    | Some [] -> None
    | None -> None
  in
  Mutex.unlock t.lock;
  result

(* Get events ready for RocksDB flush (up to a limit).
   Returns events in oldest-first order. Events are dequeued from the
   two-list queue so they won't be drained again.

   Key optimization: drain_ready is ONLY accessed by the flush thread,
   so the expensive List.rev and take happen OUTSIDE the lock. The lock
   is only held briefly to swap incoming → local and update count. *)
let drain_up_to t ~limit : buffered_event list =
  (* Phase 1: If drain_ready is empty, atomically swap incoming (brief lock) *)
  if t.drain_ready = [] then begin
    Mutex.lock t.lock;
    let swapped = t.incoming in
    t.incoming <- [];
    Mutex.unlock t.lock;
    (* Reverse OUTSIDE the lock — only flush thread uses drain_ready *)
    if swapped != [] then
      t.drain_ready <- List.rev swapped
  end;
  (* Phase 2: Take from drain_ready — no lock needed, flush-thread-private *)
  let rec take n cnt acc = function
    | [] -> (List.rev acc, [], cnt)
    | rest when n <= 0 -> (List.rev acc, rest, cnt)
    | x :: xs -> take (n - 1) (cnt + 1) (x :: acc) xs
  in
  let (taken, remaining, taken_count) = take limit 0 [] t.drain_ready in
  t.drain_ready <- remaining;
  (* Phase 3: Update count (brief lock) *)
  if taken_count > 0 then begin
    Mutex.lock t.lock;
    t.count <- t.count - taken_count;
    Mutex.unlock t.lock
  end;
  taken

(* Mark events as flushed to RocksDB up to given HLC.
   Events are already dequeued from incoming/drain_ready by drain_up_to.
   Lazily cleans by_stream every N calls to avoid holding the lock for
   O(buffer_size) on every flush cycle. *)
let mark_flushed t ~up_to_hlc : int =
  Mutex.lock t.lock;
  t.flushed_up_to <- Some up_to_hlc;
  t.cleanup_counter <- t.cleanup_counter + 1;
  (* Clean by_stream periodically — every 20 flush cycles *)
  let removed =
    if t.cleanup_counter >= 20 then begin
      t.cleanup_counter <- 0;
      let removed = ref 0 in
      Hashtbl.filter_map_inplace (fun _stream_id events ->
        let old_len = List.length events in
        let remaining = List.filter (fun e ->
          Hlc.gt e.entry.Wal_entry.hlc up_to_hlc
        ) events in
        removed := !removed + (old_len - List.length remaining);
        if remaining = [] then None else Some remaining
      ) t.by_stream;
      !removed
    end else
      0
  in
  Mutex.unlock t.lock;
  removed

(* Get the HLC up to which events have been flushed *)
let flushed_up_to t : Hlc.t option =
  Mutex.lock t.lock;
  let result = t.flushed_up_to in
  Mutex.unlock t.lock;
  result

(* Get buffer statistics *)
let stats t : (string * int) list =
  Mutex.lock t.lock;
  let result = [
    ("buffered_events", t.count);
    ("buffered_streams", Hashtbl.length t.by_stream);
  ] in
  Mutex.unlock t.lock;
  result

(* Clear the buffer (e.g., after full flush) *)
let clear t : unit =
  Mutex.lock t.lock;
  Hashtbl.clear t.by_stream;
  t.incoming <- [];
  t.drain_ready <- [];
  t.count <- 0;
  Mutex.unlock t.lock

(* Batch lookup: find payloads for specific HLCs in a single pass.
   Takes an array of HLC int64 keys, returns matching payloads.
   Missing entries are left as Bytes.empty. *)
let lookup_payloads_by_hlc t ~stream_id (hlc_keys : int64 array) (results : bytes array) : unit =
  let n = Array.length hlc_keys in
  if n = 0 then ()
  else begin
    Mutex.lock t.lock;
    (* Build a set of wanted HLCs for O(1) lookup *)
    let wanted = Hashtbl.create n in
    for i = 0 to n - 1 do
      Hashtbl.replace wanted hlc_keys.(i) i
    done;
    let remaining = ref n in
    (* Single pass through the stream's events *)
    (match Hashtbl.find_opt t.by_stream stream_id with
     | None -> ()
     | Some events ->
       let rec scan = function
         | [] -> ()
         | _ when !remaining = 0 -> ()
         | ev :: rest ->
           let hlc_i64 = Hlc.to_int64 ev.entry.Wal_entry.hlc in
           (match Hashtbl.find_opt wanted hlc_i64 with
            | Some idx ->
              results.(idx) <- ev.entry.Wal_entry.payload;
              Hashtbl.remove wanted hlc_i64;
              decr remaining
            | None -> ());
           scan rest
       in
       scan events);
    Mutex.unlock t.lock
  end

(* Check if buffer is empty *)
let is_empty t : bool =
  Mutex.lock t.lock;
  let result = t.count = 0 in
  Mutex.unlock t.lock;
  result

(* Get total buffered event count *)
let count t : int =
  Mutex.lock t.lock;
  let result = t.count in
  Mutex.unlock t.lock;
  result
