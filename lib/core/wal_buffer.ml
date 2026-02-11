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
  (* all events ordered by HLC for global queries *)
  mutable all_events: buffered_event list;
  (* HLC of last event flushed to RocksDB *)
  mutable flushed_up_to: Hlc.t option;
  (* total buffered events count *)
  mutable count: int;
  lock: Mutex.t;
}

(* Create an empty buffer *)
let create () : t = {
  by_stream = Hashtbl.create 256;
  all_events = [];
  flushed_up_to = None;
  count = 0;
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

  (* Add to global list - prepend *)
  t.all_events <- event :: t.all_events;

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
      t.all_events <- event :: t.all_events;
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

(* Get events ready for RocksDB flush (up to a limit) *)
let drain_up_to t ~limit : buffered_event list =
  Mutex.lock t.lock;
  let rec take n acc = function
    | [] -> List.rev acc
    | _ when n <= 0 -> List.rev acc
    | x :: xs -> take (n - 1) (x :: acc) xs
  in
  let to_flush = take limit [] t.all_events in
  (* Don't remove yet - wait for mark_flushed *)
  Mutex.unlock t.lock;
  to_flush

(* Mark events as flushed to RocksDB up to given HLC *)
let mark_flushed t ~up_to_hlc : int =
  Mutex.lock t.lock;

  (* Remove flushed events from all_events *)
  let old_count = List.length t.all_events in
  t.all_events <- List.filter (fun e ->
    Hlc.gt e.entry.Wal_entry.hlc up_to_hlc
  ) t.all_events;
  let removed = old_count - List.length t.all_events in

  (* Remove flushed events from stream indexes *)
  Hashtbl.filter_map_inplace (fun _stream_id events ->
    let remaining = List.filter (fun e ->
      Hlc.gt e.entry.Wal_entry.hlc up_to_hlc
    ) events in
    if remaining = [] then None else Some remaining
  ) t.by_stream;

  t.flushed_up_to <- Some up_to_hlc;
  t.count <- t.count - removed;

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
  t.all_events <- [];
  t.count <- 0;
  Mutex.unlock t.lock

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
