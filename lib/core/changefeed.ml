(** Changefeed - Subscribe to event streams with checkpointing

    Provides a consumer API for reading events from the WAL with:
    - At-least-once delivery semantics
    - Checkpointing for resume after failure
    - Filtering by stream patterns
    - Resolved timestamp integration for consistency

    Usage:
      let feed = Changefeed.create ~store ~start:`Beginning () in
      while true do
        let batch, cursor = Changefeed.poll feed ~timeout_ms:1000 in
        process_events batch;
        Changefeed.commit feed cursor
      done
*)

(** Stream filter patterns *)
type filter =
  | AllStreams
  | StreamPrefix of string
  | StreamPattern of string  (* glob-style: "order-*", "user-?-events" *)
  | StreamSet of string list
  | StreamPredicate of (string -> bool)

(** Starting position for subscription *)
type start_position =
  | Beginning           (* From the start of the log *)
  | End                 (* From now, only new events *)
  | AtHlc of Hlc.t      (* From specific HLC *)
  | AtCheckpoint of string  (* Resume from named checkpoint *)

(** Cursor representing position in the feed *)
type cursor = {
  hlc: Hlc.t;
  shard_positions: (int * int64) list;  (* shard_id -> WAL offset *)
}

(** Checkpoint storage interface *)
module type CHECKPOINT_STORE = sig
  type t
  val load : t -> name:string -> cursor option
  val save : t -> name:string -> cursor -> unit
  val delete : t -> name:string -> unit
end

(** In-memory checkpoint store (for testing) *)
module MemoryCheckpointStore = struct
  type t = (string, cursor) Hashtbl.t

  let create () : t = Hashtbl.create 16

  let load t ~name = Hashtbl.find_opt t name

  let save t ~name cursor = Hashtbl.replace t name cursor

  let delete t ~name = Hashtbl.remove t name
end

(** File-based checkpoint store *)
module FileCheckpointStore = struct
  type t = { dir: string; lock: Mutex.t }

  let create ~dir =
    (try Unix.mkdir dir 0o755 with Unix.Unix_error (Unix.EEXIST, _, _) -> ());
    { dir; lock = Mutex.create () }

  let checkpoint_path t name =
    Filename.concat t.dir (name ^ ".checkpoint")

  let load t ~name =
    Mutex.lock t.lock;
    let result =
      let path = checkpoint_path t name in
      if Sys.file_exists path then begin
        let ic = open_in_bin path in
        let len = in_channel_length ic in
        let data = Bytes.create len in
        really_input ic data 0 len;
        close_in ic;
        (* Decode: hlc (8 bytes) + num_shards (4 bytes) + shard positions *)
        let pos = ref 0 in
        let hlc_int64 = Bytes.get_int64_le data !pos in
        pos := !pos + 8;
        let node_id = 0 in  (* Will be overwritten by actual node *)
        let hlc = Hlc.of_int64 ~node_id hlc_int64 in
        let num_shards = Int32.to_int (Bytes.get_int32_le data !pos) in
        pos := !pos + 4;
        let shard_positions = List.init num_shards (fun _ ->
          let shard_id = Int32.to_int (Bytes.get_int32_le data !pos) in
          pos := !pos + 4;
          let offset = Bytes.get_int64_le data !pos in
          pos := !pos + 8;
          (shard_id, offset)
        ) in
        Some { hlc; shard_positions }
      end else None
    in
    Mutex.unlock t.lock;
    result

  let save t ~name cursor =
    Mutex.lock t.lock;
    let path = checkpoint_path t name in
    let num_shards = List.length cursor.shard_positions in
    let buf = Bytes.create (8 + 4 + num_shards * 12) in
    Bytes.set_int64_le buf 0 (Hlc.to_int64 cursor.hlc);
    Bytes.set_int32_le buf 8 (Int32.of_int num_shards);
    let pos = ref 12 in
    List.iter (fun (shard_id, offset) ->
      Bytes.set_int32_le buf !pos (Int32.of_int shard_id);
      pos := !pos + 4;
      Bytes.set_int64_le buf !pos offset;
      pos := !pos + 8
    ) cursor.shard_positions;
    let oc = open_out_bin path in
    output_bytes oc buf;
    close_out oc;
    Mutex.unlock t.lock

  let delete t ~name =
    Mutex.lock t.lock;
    let path = checkpoint_path t name in
    (try Unix.unlink path with _ -> ());
    Mutex.unlock t.lock
end

(** Changefeed subscription *)
type 'store t = {
  name: string;
  filter: filter;
  mutable position: cursor;
  resolved_tracker: Resolved.t option;
  checkpoint_store: 'store;
  checkpoint_interval: int;  (* Commit every N batches *)
  mutable batches_since_checkpoint: int;
  mutable closed: bool;
  lock: Mutex.t;
}

(** Check if stream matches filter *)
let matches_filter filter stream_id =
  match filter with
  | AllStreams -> true
  | StreamPrefix prefix -> String.length stream_id >= String.length prefix &&
      String.sub stream_id 0 (String.length prefix) = prefix
  | StreamPattern pattern ->
      (* Simple glob matching: * matches any sequence, ? matches one char *)
      let rec match_pattern pi si =
        if pi >= String.length pattern then si >= String.length stream_id
        else if si >= String.length stream_id then
          pi >= String.length pattern ||
          (pattern.[pi] = '*' && match_pattern (pi + 1) si)
        else match pattern.[pi] with
          | '*' ->
              match_pattern (pi + 1) si ||  (* * matches empty *)
              match_pattern pi (si + 1)     (* * matches one more char *)
          | '?' -> match_pattern (pi + 1) (si + 1)
          | c -> c = stream_id.[si] && match_pattern (pi + 1) (si + 1)
      in
      match_pattern 0 0
  | StreamSet set -> List.mem stream_id set
  | StreamPredicate pred -> pred stream_id

(** Create initial cursor *)
let initial_cursor ~node_id ~num_shards start =
  let hlc = match start with
    | Beginning -> Hlc.create ~node_id
    | End -> Hlc.create ~node_id  (* Will be updated to current *)
    | AtHlc hlc -> hlc
    | AtCheckpoint _ -> Hlc.create ~node_id  (* Will be loaded *)
  in
  {
    hlc;
    shard_positions = List.init num_shards (fun i -> (i, 0L));
  }

(** Create a changefeed subscription *)
let create (type s) ~name ~(checkpoint_store : s)
    ?(filter=AllStreams)
    ?(start=Beginning)
    ?(checkpoint_interval=100)
    ?(resolved_tracker=None)
    ~node_id ~num_shards
    () : s t =
  let position = match start with
    | AtCheckpoint checkpoint_name ->
        let module CS = (val (Obj.magic checkpoint_store : (module CHECKPOINT_STORE with type t = s))) in
        (match CS.load checkpoint_store ~name:checkpoint_name with
         | Some cursor -> cursor
         | None -> initial_cursor ~node_id ~num_shards Beginning)
    | _ -> initial_cursor ~node_id ~num_shards start
  in
  {
    name;
    filter;
    position;
    resolved_tracker;
    checkpoint_store;
    checkpoint_interval;
    batches_since_checkpoint = 0;
    closed = false;
    lock = Mutex.create ();
  }

(** Poll for next batch of events from WAL segments *)
let poll_from_segments t ~wal_dir ~timeout_ms ~max_batch_size =
  if t.closed then ([], t.position)
  else begin
    Mutex.lock t.lock;
    let start_time = Unix.gettimeofday () in
    let deadline = start_time +. (float_of_int timeout_ms /. 1000.0) in

    (* Collect events from all shards *)
    let events = ref [] in
    let new_shard_positions = ref t.position.shard_positions in
    let max_hlc = ref t.position.hlc in

    (* Scan WAL segments for each shard *)
    List.iter (fun (shard_id, _offset) ->
      let shard_dir = Filename.concat wal_dir (Printf.sprintf "shard-%d" shard_id) in
      if Sys.file_exists shard_dir && Sys.is_directory shard_dir then begin
        let segments = Sys.readdir shard_dir
          |> Array.to_list
          |> List.filter (fun f -> Filename.check_suffix f ".log")
          |> List.sort String.compare in

        List.iter (fun segment_file ->
          if List.length !events < max_batch_size then begin
            let segment_path = Filename.concat shard_dir segment_file in
            let segment = Wal_segment.open_for_read ~path:segment_path in
            Wal_segment.iter segment (fun entry _offset ->
              if List.length !events < max_batch_size &&
                 Hlc.gt entry.Wal_entry.hlc t.position.hlc &&
                 matches_filter t.filter entry.Wal_entry.stream_id then begin
                events := entry :: !events;
                if Hlc.gt entry.Wal_entry.hlc !max_hlc then
                  max_hlc := entry.Wal_entry.hlc
              end;
              true  (* continue iterating *)
            );
            Wal_segment.close segment
          end
        ) segments
      end
    ) t.position.shard_positions;

    (* Sort by HLC *)
    let sorted_events = List.sort (fun a b ->
      if Hlc.lt a.Wal_entry.hlc b.Wal_entry.hlc then -1
      else if Hlc.gt a.Wal_entry.hlc b.Wal_entry.hlc then 1
      else 0
    ) !events in

    (* If no events and timeout not reached, wait *)
    let final_events =
      if sorted_events = [] && Unix.gettimeofday () < deadline then begin
        Mutex.unlock t.lock;
        Thread.delay (min 0.01 (deadline -. Unix.gettimeofday ()));
        Mutex.lock t.lock;
        []  (* Return empty, caller can poll again *)
      end else sorted_events
    in

    let new_cursor = {
      hlc = !max_hlc;
      shard_positions = !new_shard_positions;
    } in

    Mutex.unlock t.lock;
    (final_events, new_cursor)
  end

(** Poll for events from in-memory buffer (for recent writes) *)
let poll_from_buffer t ~buffer ~timeout_ms ~max_batch_size =
  if t.closed then ([], t.position)
  else begin
    Mutex.lock t.lock;

    (* Get events from buffer after our position *)
    let all_buffered = Wal_buffer.drain_up_to buffer ~limit:max_batch_size in
    let filtered = List.filter (fun evt ->
      Hlc.gt evt.Wal_buffer.entry.Wal_entry.hlc t.position.hlc &&
      matches_filter t.filter evt.Wal_buffer.entry.Wal_entry.stream_id
    ) all_buffered in

    let events = List.map (fun evt -> evt.Wal_buffer.entry) filtered in

    let max_hlc = List.fold_left (fun acc entry ->
      if Hlc.gt entry.Wal_entry.hlc acc then entry.Wal_entry.hlc else acc
    ) t.position.hlc events in

    let new_cursor = { t.position with hlc = max_hlc } in

    (* If no events, wait a bit *)
    if events = [] then begin
      Mutex.unlock t.lock;
      Thread.delay (float_of_int timeout_ms /. 1000.0 /. 10.0);
      ([], t.position)
    end else begin
      Mutex.unlock t.lock;
      (events, new_cursor)
    end
  end

(** Commit processed position *)
let commit (type s) (t : s t) cursor =
  Mutex.lock t.lock;
  t.position <- cursor;
  t.batches_since_checkpoint <- t.batches_since_checkpoint + 1;
  Mutex.unlock t.lock

(** Save checkpoint to store *)
let checkpoint (type s) (t : s t) (module CS : CHECKPOINT_STORE with type t = s) =
  Mutex.lock t.lock;
  CS.save t.checkpoint_store ~name:t.name t.position;
  t.batches_since_checkpoint <- 0;
  Mutex.unlock t.lock

(** Get current position *)
let position t =
  Mutex.lock t.lock;
  let p = t.position in
  Mutex.unlock t.lock;
  p

(** Get resolved timestamp if available *)
let resolved t =
  match t.resolved_tracker with
  | Some tracker -> Some (Resolved.get_global_resolved tracker)
  | None -> None

(** Check if caught up to resolved timestamp *)
let is_caught_up t =
  match t.resolved_tracker with
  | Some tracker ->
      let resolved = Resolved.get_global_resolved tracker in
      Hlc.gt t.position.hlc resolved || Hlc.equal t.position.hlc resolved
  | None -> false  (* Unknown without resolved tracker *)

(** Wait until caught up to resolved timestamp *)
let wait_until_caught_up t ~timeout_ms =
  match t.resolved_tracker with
  | Some tracker ->
      let target = Resolved.get_global_resolved tracker in
      let deadline = Unix.gettimeofday () +. (float_of_int timeout_ms /. 1000.0) in
      let rec wait () =
        if Hlc.gt t.position.hlc target || Hlc.equal t.position.hlc target then true
        else if Unix.gettimeofday () >= deadline then false
        else begin
          Thread.delay 0.001;
          wait ()
        end
      in
      wait ()
  | None -> true  (* No tracker, assume caught up *)

(** Close the changefeed *)
let close t =
  Mutex.lock t.lock;
  t.closed <- true;
  Mutex.unlock t.lock

(** Get lag behind resolved timestamp in HLC ticks *)
let lag t =
  match t.resolved_tracker with
  | Some tracker ->
      let resolved = Resolved.get_global_resolved tracker in
      let resolved_ts = Hlc.to_int64 resolved in
      let position_ts = Hlc.to_int64 t.position.hlc in
      Int64.sub resolved_ts position_ts
  | None -> 0L

(** Statistics *)
let stats t =
  Mutex.lock t.lock;
  let result = [
    ("name", 0);  (* Placeholder, would need string stats *)
    ("position_hlc", Hlc.to_int64 t.position.hlc |> Int64.to_int);
    ("batches_since_checkpoint", t.batches_since_checkpoint);
    ("closed", if t.closed then 1 else 0);
    ("lag", Int64.to_int (lag t));
  ] in
  Mutex.unlock t.lock;
  result
