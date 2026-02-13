(** Sequential offset counter for Kafka compatibility.

    Kafka clients expect sequential int64 offsets per partition.
    This module provides monotonic counters with periodic persistence.

    Per-stream files:
      {path}/{stream_id}.meta  — 8 bytes: end_offset (little-endian int64)
*)

type stream_state = {
  mutable end_offset: int64;
  meta_path: string;
}

type t = {
  path: string;
  lock: Mutex.t;
  streams: (string, stream_state) Hashtbl.t;
  mutable needs_meta_sync: bool;
}

(* --- Directory helpers --- *)

let rec mkdir_p path =
  if path <> "" && path <> "/" && not (Sys.file_exists path) then begin
    mkdir_p (Filename.dirname path);
    (try Unix.mkdir path 0o755 with Unix.Unix_error (Unix.EEXIST, _, _) -> ())
  end

(* --- Metadata persistence --- *)

let write_meta path end_offset =
  let buf = Bytes.create 8 in
  Bytes.set_int64_le buf 0 end_offset;
  let fd = Unix.openfile path [Unix.O_WRONLY; Unix.O_CREAT; Unix.O_TRUNC] 0o644 in
  ignore (Unix.write fd buf 0 8);
  Unix.close fd

let read_meta path =
  if Sys.file_exists path then begin
    let fd = Unix.openfile path [Unix.O_RDONLY] 0 in
    let buf = Bytes.create 8 in
    let n = Unix.read fd buf 0 8 in
    Unix.close fd;
    if n = 8 then Bytes.get_int64_le buf 0
    else 0L
  end else 0L

(* --- Load / create stream state --- *)

let load_stream_state path stream_id =
  let meta_path = Filename.concat path (stream_id ^ ".meta") in
  let end_offset = read_meta meta_path in
  { end_offset; meta_path }

(* --- Create / open --- *)

let create ~path =
  mkdir_p path;
  { path;
    lock = Mutex.create ();
    streams = Hashtbl.create 16;
    needs_meta_sync = false;
  }

let get_stream t stream_id =
  match Hashtbl.find_opt t.streams stream_id with
  | Some s -> s
  | None ->
    let s = load_stream_state t.path stream_id in
    Hashtbl.replace t.streams stream_id s;
    s

let close t =
  Hashtbl.iter (fun _stream_id st ->
    write_meta st.meta_path st.end_offset
  ) t.streams

(* --- Read current offsets --- *)

let log_end_offset t ~stream_id =
  Mutex.lock t.lock;
  let st = get_stream t stream_id in
  let v = st.end_offset in
  Mutex.unlock t.lock;
  v

let log_start_offset _t ~stream_id:_ =
  0L  (* Always 0 for now — we don't compact *)

(* Set end offset directly — used by followers to advance offset
   without assigning new ones (replicated data comes with pre-assigned offsets) *)
let set_end_offset t ~stream_id ~offset =
  Mutex.lock t.lock;
  let st = get_stream t stream_id in
  if offset > st.end_offset then begin
    st.end_offset <- offset;
    t.needs_meta_sync <- true
  end;
  Mutex.unlock t.lock

(* --- Assign offsets for N records --- *)

let assign_offsets t ~stream_id ~count =
  Mutex.lock t.lock;
  let st = get_stream t stream_id in
  let base_offset = st.end_offset in
  st.end_offset <- Int64.add base_offset (Int64.of_int count);
  t.needs_meta_sync <- true;
  Mutex.unlock t.lock;
  base_offset

(* --- ListOffsets: find offset for a given timestamp --- *)

let offset_for_timestamp t ~stream_id timestamp_ms =
  if timestamp_ms = (-1L) then
    Some (log_end_offset t ~stream_id)
  else if timestamp_ms = (-2L) then
    Some (log_start_offset t ~stream_id)
  else
    None  (* No timestamp index — only earliest/latest supported *)

(* --- Periodic sync (call from server event loop) --- *)

let maybe_flush t =
  if t.needs_meta_sync then begin
    Mutex.lock t.lock;
    if t.needs_meta_sync then begin
      Hashtbl.iter (fun _stream_id st ->
        write_meta st.meta_path st.end_offset
      ) t.streams;
      t.needs_meta_sync <- false
    end;
    Mutex.unlock t.lock
  end
