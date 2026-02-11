(** WAL Segment - Single append-only segment file management

    Segment files are named: wal-{shard_id}-{first_hlc_hex}.log

    A segment contains sequential WAL entries and can be:
    - Active: accepting appends
    - Sealed: no more writes, ready for archival/cleanup
*)

(* Segment state *)
type state =
  | Active
  | Sealed

type t = {
  path: string;
  shard_id: int;
  first_hlc: Hlc.t option;           (* HLC of first entry, None if empty *)
  mutable last_hlc: Hlc.t option;    (* HLC of last entry *)
  mutable fd: Unix.file_descr option;
  mutable size: int64;               (* current file size in bytes *)
  mutable entry_count: int;          (* number of entries *)
  mutable state: state;
  lock: Mutex.t;
}

(* Configuration *)
let default_max_segment_bytes = Int64.mul (Int64.mul 64L 1024L) 1024L  (* 64MB *)

(* Generate segment filename *)
let segment_filename ~shard_id ~first_hlc =
  Printf.sprintf "wal-%04d-%s.log" shard_id (Hlc.to_hex first_hlc)

(* Parse segment info from filename *)
let parse_filename filename =
  try
    Scanf.sscanf filename "wal-%d-%s" (fun shard_id rest ->
      let hlc_hex = String.sub rest 0 16 in
      let hlc = Hlc.of_hex hlc_hex in
      Some (shard_id, hlc)
    )
  with _ -> None

(* Create a new segment file *)
let create ~dir ~shard_id ~first_hlc : t =
  let filename = segment_filename ~shard_id ~first_hlc in
  let path = Filename.concat dir filename in
  let fd = Unix.openfile path [Unix.O_WRONLY; Unix.O_CREAT; Unix.O_EXCL] 0o644 in
  {
    path;
    shard_id;
    first_hlc = Some first_hlc;
    last_hlc = None;
    fd = Some fd;
    size = 0L;
    entry_count = 0;
    state = Active;
    lock = Mutex.create ();
  }

(* Open an existing segment for reading *)
let open_for_read ~path : t =
  let filename = Filename.basename path in
  let (shard_id, first_hlc) = match parse_filename filename with
    | Some (s, h) -> (s, Some h)
    | None -> (0, None)
  in
  let fd = Unix.openfile path [Unix.O_RDONLY] 0 in
  let stats = Unix.fstat fd in
  {
    path;
    shard_id;
    first_hlc;
    last_hlc = None;  (* will be set after scanning *)
    fd = Some fd;
    size = Int64.of_int stats.Unix.st_size;
    entry_count = 0;  (* will be set after scanning *)
    state = Sealed;   (* opened for read = sealed *)
    lock = Mutex.create ();
  }

(* Open an existing segment for append (recovery) *)
let open_for_append ~path : t =
  let filename = Filename.basename path in
  let (shard_id, first_hlc) = match parse_filename filename with
    | Some (s, h) -> (s, Some h)
    | None -> (0, None)
  in
  let fd = Unix.openfile path [Unix.O_WRONLY; Unix.O_APPEND] 0o644 in
  let stats = Unix.fstat fd in
  {
    path;
    shard_id;
    first_hlc;
    last_hlc = None;
    fd = Some fd;
    size = Int64.of_int stats.Unix.st_size;
    entry_count = 0;
    state = Active;
    lock = Mutex.create ();
  }

(* Internal: ensure fd is open for writing *)
let ensure_write_fd t =
  match t.fd with
  | Some fd -> fd
  | None -> failwith "Segment file not open for writing"

(* Internal: ensure fd is open for reading *)
let ensure_read_fd t =
  match t.fd with
  | Some fd -> fd
  | None -> failwith "Segment file not open for reading"

(* Append an entry, returns byte offset where it was written *)
let append t (entry : Wal_entry.t) : int64 =
  Mutex.lock t.lock;
  match t.state with
  | Sealed ->
      Mutex.unlock t.lock;
      failwith "Cannot append to sealed segment"
  | Active ->
      let fd = ensure_write_fd t in
      let offset = t.size in
      let data = Wal_entry.encode entry in
      let data_str = Bytes.to_string data in
      let written = Unix.write_substring fd data_str 0 (String.length data_str) in
      if written <> String.length data_str then begin
        Mutex.unlock t.lock;
        failwith "Short write to WAL segment"
      end;
      t.size <- Int64.add t.size (Int64.of_int written);
      t.entry_count <- t.entry_count + 1;
      t.last_hlc <- Some entry.hlc;
      Mutex.unlock t.lock;
      offset

(* Append multiple entries atomically (as a single write) *)
let append_batch t (entries : Wal_entry.t list) : int64 list =
  Mutex.lock t.lock;
  match t.state with
  | Sealed ->
      Mutex.unlock t.lock;
      failwith "Cannot append to sealed segment"
  | Active ->
      let fd = ensure_write_fd t in

      (* Pre-calculate total size, then encode directly into one buffer *)
      let total_size = List.fold_left (fun acc e ->
        acc + Wal_entry.encoded_size e
      ) 0 entries in
      let buf = Bytes.create total_size in
      let offsets = ref [] in
      let _ = List.fold_left (fun pos entry ->
        offsets := Int64.add t.size (Int64.of_int pos) :: !offsets;
        let written = Wal_entry.encode_into entry buf pos in
        pos + written
      ) 0 entries in

      let data_str = Bytes.to_string buf in
      let written = Unix.write_substring fd data_str 0 (String.length data_str) in
      if written <> String.length data_str then begin
        Mutex.unlock t.lock;
        failwith "Short write to WAL segment"
      end;

      t.size <- Int64.add t.size (Int64.of_int written);
      t.entry_count <- t.entry_count + List.length entries;
      (match entries with
       | [] -> ()
       | _ -> t.last_hlc <- Some (List.hd (List.rev entries)).hlc);

      Mutex.unlock t.lock;
      List.rev !offsets

(* Sync the segment to disk *)
type sync_mode = Fsync | Fdatasync | None_

let sync t mode =
  Mutex.lock t.lock;
  (match t.fd, mode with
   | Some fd, Fsync -> Unix.fsync fd
   | Some fd, Fdatasync ->
       (* OCaml doesn't have fdatasync directly, use fsync *)
       Unix.fsync fd
   | Some _, None_ -> ()
   | None, _ -> ());
  Mutex.unlock t.lock

(* Seal the segment - no more writes allowed *)
let seal t =
  Mutex.lock t.lock;
  t.state <- Sealed;
  (match t.fd with
   | Some fd ->
       Unix.fsync fd;  (* ensure all data is persisted *)
       Unix.close fd;
       t.fd <- None
   | None -> ());
  Mutex.unlock t.lock

(* Close the segment *)
let close t =
  Mutex.lock t.lock;
  (match t.fd with
   | Some fd -> Unix.close fd; t.fd <- None
   | None -> ());
  Mutex.unlock t.lock

(* Iterate over entries in the segment *)
type iter_result =
  | Entry of Wal_entry.t * int64  (* entry and offset *)
  | EndOfSegment
  | Error of string * int64       (* error message and offset *)

let iter ?(node_id=0) t (f : Wal_entry.t -> int64 -> bool) : unit =
  (* Open for reading if needed *)
  let fd = match t.fd with
    | Some fd -> fd
    | None ->
        let fd = Unix.openfile t.path [Unix.O_RDONLY] 0 in
        t.fd <- Some fd;
        fd
  in

  (* Seek to beginning *)
  let _ = Unix.lseek fd 0 Unix.SEEK_SET in

  (* Read in chunks and decode *)
  let chunk_size = 64 * 1024 in  (* 64KB read buffer *)
  let buf = Bytes.create chunk_size in
  let acc = Buffer.create chunk_size in
  let offset = ref 0L in
  let continue = ref true in

  while !continue do
    let n = Unix.read fd buf 0 chunk_size in
    if n = 0 then
      continue := false
    else begin
      Buffer.add_subbytes acc buf 0 n;
      let data = Buffer.to_bytes acc in
      let data_offset = ref 0 in

      let rec decode_loop () =
        match Wal_entry.decode ~node_id data ~offset:!data_offset with
        | Wal_entry.Ok (entry, consumed) ->
            let entry_offset = !offset in
            offset := Int64.add !offset (Int64.of_int consumed);
            data_offset := !data_offset + consumed;
            if f entry entry_offset then
              decode_loop ()
            else
              continue := false
        | Wal_entry.Incomplete ->
            (* Keep remaining data for next read *)
            let remaining = Bytes.length data - !data_offset in
            Buffer.reset acc;
            if remaining > 0 then
              Buffer.add_subbytes acc data !data_offset remaining
        | Wal_entry.Corrupted msg ->
            (* Stop on corruption *)
            Printf.eprintf "WAL corruption at offset %Ld: %s\n" !offset msg;
            continue := false
      in
      decode_loop ()
    end
  done

(* Scan segment to find last valid entry (for recovery) *)
let scan_to_end ?(node_id=0) t : Wal_entry.t option =
  let last = ref None in
  iter ~node_id t (fun entry _offset ->
    last := Some entry;
    true  (* continue *)
  );
  !last

(* Get segment info *)
let path t = t.path
let shard_id t = t.shard_id
let first_hlc t = t.first_hlc
let last_hlc t = t.last_hlc
let size t = t.size
let entry_count t = t.entry_count
let is_sealed t = t.state = Sealed
let is_active t = t.state = Active

(* List all segment files in a directory *)
let list_segments ~dir ~shard_id : string list =
  if Sys.file_exists dir && Sys.is_directory dir then
    Sys.readdir dir
    |> Array.to_list
    |> List.filter (fun f ->
        match parse_filename f with
        | Some (s, _) -> s = shard_id
        | None -> false)
    |> List.sort String.compare
    |> List.map (Filename.concat dir)
  else
    []

(* Find segments after a given HLC *)
let segments_after ~dir ~shard_id ~after_hlc : string list =
  list_segments ~dir ~shard_id
  |> List.filter (fun path ->
      match parse_filename (Filename.basename path) with
      | Some (_, first_hlc) -> Hlc.ge first_hlc after_hlc
      | None -> false)
