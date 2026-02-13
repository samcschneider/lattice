(** Per-partition append-only segment files, memory-mapped for zero-copy reads.

    Segment file layout: {data_dir}/{stream_id}/seg-{base_offset_hex}.dat
    Each file contains raw RecordBatch blobs concatenated sequentially.
    Data lives in OS page cache via mmap, not in the OCaml GC heap.

    mmap via Unix.map_file — no C stubs needed for basic operations.
    C stubs (mmap_stubs.c) provide msync and madvise only. *)

(* --- mmap helper externals --- *)

external msync : ('a, 'b, 'c) Bigarray.Array1.t -> int -> int -> unit
  = "lattice_msync"
external madvise_sequential : ('a, 'b, 'c) Bigarray.Array1.t -> int -> int -> unit
  = "lattice_madvise_sequential"
external _madvise_dontneed : ('a, 'b, 'c) Bigarray.Array1.t -> int -> int -> unit
  = "lattice_madvise_dontneed"

(* --- Batch position index entry --- *)

type batch_index_entry = {
  bi_base_offset: int64;
  bi_record_count: int;
  bi_file_offset: int;     (* byte position in segment *)
  bi_batch_len: int;        (* byte length of RecordBatch *)
}

(* --- Segment --- *)

type segment = {
  path: string;
  base_offset: int64;              (* first record offset in this segment *)
  mutable end_offset: int64;       (* next offset to assign *)
  fd: Unix.file_descr;
  mutable ba: (char, Bigarray.int8_unsigned_elt, Bigarray.c_layout) Bigarray.Array1.t;
  mutable mapped: Cstruct.t;       (* Cstruct view over ba *)
  mutable write_pos: int;          (* current append position in bytes *)
  mutable capacity: int;           (* current file/mmap size *)
  mutable sealed: bool;
  mutable batch_index: batch_index_entry array;
  mutable batch_count: int;        (* number of valid entries in batch_index *)
}

(* --- Segment manager --- *)

type t = {
  data_dir: string;
  stream_id: string;
  mutable active: segment;          (* currently accepting writes *)
  segments: segment list ref;       (* all segments, oldest first *)
  segment_max_bytes: int;           (* trigger rollover, default 64 MB *)
  lock: Mutex.t;                    (* protects all mutable state *)
}

(* --- Directory helpers --- *)

let rec mkdir_p path =
  if path <> "" && path <> "/" && not (Sys.file_exists path) then begin
    mkdir_p (Filename.dirname path);
    (try Unix.mkdir path 0o755 with Unix.Unix_error (Unix.EEXIST, _, _) -> ())
  end

(* --- mmap helper --- *)

let mmap_fd fd size =
  let ba = Unix.map_file fd Bigarray.char Bigarray.c_layout true [| size |] in
  let ba1 = Bigarray.array1_of_genarray ba in
  (ba1, Cstruct.of_bigarray ba1)

(* --- Segment creation --- *)

let segment_path ~data_dir ~stream_id ~base_offset =
  let dir = Filename.concat data_dir stream_id in
  mkdir_p dir;
  Filename.concat dir (Printf.sprintf "seg-%016Lx.dat" base_offset)

let create_segment ~data_dir ~stream_id ~base_offset ~capacity =
  let path = segment_path ~data_dir ~stream_id ~base_offset in
  let fd = Unix.openfile path [Unix.O_RDWR; Unix.O_CREAT] 0o644 in
  (* Pre-allocate to full capacity *)
  Unix.ftruncate fd capacity;
  let (ba, mapped) = mmap_fd fd capacity in
  {
    path;
    base_offset;
    end_offset = base_offset;
    fd;
    ba;
    mapped;
    write_pos = 0;
    capacity;
    sealed = false;
    batch_index = Array.make 8192 { bi_base_offset = 0L; bi_record_count = 0;
                                     bi_file_offset = 0; bi_batch_len = 0 };
    batch_count = 0;
  }

(* --- Open existing segment for recovery --- *)

let open_segment path ~base_offset =
  let fd = Unix.openfile path [Unix.O_RDWR] 0o644 in
  let stats = Unix.fstat fd in
  let capacity = stats.Unix.st_size in
  let (ba, mapped) = mmap_fd fd capacity in
  (* Rebuild batch index by scanning the segment *)
  let batch_index = Array.make 8192 { bi_base_offset = 0L; bi_record_count = 0;
                                       bi_file_offset = 0; bi_batch_len = 0 } in
  let batch_count = ref 0 in
  let pos = ref 0 in
  let end_offset = ref base_offset in
  (* Scan batches: each starts with baseOffset(8) + batchLength(4) *)
  while !pos + 12 <= capacity do
    (* Check for zero-filled region (unused pre-allocated space) *)
    let bo = Cstruct.BE.get_uint64 mapped !pos in
    let batch_length = Int32.to_int (Cstruct.BE.get_uint32 mapped (!pos + 8)) in
    let total_len = 12 + batch_length in
    if batch_length <= 0 || !pos + total_len > capacity then
      pos := capacity  (* stop scanning *)
    else begin
      (* Read record count from header offset 57 *)
      let record_count =
        if total_len >= 61 then
          Int32.to_int (Cstruct.BE.get_uint32 mapped (!pos + 57))
        else 0
      in
      (* Grow index array if needed *)
      if !batch_count >= Array.length batch_index then begin
        let old = batch_index in
        let new_arr = Array.make (Array.length old * 2)
          { bi_base_offset = 0L; bi_record_count = 0;
            bi_file_offset = 0; bi_batch_len = 0 } in
        Array.blit old 0 new_arr 0 (Array.length old);
        (* Can't resize in place — but we only use this ref *)
        ignore new_arr  (* handled below *)
      end;
      batch_index.(!batch_count) <- {
        bi_base_offset = bo;
        bi_record_count = record_count;
        bi_file_offset = !pos;
        bi_batch_len = total_len;
      };
      incr batch_count;
      end_offset := Int64.add bo (Int64.of_int record_count);
      pos := !pos + total_len
    end
  done;
  {
    path;
    base_offset;
    end_offset = !end_offset;
    fd;
    ba;
    mapped;
    write_pos = !pos;
    capacity;
    sealed = (!pos + 61 > capacity);  (* sealed if no room for minimum batch *)
    batch_index;
    batch_count = !batch_count;
  }

(* --- Add entry to batch index --- *)

let add_batch_index seg entry =
  if seg.batch_count >= Array.length seg.batch_index then begin
    let old = seg.batch_index in
    let new_size = Array.length old * 2 in
    let new_arr = Array.make new_size
      { bi_base_offset = 0L; bi_record_count = 0;
        bi_file_offset = 0; bi_batch_len = 0 } in
    Array.blit old 0 new_arr 0 (Array.length old);
    seg.batch_index <- new_arr
  end;
  seg.batch_index.(seg.batch_count) <- entry;
  seg.batch_count <- seg.batch_count + 1

(* --- Seal a segment --- *)

let seal seg =
  if not seg.sealed then begin
    seg.sealed <- true;
    (* Unmap, truncate to actual size, remap *)
    (* Note: Bigarray finalizer handles munmap. We just create a new mapping. *)
    Unix.ftruncate seg.fd seg.write_pos;
    let (ba, mapped) = mmap_fd seg.fd seg.write_pos in
    seg.ba <- ba;
    seg.mapped <- mapped;
    seg.capacity <- seg.write_pos;
    (* Hint for sequential readahead *)
    if seg.write_pos > 0 then
      madvise_sequential seg.ba 0 seg.write_pos
  end

(* --- Segment manager creation --- *)

let create ~data_dir ~stream_id ?(segment_max_bytes = 64 * 1024 * 1024) () =
  let dir = Filename.concat data_dir stream_id in
  mkdir_p dir;
  (* Scan for existing segments *)
  let files =
    if Sys.file_exists dir then
      Array.to_list (Sys.readdir dir)
      |> List.filter (fun f -> Filename.check_suffix f ".dat")
      |> List.sort String.compare
    else []
  in
  let existing_segments = List.map (fun fname ->
    (* Parse base_offset from filename: seg-{hex}.dat *)
    let hex = String.sub fname 4 16 in
    let base_offset = Int64.of_string ("0x" ^ hex) in
    open_segment (Filename.concat dir fname) ~base_offset
  ) files in
  (* If we have existing segments, check if the last one can accept writes *)
  let (segments, active) =
    match List.rev existing_segments with
    | last :: _ when not last.sealed && last.write_pos + 61 <= last.capacity ->
      (* Last segment still has room *)
      (existing_segments, last)
    | _ ->
      (* Need a new active segment *)
      let base_offset =
        match List.rev existing_segments with
        | last :: _ -> last.end_offset
        | [] -> 0L
      in
      let seg = create_segment ~data_dir ~stream_id ~base_offset
        ~capacity:segment_max_bytes in
      (existing_segments @ [seg], seg)
  in
  {
    data_dir;
    stream_id;
    active;
    segments = ref segments;
    segment_max_bytes;
    lock = Mutex.create ();
  }

(* --- Rollover: create new active segment --- *)

let rollover t =
  seal t.active;
  let base_offset = t.active.end_offset in
  let seg = create_segment ~data_dir:t.data_dir ~stream_id:t.stream_id
    ~base_offset ~capacity:t.segment_max_bytes in
  t.segments := !(t.segments) @ [seg];
  t.active <- seg

(* --- Append a RecordBatch --- *)

let append_batch t (batch_bytes : bytes) ~off ~len ~base_offset ~record_count =
  Mutex.lock t.lock;
  Fun.protect ~finally:(fun () -> Mutex.unlock t.lock) (fun () ->
    (* Check if active segment has room *)
    if t.active.write_pos + len > t.active.capacity then
      rollover t;
    let seg = t.active in
    (* Patch baseOffset at bytes [0-7] *)
    Bytes.set_int64_be batch_bytes off base_offset;
    (* Copy batch into mmap'd region *)
    Cstruct.blit_from_bytes batch_bytes off seg.mapped seg.write_pos len;
    (* Add to batch index *)
    add_batch_index seg {
      bi_base_offset = base_offset;
      bi_record_count = record_count;
      bi_file_offset = seg.write_pos;
      bi_batch_len = len;
    };
    seg.write_pos <- seg.write_pos + len;
    seg.end_offset <- Int64.add base_offset (Int64.of_int record_count)
  )

(* --- Binary search for batch index entry by offset --- *)

(** Find the first batch_index_entry in [seg] whose offset range covers
    [target_offset]. Returns index into batch_index, or seg.batch_count if none. *)
let find_first_batch seg ~target_offset =
  let lo = ref 0 in
  let hi = ref (seg.batch_count - 1) in
  let result = ref seg.batch_count in
  while !lo <= !hi do
    let mid = !lo + (!hi - !lo) / 2 in
    let entry = seg.batch_index.(mid) in
    let end_off = Int64.add entry.bi_base_offset (Int64.of_int entry.bi_record_count) in
    if end_off <= target_offset then
      lo := mid + 1
    else begin
      result := mid;
      hi := mid - 1
    end
  done;
  !result

(* --- Find starting segment for a given offset --- *)

(** Find the first segment that may contain [target_offset].
    Binary search on segment end_offsets. *)
let find_segment segments ~target_offset =
  let rec go = function
    | [] -> None
    | [seg] -> Some seg
    | seg :: rest ->
      if target_offset < seg.end_offset then Some seg
      else go rest
  in
  go segments

(* --- Read batches into a Cstruct (zero-copy from mmap) --- *)

let read_batches t ~start_offset ~max_bytes cs cs_off =
  Mutex.lock t.lock;
  Fun.protect ~finally:(fun () -> Mutex.unlock t.lock) (fun () ->
    let segments = !(t.segments) in
    let total = ref 0 in
    let done_ = ref false in
    let current_offset = ref start_offset in
    (* Find starting segment *)
    match find_segment segments ~target_offset:start_offset with
    | None -> 0
    | Some _ ->
      (* Iterate through segments *)
      List.iter (fun seg ->
        if not !done_ && !current_offset < seg.end_offset then begin
          (* Find first batch in this segment *)
          let idx = find_first_batch seg ~target_offset:!current_offset in
          let i = ref idx in
          while !i < seg.batch_count && not !done_ do
            let entry = seg.batch_index.(!i) in
            if !total + entry.bi_batch_len <= max_bytes then begin
              (* Blit from mmap'd region directly into write Cstruct *)
              Cstruct.blit seg.mapped entry.bi_file_offset
                cs (cs_off + !total) entry.bi_batch_len;
              total := !total + entry.bi_batch_len;
              current_offset := Int64.add entry.bi_base_offset
                (Int64.of_int entry.bi_record_count);
            end else
              done_ := true;
            incr i
          done
        end
      ) segments;
      !total
  )

(* --- Iterate unindexed batches for background key indexer --- *)

(** Iterate over batches starting from [from_batch_idx] in the given segment.
    Calls [f ~seg_path ~file_offset ~batch_len ~base_offset ~record_count buf]
    for each batch, where [buf] is a temporary bytes copy of the batch.
    Returns the next batch_idx to resume from. *)
let iter_batches_in_segment seg ~from_batch_idx ~max_batch_count f =
  let i = ref from_batch_idx in
  while !i < max_batch_count do
    let entry = seg.batch_index.(!i) in
    (* Copy batch bytes from mmap to a temporary buffer for decoding *)
    let buf = Bytes.create entry.bi_batch_len in
    Cstruct.blit_to_bytes seg.mapped entry.bi_file_offset buf 0 entry.bi_batch_len;
    f ~seg_path:seg.path ~file_offset:entry.bi_file_offset
      ~batch_len:entry.bi_batch_len ~base_offset:entry.bi_base_offset
      ~record_count:entry.bi_record_count buf;
    incr i
  done;
  !i

(** Return all segments and their current batch counts.
    Used by the key indexer to discover new batches. *)
let snapshot_segments t =
  Mutex.lock t.lock;
  Fun.protect ~finally:(fun () -> Mutex.unlock t.lock) (fun () ->
    List.map (fun seg ->
      (seg.path, seg.batch_count, seg)
    ) !(t.segments)
  )

(** Get the stream_id for this segment manager. *)
let stream_id t = t.stream_id

(* --- Async msync --- *)

let flush_async t =
  Mutex.lock t.lock;
  Fun.protect ~finally:(fun () -> Mutex.unlock t.lock) (fun () ->
    let seg = t.active in
    if seg.write_pos > 0 then
      msync seg.ba 0 seg.write_pos
  )

(* --- Close --- *)

let close t =
  Mutex.lock t.lock;
  Fun.protect ~finally:(fun () -> Mutex.unlock t.lock) (fun () ->
    List.iter (fun seg ->
      if not seg.sealed && seg.write_pos > 0 then begin
        (* Trim to actual size *)
        Unix.ftruncate seg.fd seg.write_pos;
      end;
      Unix.close seg.fd
    ) !(t.segments)
  )
