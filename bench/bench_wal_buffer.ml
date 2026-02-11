(** WAL Buffer Benchmarks: add, query, mark_flushed throughput *)

let now_ns () = Int64.of_float (Unix.gettimeofday () *. 1e9)

type result = {
  name: string;
  ops: int;
  elapsed_ns: int64;
  allocs: float;
}

let bench name ~warmup ~iters f =
  for _ = 1 to warmup do ignore (f ()) done;
  Gc.compact ();
  let stat_before = Gc.stat () in
  let t0 = now_ns () in
  for _ = 1 to iters do ignore (f ()) done;
  let t1 = now_ns () in
  let stat_after = Gc.stat () in
  let elapsed_ns = Int64.sub t1 t0 in
  let allocs = stat_after.Gc.minor_words -. stat_before.Gc.minor_words in
  { name; ops = iters; elapsed_ns; allocs }

let print_result r =
  let elapsed_s = Int64.to_float r.elapsed_ns /. 1e9 in
  let ops_per_sec = Float.of_int r.ops /. elapsed_s in
  let ns_per_op = Int64.to_float r.elapsed_ns /. Float.of_int r.ops in
  let allocs_per_op = r.allocs /. Float.of_int r.ops in
  Printf.printf "  %-35s %12.0f ops/s  %8.1f ns/op  %6.1f alloc/op\n"
    r.name ops_per_sec ns_per_op allocs_per_op

let result_to_json r =
  let elapsed_s = Int64.to_float r.elapsed_ns /. 1e9 in
  let ops_per_sec = Float.of_int r.ops /. elapsed_s in
  let ns_per_op = Int64.to_float r.elapsed_ns /. Float.of_int r.ops in
  let allocs_per_op = r.allocs /. Float.of_int r.ops in
  Printf.sprintf
    {|{"name":"%s","ops_per_sec":%.0f,"ns_per_op":%.1f,"allocs_per_op":%.1f}|}
    r.name ops_per_sec ns_per_op allocs_per_op

let make_entry clock stream_id =
  let hlc = Hlc.tick clock in
  { Wal_entry.hlc; flags = Wal_entry.Flags.single;
    stream_id; event_type = "BenchEvent";
    payload = Bytes.make 256 'x'; metadata = [] }

let run () =
  let clock = Hlc.create_clock ~node_id:1 () in
  let results = ref [] in
  let add r = print_result r; results := r :: !results in

  Printf.printf "=== WAL Buffer Add Benchmarks ===\n";

  (* Single add - single stream *)
  let buf = Wal_buffer.create () in
  let n = 200_000 in
  let offset = ref 0L in
  add (bench "add_single_stream" ~warmup:1000 ~iters:n (fun () ->
    let entry = make_entry clock "stream-001" in
    Wal_buffer.add buf ~entry ~wal_offset:!offset;
    offset := Int64.add !offset 300L));
  Wal_buffer.clear buf;

  (* Single add - many streams *)
  let stream_counter = ref 0 in
  add (bench "add_many_streams" ~warmup:1000 ~iters:n (fun () ->
    let sid = Printf.sprintf "stream-%06d" (!stream_counter mod 1000) in
    incr stream_counter;
    let entry = make_entry clock sid in
    Wal_buffer.add buf ~entry ~wal_offset:!offset;
    offset := Int64.add !offset 300L));
  Wal_buffer.clear buf;

  (* Batch add *)
  add (bench "add_batch_100" ~warmup:100 ~iters:10_000 (fun () ->
    let entries = List.init 100 (fun i ->
      let sid = Printf.sprintf "batch-stream-%04d" (i mod 10) in
      let entry = make_entry clock sid in
      (entry, Int64.of_int (i * 300))
    ) in
    Wal_buffer.add_batch buf entries));
  Wal_buffer.clear buf;

  Printf.printf "\n=== WAL Buffer Query Benchmarks ===\n";

  (* Pre-fill buffer for query benchmarks *)
  let sizes = [100; 1_000; 10_000] in
  List.iter (fun buf_size ->
    let buf = Wal_buffer.create () in
    for i = 0 to buf_size - 1 do
      let entry = make_entry clock "query-stream" in
      Wal_buffer.add buf ~entry ~wal_offset:(Int64.of_int (i * 300))
    done;
    let name = Printf.sprintf "query_stream_%dk" (buf_size / max 1 (buf_size / 1000)) in
    let iters = 100_000 / (max 1 (buf_size / 100)) in
    add (bench name ~warmup:100 ~iters (fun () ->
      Wal_buffer.query_stream buf ~stream_id:"query-stream" ()))
  ) sizes;

  Printf.printf "\n=== WAL Buffer Flush Benchmarks ===\n";

  (* mark_flushed *)
  let buf = Wal_buffer.create () in
  let hlcs = Array.init 10_000 (fun i ->
    let entry = make_entry clock "flush-stream" in
    Wal_buffer.add buf ~entry ~wal_offset:(Int64.of_int (i * 300));
    entry.Wal_entry.hlc
  ) in
  let flush_idx = ref 0 in
  add (bench "mark_flushed" ~warmup:10 ~iters:100 (fun () ->
    let idx = min (!flush_idx + 100) (Array.length hlcs - 1) in
    flush_idx := idx;
    Wal_buffer.mark_flushed buf ~up_to_hlc:hlcs.(idx)));

  List.rev !results

let () =
  let results = run () in
  let json = String.concat "," (List.map result_to_json results) in
  Printf.printf "\nJSON: [%s]\n" json
