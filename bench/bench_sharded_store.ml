(** Sharded Store Benchmarks: end-to-end append and read *)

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

module Store = Sharded_store.RocksDBShardStore

let run () =
  let dir = "/tmp/lattice-bench-sharded" in
  ignore (Sys.command (Printf.sprintf "rm -rf %s" dir));
  ignore (Sys.command (Printf.sprintf "mkdir -p %s" dir));
  let store = Store.open_shard ~path:dir ~shard_id:0 ~node_id:1
    ~durability:Sharded_store.Unsafe () in
  let results = ref [] in
  let add r = print_result r; results := r :: !results in

  Printf.printf "=== Sharded Store Append Benchmarks ===\n";

  (* Single event append *)
  List.iter (fun payload_size ->
    let payload = Bytes.make payload_size 'x' in
    let n = 50_000 in
    let counter = ref 0 in
    let name = Printf.sprintf "append_%dB" payload_size in
    add (bench name ~warmup:100 ~iters:n (fun () ->
      let stream_id = Printf.sprintf "actor-%08d" (!counter mod 100) in
      incr counter;
      Store.append store ~stream_id ~event_type:"BenchEvent"
        ~payload ~metadata:[("bench", "true")] ()))
  ) [64; 256; 1024];

  (* Batch append *)
  add (bench "append_batch_10" ~warmup:100 ~iters:10_000 (fun () ->
    let events = List.init 10 (fun i ->
      (Printf.sprintf "BatchEvent%d" i, Bytes.make 256 'x')
    ) in
    Store.append_batch store ~stream_id:"batch-actor" ~events ()));

  Printf.printf "\n=== Sharded Store Read Benchmarks ===\n";

  (* Pre-fill a stream for read benchmarks *)
  let read_stream = "read-bench-actor" in
  for _ = 0 to 999 do
    ignore (Store.append store ~stream_id:read_stream
      ~event_type:"ReadBenchEvent" ~payload:(Bytes.make 256 'x') ())
  done;

  (* Read full stream *)
  add (bench "read_stream_1000" ~warmup:100 ~iters:5_000 (fun () ->
    Store.read_stream store ~stream_id:read_stream ()));

  (* Read with limit *)
  add (bench "read_stream_limit_100" ~warmup:100 ~iters:20_000 (fun () ->
    Store.read_stream store ~stream_id:read_stream ~limit:100 ()));

  (* Get stream head *)
  add (bench "get_stream_head" ~warmup:1000 ~iters:100_000 (fun () ->
    Store.get_stream_head store ~stream_id:read_stream));

  Printf.printf "\n=== Mixed Workload (80%% read, 20%% write) ===\n";

  let mix_counter = ref 0 in
  add (bench "mixed_80r_20w" ~warmup:100 ~iters:50_000 (fun () ->
    incr mix_counter;
    if !mix_counter mod 5 = 0 then
      (* Write *)
      ignore (Store.append store ~stream_id:read_stream
        ~event_type:"MixEvent" ~payload:(Bytes.make 256 'x') ())
    else
      (* Read *)
      ignore (Store.read_stream store ~stream_id:read_stream ~limit:10 ())));

  Store.close store;
  ignore (Sys.command (Printf.sprintf "rm -rf %s" dir));
  List.rev !results

let () =
  let results = run () in
  let json = String.concat "," (List.map result_to_json results) in
  Printf.printf "\nJSON: [%s]\n" json
