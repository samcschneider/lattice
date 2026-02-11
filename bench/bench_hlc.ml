(** HLC Benchmarks: tick, compare, pack/unpack, hex encode/decode *)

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
  Printf.printf "  %-30s %12.0f ops/s  %8.1f ns/op  %6.1f alloc/op\n"
    r.name ops_per_sec ns_per_op allocs_per_op

let result_to_json r =
  let elapsed_s = Int64.to_float r.elapsed_ns /. 1e9 in
  let ops_per_sec = Float.of_int r.ops /. elapsed_s in
  let ns_per_op = Int64.to_float r.elapsed_ns /. Float.of_int r.ops in
  let allocs_per_op = r.allocs /. Float.of_int r.ops in
  Printf.sprintf
    {|{"name":"%s","ops_per_sec":%.0f,"ns_per_op":%.1f,"allocs_per_op":%.1f}|}
    r.name ops_per_sec ns_per_op allocs_per_op

let run () =
  let n = 1_000_000 in
  let warmup = 10_000 in
  Printf.printf "=== HLC Benchmarks (%d iterations) ===\n" n;

  let clock = Hlc.create_clock ~node_id:1 () in
  let r_tick = bench "tick" ~warmup ~iters:n (fun () -> Hlc.tick clock) in
  print_result r_tick;

  let a = Hlc.tick clock in
  let b = Hlc.tick clock in
  let r_compare = bench "compare" ~warmup ~iters:n (fun () -> Hlc.compare a b) in
  print_result r_compare;

  let ts = Hlc.tick clock in
  let r_to_int64 = bench "to_int64" ~warmup ~iters:n (fun () -> Hlc.to_int64 ts) in
  print_result r_to_int64;

  let packed = Hlc.to_int64 ts in
  let r_of_int64 = bench "of_int64" ~warmup ~iters:n (fun () -> Hlc.of_int64 packed) in
  print_result r_of_int64;

  let r_to_hex = bench "to_hex" ~warmup ~iters:n (fun () -> Hlc.to_hex ts) in
  print_result r_to_hex;

  let hex = Hlc.to_hex ts in
  let r_of_hex = bench "of_hex" ~warmup ~iters:n (fun () -> Hlc.of_hex hex) in
  print_result r_of_hex;

  [r_tick; r_compare; r_to_int64; r_of_int64; r_to_hex; r_of_hex]

let () =
  let results = run () in
  let json = String.concat "," (List.map result_to_json results) in
  Printf.printf "\nJSON: [%s]\n" json
