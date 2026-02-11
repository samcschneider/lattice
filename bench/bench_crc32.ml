(** CRC32 Benchmarks: throughput at various buffer sizes *)

let now_ns () = Int64.of_float (Unix.gettimeofday () *. 1e9)

type result = {
  name: string;
  ops: int;
  elapsed_ns: int64;
  bytes_total: int;
  allocs: float;
}

let bench name ~warmup ~iters ~bytes_per_op f =
  for _ = 1 to warmup do ignore (f ()) done;
  Gc.compact ();
  let stat_before = Gc.stat () in
  let t0 = now_ns () in
  for _ = 1 to iters do ignore (f ()) done;
  let t1 = now_ns () in
  let stat_after = Gc.stat () in
  let elapsed_ns = Int64.sub t1 t0 in
  let allocs = stat_after.Gc.minor_words -. stat_before.Gc.minor_words in
  { name; ops = iters; elapsed_ns; bytes_total = iters * bytes_per_op; allocs }

let print_result r =
  let elapsed_s = Int64.to_float r.elapsed_ns /. 1e9 in
  let ops_per_sec = Float.of_int r.ops /. elapsed_s in
  let ns_per_op = Int64.to_float r.elapsed_ns /. Float.of_int r.ops in
  let mb_per_sec = Float.of_int r.bytes_total /. elapsed_s /. (1024.0 *. 1024.0) in
  let allocs_per_op = r.allocs /. Float.of_int r.ops in
  Printf.printf "  %-30s %12.0f ops/s  %8.1f ns/op  %8.1f MB/s  %4.1f alloc/op\n"
    r.name ops_per_sec ns_per_op mb_per_sec allocs_per_op

let result_to_json r =
  let elapsed_s = Int64.to_float r.elapsed_ns /. 1e9 in
  let ops_per_sec = Float.of_int r.ops /. elapsed_s in
  let ns_per_op = Int64.to_float r.elapsed_ns /. Float.of_int r.ops in
  let mb_per_sec = Float.of_int r.bytes_total /. elapsed_s /. (1024.0 *. 1024.0) in
  let allocs_per_op = r.allocs /. Float.of_int r.ops in
  Printf.sprintf
    {|{"name":"%s","ops_per_sec":%.0f,"ns_per_op":%.1f,"mb_per_sec":%.1f,"allocs_per_op":%.1f}|}
    r.name ops_per_sec ns_per_op mb_per_sec allocs_per_op

let make_data size =
  let buf = Bytes.create size in
  for i = 0 to size - 1 do
    Bytes.set_uint8 buf i (i land 0xFF)
  done;
  Bytes.to_string buf

let run () =
  Printf.printf "=== CRC32 Benchmarks ===\n";
  let sizes = [(64, 2_000_000); (256, 1_000_000); (1024, 500_000);
               (4096, 200_000); (16384, 50_000)] in
  List.map (fun (size, iters) ->
    let data = make_data size in
    let name = Printf.sprintf "crc32_%dB" size in
    let r = bench name ~warmup:1000 ~iters ~bytes_per_op:size
      (fun () -> Wal_entry.compute_crc32 data)
    in
    print_result r;
    r
  ) sizes

let () =
  let results = run () in
  let json = String.concat "," (List.map result_to_json results) in
  Printf.printf "\nJSON: [%s]\n" json
