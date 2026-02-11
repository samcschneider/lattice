(** RocksDB Benchmarks: point get/put, iterator scan, WriteBatch *)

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

let make_value size =
  String.init size (fun i -> Char.chr (i land 0xFF))

let run () =
  let dir = "/tmp/lattice-bench-rocksdb" in
  ignore (Sys.command (Printf.sprintf "rm -rf %s" dir));
  let db = Rocksdb_ffi.DB.open_db ~sync:false dir in
  let results = ref [] in
  let add r = print_result r; results := r :: !results in

  Printf.printf "=== RocksDB Point Operation Benchmarks ===\n";

  (* Put at various value sizes *)
  List.iter (fun vsize ->
    let value = make_value vsize in
    let n = 50_000 in
    let counter = ref 0 in
    let name = Printf.sprintf "put_%dB_value" vsize in
    add (bench name ~warmup:100 ~iters:n (fun () ->
      let key = Printf.sprintf "bench-key-%08d" !counter in
      incr counter;
      Rocksdb_ffi.DB.put db ~key ~value))
  ) [64; 256; 1024; 4096];

  (* Get (point lookup on pre-written keys) *)
  let n_get = 100_000 in
  let value_256 = make_value 256 in
  for i = 0 to n_get - 1 do
    let key = Printf.sprintf "get-key-%08d" i in
    Rocksdb_ffi.DB.put db ~key ~value:value_256
  done;
  let get_counter = ref 0 in
  add (bench "get_256B_value" ~warmup:1000 ~iters:n_get (fun () ->
    let key = Printf.sprintf "get-key-%08d" (!get_counter mod n_get) in
    incr get_counter;
    Rocksdb_ffi.DB.get db ~key));

  (* Get miss *)
  add (bench "get_miss" ~warmup:1000 ~iters:100_000 (fun () ->
    Rocksdb_ffi.DB.get db ~key:"nonexistent-key-that-does-not-exist"));

  Printf.printf "\n=== RocksDB Iterator Scan Benchmarks ===\n";

  (* Prepare sequential data for scan *)
  for i = 0 to 9999 do
    let key = Printf.sprintf "scan-%08d" i in
    Rocksdb_ffi.DB.put db ~key ~value:value_256
  done;

  (* Iterator: full scan of 10k keys *)
  add (bench "iter_scan_10k" ~warmup:10 ~iters:100 (fun () ->
    let iter = Rocksdb_ffi.DB.create_iterator db in
    Rocksdb_ffi.Iterator.seek iter "scan-";
    let count = ref 0 in
    while Rocksdb_ffi.Iterator.is_valid iter do
      let k = Rocksdb_ffi.Iterator.key iter in
      if String.length k >= 5 && String.sub k 0 5 = "scan-" then begin
        ignore (Rocksdb_ffi.Iterator.value iter);
        incr count;
        Rocksdb_ffi.Iterator.next iter
      end else
        (* past our prefix *)
        Rocksdb_ffi.Iterator.next iter (* will become invalid or move past *)
    done;
    Rocksdb_ffi.Iterator.destroy iter;
    !count));

  Printf.printf "\n=== RocksDB WriteBatch Benchmarks ===\n";

  (* WriteBatch: batch of 100 puts *)
  List.iter (fun batch_size ->
    let name = Printf.sprintf "writebatch_%d_puts" batch_size in
    let batch_counter = ref 0 in
    let n = 10_000 in
    add (bench name ~warmup:10 ~iters:n (fun () ->
      let batch = Rocksdb_ffi.WriteBatch.create () in
      for j = 0 to batch_size - 1 do
        let key = Printf.sprintf "wb-%08d-%04d" !batch_counter j in
        Rocksdb_ffi.WriteBatch.put batch ~key ~value:value_256
      done;
      incr batch_counter;
      Rocksdb_ffi.DB.write db batch;
      Rocksdb_ffi.WriteBatch.destroy batch))
  ) [10; 100; 1000];

  Rocksdb_ffi.DB.close db;
  ignore (Sys.command (Printf.sprintf "rm -rf %s" dir));
  List.rev !results

let () =
  let results = run () in
  let json = String.concat "," (List.map result_to_json results) in
  Printf.printf "\nJSON: [%s]\n" json
