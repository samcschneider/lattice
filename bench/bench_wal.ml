(** WAL Benchmarks: encode/decode throughput, writer append throughput *)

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

let make_entry ~payload_size clock =
  let hlc = Hlc.tick clock in
  let payload = Bytes.make payload_size 'x' in
  { Wal_entry.hlc; flags = Wal_entry.Flags.single;
    stream_id = "actor-bench-001"; event_type = "BenchEvent";
    payload; metadata = [("key", "value")] }

let run () =
  let clock = Hlc.create_clock ~node_id:1 () in
  let results = ref [] in
  let add r = print_result r; results := r :: !results in

  Printf.printf "=== WAL Entry Encode/Decode Benchmarks ===\n";

  (* Encode at various payload sizes *)
  List.iter (fun payload_size ->
    let entry = make_entry ~payload_size clock in
    let n = if payload_size <= 256 then 500_000 else 100_000 in
    let name = Printf.sprintf "encode_%dB_payload" payload_size in
    add (bench name ~warmup:1000 ~iters:n (fun () -> Wal_entry.encode entry))
  ) [64; 256; 1024; 4096];

  (* Decode at various payload sizes *)
  List.iter (fun payload_size ->
    let entry = make_entry ~payload_size clock in
    let encoded = Wal_entry.encode entry in
    let n = if payload_size <= 256 then 500_000 else 100_000 in
    let name = Printf.sprintf "decode_%dB_payload" payload_size in
    add (bench name ~warmup:1000 ~iters:n (fun () ->
      Wal_entry.decode encoded ~offset:0))
  ) [64; 256; 1024; 4096];

  (* Roundtrip: encode + decode + CRC verify *)
  let entry = make_entry ~payload_size:256 clock in
  add (bench "roundtrip_256B" ~warmup:1000 ~iters:200_000 (fun () ->
    let encoded = Wal_entry.encode entry in
    Wal_entry.decode encoded ~offset:0));

  Printf.printf "\n=== WAL Writer Append Benchmarks ===\n";

  (* WAL writer sustained append *)
  List.iter (fun payload_size ->
    let dir = Printf.sprintf "/tmp/lattice-bench-wal-%d" payload_size in
    ignore (Sys.command (Printf.sprintf "rm -rf %s" dir));
    ignore (Sys.command (Printf.sprintf "mkdir -p %s" dir));
    let config = { Wal_writer.default_config with
      segment_max_bytes = Int64.of_int (64 * 1024 * 1024);
      sync_mode = Wal_segment.None_;
      batch_max_events = 1000 } in
    let writer = Wal_writer.create ~shard_id:0 ~dir ~config () in
    let n = 20_000 in
    let name = Printf.sprintf "writer_append_%dB" payload_size in
    let entry = make_entry ~payload_size clock in
    add (bench name ~warmup:100 ~iters:n (fun () ->
      Wal_writer.write writer entry));
    Wal_writer.flush writer;
    ignore (Sys.command (Printf.sprintf "rm -rf %s" dir))
  ) [64; 256; 1024];

  List.rev !results

let () =
  let results = run () in
  let json = String.concat "," (List.map result_to_json results) in
  Printf.printf "\nJSON: [%s]\n" json
