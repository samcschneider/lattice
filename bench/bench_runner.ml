(** Aggregate benchmark runner — shells out to individual benchmark executables
    and collects their JSON output into a single report. *)

let get_system_info () =
  let run cmd =
    let ic = Unix.open_process_in cmd in
    let line = try input_line ic with End_of_file -> "unknown" in
    ignore (Unix.close_process_in ic);
    String.trim line
  in
  let cpu = run "lscpu 2>/dev/null | grep 'Model name' | sed 's/.*: *//' || echo unknown" in
  let mem_kb = run "grep MemTotal /proc/meminfo 2>/dev/null | awk '{print $2}' || echo 0" in
  let mem_gb = Float.of_string mem_kb /. 1024.0 /. 1024.0 in
  let ocaml_ver = run "ocaml -version 2>/dev/null | grep -oP '[0-9]+\\.[0-9]+\\.[0-9]+' || echo unknown" in
  let rocksdb_ver = run "pkg-config --modversion rocksdb 2>/dev/null || echo unknown" in
  let kernel = run "uname -r" in
  Printf.sprintf
    {|{"cpu":"%s","mem_gb":"%.1f","ocaml":"%s","rocksdb":"%s","kernel":"%s"}|}
    cpu mem_gb ocaml_ver rocksdb_ver kernel

let run_bench name =
  let exe = Printf.sprintf "./_build/default/bench/bench_%s.exe" name in
  Printf.printf "\n--- Running %s ---\n%!" name;
  let ic = Unix.open_process_in exe in
  let buf = Buffer.create 4096 in
  let json_line = ref "" in
  (try while true do
    let line = input_line ic in
    Printf.printf "%s\n%!" line;
    Buffer.add_string buf line;
    Buffer.add_char buf '\n';
    if String.length line > 6 && String.sub line 0 6 = "JSON: " then
      json_line := String.sub line 6 (String.length line - 6)
  done with End_of_file -> ());
  let status = Unix.close_process_in ic in
  let success = match status with Unix.WEXITED 0 -> true | _ -> false in
  if not success then
    Printf.eprintf "WARNING: %s exited with non-zero status\n%!" name;
  (name, !json_line, success)

let () =
  let timestamp = Unix.gettimeofday () in
  let system_info = get_system_info () in

  Printf.printf "========================================\n";
  Printf.printf "  Lattice Benchmark Suite\n";
  Printf.printf "  %s\n" (let tm = Unix.localtime timestamp in
    Printf.sprintf "%04d-%02d-%02d %02d:%02d:%02d"
      (tm.Unix.tm_year + 1900) (tm.Unix.tm_mon + 1) tm.Unix.tm_mday
      tm.Unix.tm_hour tm.Unix.tm_min tm.Unix.tm_sec);
  Printf.printf "========================================\n";

  let benches = ["hlc"; "crc32"; "wal"; "wal_buffer"; "rocksdb"; "sharded_store"] in
  let results = List.map run_bench benches in

  (* Aggregate JSON *)
  let bench_json = List.filter_map (fun (name, json, success) ->
    if success && json <> "" then
      Some (Printf.sprintf {|"%s":%s|} name json)
    else
      None
  ) results in
  let full_json = Printf.sprintf
    {|{"timestamp":%.0f,"system":%s,"benchmarks":{%s}}|}
    timestamp system_info (String.concat "," bench_json)
  in
  Printf.printf "\n========================================\n";
  Printf.printf "  Full JSON Report\n";
  Printf.printf "========================================\n";
  Printf.printf "%s\n" full_json;

  (* Write to file *)
  let oc = open_out "bench-results.json" in
  output_string oc full_json;
  output_char oc '\n';
  close_out oc;
  Printf.printf "\nResults written to bench-results.json\n"
