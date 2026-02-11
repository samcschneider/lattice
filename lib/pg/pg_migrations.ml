(** PostgreSQL Migration System for Context Projections

    Handles SQL migration discovery, tracking, and execution
    with checksum validation to detect modified migrations.
*)

(** Migration record *)
type migration = {
  name: string;           (* Migration name from filename, e.g., "001_create_users" *)
  path: string;           (* Full path to .sql file *)
  checksum: string;       (* MD5 checksum of file contents *)
  sql: string;            (* SQL content *)
}

(** Applied migration record from database *)
type applied_migration = {
  applied_name: string;
  applied_at: string;      (* ISO timestamp *)
  applied_checksum: string;
}

(** Migration result *)
type migration_result =
  | Applied of string      (* Migration name *)
  | Skipped of string      (* Already applied *)
  | Failed of string * string  (* Name, error message *)
  | ChecksumMismatch of string * string * string  (* Name, expected, actual *)

(* ============================================
   Checksum Calculation
   ============================================ *)

(** Simple MD5-like checksum using OCaml's Digest module.
    Returns hex string. *)
let compute_checksum content =
  Digest.string content |> Digest.to_hex

(* ============================================
   Migration Discovery
   ============================================ *)

(** Discover migrations from a directory.
    Finds all .sql files, sorts lexicographically by filename.
    Returns list of migration records. *)
let discover_migrations ~path =
  if not (Sys.file_exists path && Sys.is_directory path) then
    []
  else begin
    let files = Sys.readdir path |> Array.to_list in
    let sql_files = List.filter (fun f ->
      Filename.check_suffix f ".sql"
    ) files in
    let sorted = List.sort String.compare sql_files in
    List.map (fun filename ->
      let full_path = Filename.concat path filename in
      let name = Filename.remove_extension filename in
      let sql = In_channel.with_open_text full_path In_channel.input_all in
      let checksum = compute_checksum sql in
      { name; path = full_path; checksum; sql }
    ) sorted
  end

(* ============================================
   Migration Table Management
   ============================================ *)

(** Ensure migrations table exists in context schema *)
let ensure_migrations_table conn ~context_name =
  Pg_target.ensure_context_schema conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._migrations (
      name TEXT PRIMARY KEY,
      applied_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
      checksum TEXT NOT NULL
    )
  |} schema in
  Pg_target.execute conn sql []

(** Check if a migration has been applied *)
let is_migration_applied conn ~context_name ~migration_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf
    "SELECT 1 FROM %s._migrations WHERE name = $1" schema in
  let rows = Pg_target.query conn sql [Pg_target.Value.of_string migration_name] in
  List.length rows > 0

(** Get applied migration with checksum *)
let get_applied_migration conn ~context_name ~migration_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf
    "SELECT name, applied_at, checksum FROM %s._migrations WHERE name = $1" schema in
  let rows = Pg_target.query conn sql [Pg_target.Value.of_string migration_name] in
  match rows with
  | [[name_val; applied_val; checksum_val]] ->
      let name = Pg_target.Value.to_string name_val |> Option.value ~default:"" in
      let applied_at = Pg_target.Value.to_string applied_val |> Option.value ~default:"" in
      let checksum = Pg_target.Value.to_string checksum_val |> Option.value ~default:"" in
      Some { applied_name = name; applied_at; applied_checksum = checksum }
  | _ -> None

(** Get all applied migrations *)
let get_applied_migrations conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf
    "SELECT name, applied_at, checksum FROM %s._migrations ORDER BY name" schema in
  let rows = Pg_target.query conn sql [] in
  List.filter_map (fun row ->
    match row with
    | [name_val; applied_val; checksum_val] ->
        let name = Pg_target.Value.to_string name_val |> Option.value ~default:"" in
        let applied_at = Pg_target.Value.to_string applied_val |> Option.value ~default:"" in
        let checksum = Pg_target.Value.to_string checksum_val |> Option.value ~default:"" in
        Some { applied_name = name; applied_at; applied_checksum = checksum }
    | _ -> None
  ) rows

(** Record a migration as applied *)
let record_migration txn ~context_name ~migration_name ~checksum =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    INSERT INTO %s._migrations (name, checksum, applied_at)
    VALUES ($1, $2, NOW())
  |} schema in
  Pg_target.execute_in_txn txn sql [
    Pg_target.Value.of_string migration_name;
    Pg_target.Value.of_string checksum;
  ]

(* ============================================
   Migration Execution
   ============================================ *)

(** Run a single migration within a transaction.
    Returns migration_result. *)
let run_single_migration conn ~context_name (migration : migration) =
  (* Check if already applied *)
  match get_applied_migration conn ~context_name ~migration_name:migration.name with
  | Some applied ->
      if applied.applied_checksum = migration.checksum then
        Skipped migration.name
      else
        ChecksumMismatch (migration.name, migration.checksum, applied.applied_checksum)
  | None ->
      (* Apply the migration *)
      try
        Pg_target.with_context_transaction conn ~context_name (fun txn ->
          (* Execute migration SQL *)
          Pg_target.execute_in_txn txn migration.sql [];
          (* Record as applied *)
          record_migration txn ~context_name ~migration_name:migration.name
            ~checksum:migration.checksum
        );
        Applied migration.name
      with exn ->
        Failed (migration.name, Printexc.to_string exn)

(** Run all pending migrations in order.
    Stops at first failure or checksum mismatch.
    Returns list of results for each migration attempted. *)
let run_migrations conn ~context_name ~migrations_path =
  (* Ensure migrations table exists *)
  ensure_migrations_table conn ~context_name;

  (* Discover migrations *)
  let migrations = discover_migrations ~path:migrations_path in

  (* Run each migration in order *)
  let rec run_all results remaining =
    match remaining with
    | [] -> List.rev results
    | m :: rest ->
        let result = run_single_migration conn ~context_name m in
        let new_results = result :: results in
        (* Stop on failure or checksum mismatch *)
        (match result with
         | Applied _ | Skipped _ -> run_all new_results rest
         | Failed _ | ChecksumMismatch _ -> List.rev new_results)
  in
  run_all [] migrations

(** Get pending migrations (discovered but not yet applied) *)
let get_pending_migrations conn ~context_name ~migrations_path =
  ensure_migrations_table conn ~context_name;
  let migrations = discover_migrations ~path:migrations_path in
  List.filter (fun m ->
    not (is_migration_applied conn ~context_name ~migration_name:m.name)
  ) migrations

(** Validate all applied migrations against current files.
    Returns list of migrations with checksum mismatches. *)
let validate_migrations conn ~context_name ~migrations_path =
  let migrations = discover_migrations ~path:migrations_path in
  let applied = get_applied_migrations conn ~context_name in
  let applied_map = List.fold_left (fun acc a ->
    (a.applied_name, a.applied_checksum) :: acc
  ) [] applied in
  List.filter_map (fun m ->
    match List.assoc_opt m.name applied_map with
    | Some applied_checksum when applied_checksum <> m.checksum ->
        Some (m.name, m.checksum, applied_checksum)
    | _ -> None
  ) migrations
