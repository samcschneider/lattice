(** PostgreSQL Projection Target using pgx

    Implements the Projection.TARGET interface for materializing
    event streams to PostgreSQL tables with exactly-once semantics.
*)

module Pg = Pgx_unix
module Value = Pgx.Value

type config = {
  host: string;
  port: int;
  user: string;
  password: string;
  database: string;
}

type connection = {
  config: config;
  handle: Pg.t;
}

type transaction = {
  conn: connection;
  mutable committed: bool;
}

let default_config = {
  host = "localhost";
  port = 5433;
  user = "postgres";
  password = "postgres";
  database = "projections";
}

let connect config =
  let handle = Pg.connect
    ~host:config.host
    ~port:config.port
    ~user:config.user
    ~password:config.password
    ~database:config.database
    () in
  { config; handle }

let disconnect conn =
  Pg.close conn.handle

let begin_transaction conn =
  Pg.execute conn.handle "BEGIN" |> ignore;
  { conn; committed = false }

let commit txn =
  if not txn.committed then begin
    Pg.execute txn.conn.handle "COMMIT" |> ignore;
    txn.committed <- true
  end

let rollback txn =
  if not txn.committed then begin
    Pg.execute txn.conn.handle "ROLLBACK" |> ignore;
    txn.committed <- true  (* Mark as done so we don't try again *)
  end

let execute conn sql params =
  Pg.execute conn.handle ~params sql |> ignore

let execute_in_txn txn sql params =
  Pg.execute txn.conn.handle ~params sql |> ignore

let query conn sql params =
  Pg.execute conn.handle ~params sql

let query_in_txn txn sql params =
  Pg.execute txn.conn.handle ~params sql

(** Checkpoint table management *)
let ensure_checkpoint_table conn =
  let sql = {|
    CREATE TABLE IF NOT EXISTS projection_checkpoints (
      projection_name TEXT PRIMARY KEY,
      last_hlc BIGINT NOT NULL,
      updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )
  |} in
  execute conn sql []

let load_checkpoint conn ~projection_name =
  let sql = "SELECT last_hlc FROM projection_checkpoints WHERE projection_name = $1" in
  let rows = query conn sql [Value.of_string projection_name] in
  match rows with
  | [row] ->
      (match row with
       | [hlc_val] ->
           (try
             let hlc_int64 = Value.to_int64_exn hlc_val in
             Some (Hlc.of_int64 ~node_id:0 hlc_int64)
           with _ -> None)
       | _ -> None)
  | _ -> None

let save_checkpoint txn ~projection_name hlc =
  let hlc_int64 = Hlc.to_int64 hlc in
  let sql = {|
    INSERT INTO projection_checkpoints (projection_name, last_hlc, updated_at)
    VALUES ($1, $2, NOW())
    ON CONFLICT (projection_name) DO UPDATE
    SET last_hlc = $2, updated_at = NOW()
  |} in
  execute_in_txn txn sql [
    Value.of_string projection_name;
    Value.of_int64 hlc_int64;
  ]

(** Helper for creating projection tables *)
let create_table conn ~table_name ~columns =
  let columns_sql = String.concat ", " columns in
  let sql = Printf.sprintf "CREATE TABLE IF NOT EXISTS %s (%s)" table_name columns_sql in
  execute conn sql []

(** Helper for upserting rows *)
let upsert txn ~table_name ~columns ~values ~conflict_column =
  let placeholders = List.mapi (fun i _ -> Printf.sprintf "$%d" (i + 1)) values in
  let columns_sql = String.concat ", " columns in
  let placeholders_sql = String.concat ", " placeholders in
  let update_clauses = List.mapi (fun i col ->
    if col = conflict_column then None
    else Some (Printf.sprintf "%s = $%d" col (i + 1))
  ) columns |> List.filter_map Fun.id |> String.concat ", " in
  let sql = Printf.sprintf {|
    INSERT INTO %s (%s) VALUES (%s)
    ON CONFLICT (%s) DO UPDATE SET %s
  |} table_name columns_sql placeholders_sql conflict_column update_clauses in
  execute_in_txn txn sql values

(** Helper for simple inserts *)
let insert txn ~table_name ~columns ~values =
  let placeholders = List.mapi (fun i _ -> Printf.sprintf "$%d" (i + 1)) values in
  let columns_sql = String.concat ", " columns in
  let placeholders_sql = String.concat ", " placeholders in
  let sql = Printf.sprintf "INSERT INTO %s (%s) VALUES (%s)"
    table_name columns_sql placeholders_sql in
  execute_in_txn txn sql values

(** Helper for updates *)
let update txn ~table_name ~set_clauses ~where_column ~where_value =
  let set_sql = String.concat ", " (List.mapi (fun i (col, _) ->
    Printf.sprintf "%s = $%d" col (i + 1)
  ) set_clauses) in
  let where_placeholder = Printf.sprintf "$%d" (List.length set_clauses + 1) in
  let sql = Printf.sprintf "UPDATE %s SET %s WHERE %s = %s"
    table_name set_sql where_column where_placeholder in
  let params = List.map snd set_clauses @ [where_value] in
  execute_in_txn txn sql params

(* ============================================
   Context Schema Management
   ============================================ *)

(** Escape a SQL identifier to prevent injection.
    Only allows alphanumeric characters and underscores.
    Wraps in double quotes for case preservation. *)
let escape_identifier name =
  (* Validate: only alphanumeric, underscore, and hyphen allowed *)
  let is_valid_char c =
    (c >= 'a' && c <= 'z') ||
    (c >= 'A' && c <= 'Z') ||
    (c >= '0' && c <= '9') ||
    c = '_' || c = '-'
  in
  if String.length name = 0 then
    failwith "Empty identifier not allowed";
  if not (String.for_all is_valid_char name) then
    failwith (Printf.sprintf "Invalid identifier: %s (only alphanumeric, underscore, hyphen allowed)" name);
  (* Double any embedded quotes (though they shouldn't be present after validation) *)
  let escaped = Str.global_replace (Str.regexp "\"") "\"\"" name in
  Printf.sprintf "\"%s\"" escaped

(** Ensure a schema exists for a context.
    Creates the schema if it doesn't exist. *)
let ensure_context_schema conn ~context_name =
  let schema = escape_identifier context_name in
  let sql = Printf.sprintf "CREATE SCHEMA IF NOT EXISTS %s" schema in
  execute conn sql []

(** Execute a function within a transaction with the context's search_path set.
    Uses SET LOCAL so the search_path only applies within this transaction.
    Returns the result of the function. *)
let with_context_transaction conn ~context_name f =
  let txn = begin_transaction conn in
  let schema = escape_identifier context_name in
  try
    (* Set search_path for this transaction only *)
    let set_path_sql = Printf.sprintf "SET LOCAL search_path TO %s, public" schema in
    execute_in_txn txn set_path_sql [];
    let result = f txn in
    commit txn;
    result
  with exn ->
    rollback txn;
    raise exn

(** Get the current search_path (useful for debugging) *)
let get_search_path conn =
  let rows = query conn "SHOW search_path" [] in
  match rows with
  | [[v]] -> Value.to_string v
  | _ -> None

(* ============================================
   Context-Scoped Checkpoint Management
   ============================================ *)

(** Ensure checkpoint table exists in a context schema.
    Creates _checkpoints table with support for vector checkpoints. *)
let ensure_context_checkpoint_table conn ~context_name =
  ensure_context_schema conn ~context_name;
  let schema = escape_identifier context_name in
  let sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._checkpoints (
      projection_name TEXT PRIMARY KEY,
      checkpoint_type TEXT NOT NULL DEFAULT 'scalar',
      scalar_hlc BIGINT,
      vector_hlc JSONB,
      updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )
  |} schema in
  execute conn sql []

(** Load checkpoint from context schema.
    Returns scalar HLC for simple checkpoints. *)
let load_context_checkpoint conn ~context_name ~projection_name =
  let schema = escape_identifier context_name in
  let sql = Printf.sprintf
    "SELECT scalar_hlc FROM %s._checkpoints WHERE projection_name = $1" schema in
  let rows = query conn sql [Value.of_string projection_name] in
  match rows with
  | [row] ->
      (match row with
       | [hlc_val] ->
           (try
             match Value.to_int64 hlc_val with
             | Some hlc_int64 -> Some (Hlc.of_int64 ~node_id:0 hlc_int64)
             | None -> None
           with _ -> None)
       | _ -> None)
  | _ -> None

(** Load vector checkpoint from context schema.
    Returns a map of partition -> HLC for multi-partition projections. *)
let load_context_vector_checkpoint conn ~context_name ~projection_name =
  let schema = escape_identifier context_name in
  let sql = Printf.sprintf
    "SELECT vector_hlc FROM %s._checkpoints WHERE projection_name = $1 AND checkpoint_type = 'vector'"
    schema in
  let rows = query conn sql [Value.of_string projection_name] in
  match rows with
  | [[json_val]] ->
      (match Value.to_string json_val with
       | Some json_str ->
           (* Parse JSON: {"partition": hlc_int64, ...} *)
           let result = Hashtbl.create 16 in
           (* Simple JSON parsing for {"key": number, ...} format *)
           let re = Str.regexp "\"\\([^\"]+\\)\"[ \t\n]*:[ \t\n]*\\([0-9]+\\)" in
           let rec parse start =
             try
               let _ = Str.search_forward re json_str start in
               let key = Str.matched_group 1 json_str in
               let value = Int64.of_string (Str.matched_group 2 json_str) in
               Hashtbl.replace result key (Hlc.of_int64 ~node_id:0 value);
               parse (Str.match_end ())
             with Not_found -> ()
           in
           parse 0;
           if Hashtbl.length result > 0 then Some result else None
       | None -> None)
  | _ -> None

(** Save checkpoint to context schema (scalar). *)
let save_context_checkpoint txn ~context_name ~projection_name hlc =
  let schema = escape_identifier context_name in
  let hlc_int64 = Hlc.to_int64 hlc in
  let sql = Printf.sprintf {|
    INSERT INTO %s._checkpoints (projection_name, checkpoint_type, scalar_hlc, updated_at)
    VALUES ($1, 'scalar', $2, NOW())
    ON CONFLICT (projection_name) DO UPDATE
    SET scalar_hlc = $2, checkpoint_type = 'scalar', updated_at = NOW()
  |} schema in
  execute_in_txn txn sql [
    Value.of_string projection_name;
    Value.of_int64 hlc_int64;
  ]

(** Save vector checkpoint to context schema (multi-partition). *)
let save_context_vector_checkpoint txn ~context_name ~projection_name (checkpoints : (string, Hlc.t) Hashtbl.t) =
  let schema = escape_identifier context_name in
  (* Build JSON: {"partition": hlc_int64, ...} *)
  let json_parts = Hashtbl.fold (fun key hlc acc ->
    Printf.sprintf "\"%s\": %Ld" key (Hlc.to_int64 hlc) :: acc
  ) checkpoints [] in
  let json_str = "{" ^ String.concat ", " json_parts ^ "}" in
  let sql = Printf.sprintf {|
    INSERT INTO %s._checkpoints (projection_name, checkpoint_type, vector_hlc, updated_at)
    VALUES ($1, 'vector', $2::jsonb, NOW())
    ON CONFLICT (projection_name) DO UPDATE
    SET vector_hlc = $2::jsonb, checkpoint_type = 'vector', updated_at = NOW()
  |} schema in
  execute_in_txn txn sql [
    Value.of_string projection_name;
    Value.of_string json_str;
  ]
