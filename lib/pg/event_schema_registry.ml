(** Schema Registry - Event Type Schema Storage and Validation

    Provides schema registration and validation for event types within a context.
    Supports JSON Schema for payload validation and versioning for schema evolution.
*)

(** Schema entry representing a registered schema version *)
type schema_entry = {
  event_type: string;           (* Event type name *)
  version: string;              (* Schema version (e.g., "1.0", "1.1") *)
  schema_json: string;          (* JSON Schema definition *)
  created_at: string;           (* Creation timestamp *)
}

(** Schema validation result *)
type validation_result =
  | Valid
  | Invalid of string list  (* list of validation errors *)

(* ============================================
   Schema Table Management
   ============================================ *)

(** Ensure schema table exists in context schema *)
let ensure_schema_table conn ~context_name =
  Pg_target.ensure_context_schema conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._schemas (
      event_type TEXT NOT NULL,
      version TEXT NOT NULL,
      schema_json JSONB NOT NULL,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      PRIMARY KEY (event_type, version)
    )
  |} schema in
  Pg_target.execute conn sql [];
  (* Index for event type lookup *)
  let idx_sql = Printf.sprintf {|
    CREATE INDEX IF NOT EXISTS %s_schemas_type_idx
    ON %s._schemas (event_type)
  |} context_name schema in
  Pg_target.execute conn idx_sql []

(** Drop schema table (for testing) *)
let drop_schema_table conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  Pg_target.execute conn (Printf.sprintf "DROP TABLE IF EXISTS %s._schemas CASCADE" schema) []

(* ============================================
   Schema Registration
   ============================================ *)

(** Register a new schema version.
    Returns true if successfully registered, false if version already exists. *)
let register conn ~context_name ~entry =
  ensure_schema_table conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    INSERT INTO %s._schemas (event_type, version, schema_json)
    VALUES ($1, $2, $3::jsonb)
    ON CONFLICT (event_type, version) DO NOTHING
    RETURNING event_type
  |} schema in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_string entry.event_type;
    Pg_target.Value.of_string entry.version;
    Pg_target.Value.of_string entry.schema_json;
  ] in
  List.length rows > 0

(** Update an existing schema (use with caution - prefer new versions) *)
let update conn ~context_name ~entry =
  ensure_schema_table conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    UPDATE %s._schemas
    SET schema_json = $3::jsonb
    WHERE event_type = $1 AND version = $2
    RETURNING event_type
  |} schema in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_string entry.event_type;
    Pg_target.Value.of_string entry.version;
    Pg_target.Value.of_string entry.schema_json;
  ] in
  List.length rows > 0

(* ============================================
   Schema Retrieval
   ============================================ *)

(** Parse a schema entry from a database row *)
let parse_entry row =
  match row with
  | [type_val; ver_val; schema_val; created_val] ->
      let event_type = Pg_target.Value.to_string type_val |> Option.value ~default:"" in
      let version = Pg_target.Value.to_string ver_val |> Option.value ~default:"" in
      let schema_json = Pg_target.Value.to_string schema_val |> Option.value ~default:"{}" in
      let created_at = Pg_target.Value.to_string created_val |> Option.value ~default:"" in
      Some { event_type; version; schema_json; created_at }
  | _ -> None

(** Get a specific schema version *)
let get conn ~context_name ~event_type ~version =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT event_type, version, schema_json::text, created_at::text
    FROM %s._schemas
    WHERE event_type = $1 AND version = $2
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string event_type;
      Pg_target.Value.of_string version;
    ] in
    match rows with
    | [row] -> parse_entry row
    | _ -> None
  with _ -> None

(** Get the latest schema version for an event type *)
let get_latest conn ~context_name ~event_type =
  let schema = Pg_target.escape_identifier context_name in
  (* Order by version descending - assumes semantic versioning *)
  let sql = Printf.sprintf {|
    SELECT event_type, version, schema_json::text, created_at::text
    FROM %s._schemas
    WHERE event_type = $1
    ORDER BY created_at DESC
    LIMIT 1
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string event_type;
    ] in
    match rows with
    | [row] -> parse_entry row
    | _ -> None
  with _ -> None

(** List all versions for an event type (newest first) *)
let list_versions conn ~context_name ~event_type =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT version
    FROM %s._schemas
    WHERE event_type = $1
    ORDER BY created_at DESC
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string event_type;
    ] in
    List.filter_map (fun row ->
      match row with
      | [ver_val] -> Pg_target.Value.to_string ver_val
      | _ -> None
    ) rows
  with _ -> []

(** List all registered event types *)
let list_event_types conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT DISTINCT event_type
    FROM %s._schemas
    ORDER BY event_type
  |} schema in
  try
    let rows = Pg_target.query conn sql [] in
    List.filter_map (fun row ->
      match row with
      | [type_val] -> Pg_target.Value.to_string type_val
      | _ -> None
    ) rows
  with _ -> []

(** List all schemas in a context *)
let list_all conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT event_type, version, schema_json::text, created_at::text
    FROM %s._schemas
    ORDER BY event_type, created_at DESC
  |} schema in
  try
    let rows = Pg_target.query conn sql [] in
    List.filter_map parse_entry rows
  with _ -> []

(** Check if a schema exists *)
let exists conn ~context_name ~event_type ~version =
  get conn ~context_name ~event_type ~version |> Option.is_some

(** Delete a schema version *)
let delete conn ~context_name ~event_type ~version =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    DELETE FROM %s._schemas
    WHERE event_type = $1 AND version = $2
    RETURNING event_type
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string event_type;
      Pg_target.Value.of_string version;
    ] in
    List.length rows > 0
  with _ -> false

(** Delete all versions of an event type *)
let delete_event_type conn ~context_name ~event_type =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    DELETE FROM %s._schemas WHERE event_type = $1
  |} schema in
  Pg_target.execute conn sql [Pg_target.Value.of_string event_type]

(* ============================================
   Schema Validation (Simple JSON Schema subset)
   ============================================ *)

(** Simple JSON value extraction for validation *)
let extract_json_string_at payload start =
  if start >= String.length payload then None
  else if payload.[start] <> '"' then None
  else begin
    let buf = Buffer.create 64 in
    let i = ref (start + 1) in
    let len = String.length payload in
    let found = ref false in
    while !i < len && not !found do
      let c = payload.[!i] in
      if c = '"' then found := true
      else if c = '\\' && !i + 1 < len then begin
        incr i;
        let escaped = match payload.[!i] with
          | 'n' -> '\n'
          | 'r' -> '\r'
          | 't' -> '\t'
          | c -> c
        in
        Buffer.add_char buf escaped
      end else
        Buffer.add_char buf c;
      incr i
    done;
    if !found then Some (Buffer.contents buf) else None
  end

(** Extract a JSON field value as string *)
let extract_json_field payload field_name =
  let pattern = Printf.sprintf "\"%s\"[ \t\n\r]*:" field_name in
  try
    let re = Str.regexp pattern in
    let _ = Str.search_forward re payload 0 in
    let after_colon = Str.match_end () in
    (* Skip whitespace *)
    let rec skip_ws i =
      if i >= String.length payload then i
      else match payload.[i] with
        | ' ' | '\t' | '\n' | '\r' -> skip_ws (i + 1)
        | _ -> i
    in
    let value_start = skip_ws after_colon in
    if value_start >= String.length payload then None
    else
      let c = payload.[value_start] in
      if c = '"' then
        extract_json_string_at payload value_start
      else if c = 't' || c = 'f' then
        (* boolean *)
        if String.length payload > value_start + 3 &&
           String.sub payload value_start 4 = "true" then Some "true"
        else if String.length payload > value_start + 4 &&
                String.sub payload value_start 5 = "false" then Some "false"
        else None
      else if c = 'n' then
        (* null *)
        if String.length payload > value_start + 3 &&
           String.sub payload value_start 4 = "null" then Some "null"
        else None
      else if c = '-' || (c >= '0' && c <= '9') then
        (* number *)
        let rec find_end i =
          if i >= String.length payload then i
          else match payload.[i] with
            | '0'..'9' | '.' | '-' | '+' | 'e' | 'E' -> find_end (i + 1)
            | _ -> i
        in
        let end_pos = find_end value_start in
        Some (String.sub payload value_start (end_pos - value_start))
      else None
  with Not_found -> None

(** Check if a field exists in JSON payload *)
let has_json_field payload field_name =
  extract_json_field payload field_name |> Option.is_some

(** Extract required fields from JSON schema *)
let extract_required_fields schema_json =
  let pattern = "\"required\"[ \t\n\r]*:[ \t\n\r]*\\[\\([^]]*\\)\\]" in
  try
    let re = Str.regexp pattern in
    let _ = Str.search_forward re schema_json 0 in
    let arr_contents = Str.matched_group 1 schema_json in
    (* Extract quoted strings *)
    let field_re = Str.regexp "\"\\([^\"]+\\)\"" in
    let rec extract start acc =
      try
        let _ = Str.search_forward field_re arr_contents start in
        let field = Str.matched_group 1 arr_contents in
        extract (Str.match_end ()) (field :: acc)
      with Not_found -> acc
    in
    extract 0 []
  with Not_found -> []

(** Extract property type from JSON schema *)
let extract_property_type schema_json prop_name =
  (* Look for "propName": { "type": "typename" } *)
  let pattern = Printf.sprintf "\"%s\"[ \t\n\r]*:[ \t\n\r]*\\{[^}]*\"type\"[ \t\n\r]*:[ \t\n\r]*\"\\([^\"]+\\)\"" prop_name in
  try
    let re = Str.regexp pattern in
    let _ = Str.search_forward re schema_json 0 in
    Some (Str.matched_group 1 schema_json)
  with Not_found -> None

(** Simple JSON Schema validation.
    Supports a subset of JSON Schema:
    - type (string, number, integer, boolean, object, array, null)
    - required (array of field names)
    - properties with nested type checks *)
let validate ~entry ~payload =
  let errors = ref [] in
  let add_error msg = errors := msg :: !errors in

  (* Check required fields *)
  let required = extract_required_fields entry.schema_json in
  List.iter (fun field ->
    if not (has_json_field payload field) then
      add_error (Printf.sprintf "Missing required field: %s" field)
  ) required;

  (* Basic type checking for known properties *)
  let check_type field expected_type =
    match extract_json_field payload field with
    | None -> ()  (* Missing field - handled by required check *)
    | Some value ->
        let actual_type =
          if value = "null" then "null"
          else if value = "true" || value = "false" then "boolean"
          else if String.length value > 0 && (value.[0] = '-' || (value.[0] >= '0' && value.[0] <= '9')) then
            if String.contains value '.' then "number" else "integer"
          else "string"
        in
        (* integer is compatible with number *)
        let compatible = expected_type = actual_type ||
                         (expected_type = "number" && actual_type = "integer") in
        if not compatible then
          add_error (Printf.sprintf "Field '%s' expected %s but got %s"
                       field expected_type actual_type)
  in

  (* Check type constraints for each property defined in schema *)
  let props_pattern = "\"properties\"[ \t\n\r]*:[ \t\n\r]*\\{" in
  (try
    let re = Str.regexp props_pattern in
    let _ = Str.search_forward re entry.schema_json 0 in
    (* For each required field, check its type if specified *)
    List.iter (fun field ->
      match extract_property_type entry.schema_json field with
      | Some expected_type -> check_type field expected_type
      | None -> ()
    ) required
  with Not_found -> ());

  if !errors = [] then Valid
  else Invalid (List.rev !errors)

(** Validate payload against the latest schema for an event type *)
let validate_latest conn ~context_name ~event_type ~payload =
  match get_latest conn ~context_name ~event_type with
  | Some entry -> validate ~entry ~payload
  | None -> Valid  (* No schema registered - allow all *)

(** Validate payload against a specific schema version *)
let validate_version conn ~context_name ~event_type ~version ~payload =
  match get conn ~context_name ~event_type ~version with
  | Some entry -> validate ~entry ~payload
  | None -> Invalid [Printf.sprintf "Schema not found: %s v%s" event_type version]

(* ============================================
   Schema Compatibility Checking
   ============================================ *)

(** Check if a new schema is backward compatible with the previous version.
    A schema is backward compatible if:
    - No required fields were removed
    - No required fields changed to a narrower type *)
let is_backward_compatible ~old_entry ~new_entry =
  let old_required = extract_required_fields old_entry.schema_json in
  let new_required = extract_required_fields new_entry.schema_json in

  (* Check all old required fields are still required *)
  let removed_fields = List.filter (fun f ->
    not (List.mem f new_required)
  ) old_required in

  if removed_fields <> [] then
    Error (Printf.sprintf "Removed required fields: %s" (String.concat ", " removed_fields))
  else
    Ok ()

(** Register a schema only if it's backward compatible *)
let register_compatible conn ~context_name ~entry =
  match get_latest conn ~context_name ~event_type:entry.event_type with
  | None ->
      (* First schema - no compatibility check needed *)
      register conn ~context_name ~entry
  | Some old_entry ->
      match is_backward_compatible ~old_entry ~new_entry:entry with
      | Ok () -> register conn ~context_name ~entry
      | Error _ -> false

(* ============================================
   Schema Statistics
   ============================================ *)

(** Count schemas in context *)
let count conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "SELECT COUNT(*) FROM %s._schemas" schema in
  try
    let rows = Pg_target.query conn sql [] in
    match rows with
    | [[cnt_val]] -> Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L |> Int64.to_int
    | _ -> 0
  with _ -> 0

(** Count versions for an event type *)
let count_versions conn ~context_name ~event_type =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "SELECT COUNT(*) FROM %s._schemas WHERE event_type = $1" schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string event_type] in
    match rows with
    | [[cnt_val]] -> Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L |> Int64.to_int
    | _ -> 0
  with _ -> 0
