(** Upcaster - Schema Evolution via Transform Functions

    Upcasters transform event payloads from older schema versions to newer ones.
    They form a directed graph where each upcaster transforms from one version
    to another. When consuming events, we find the shortest path from the
    stored version to the desired version and apply transforms in sequence.
*)

(** A single upcaster that transforms a payload from one version to another *)
type upcaster = {
  from_version: string;
  to_version: string;
  transform: string -> string;  (* JSON -> JSON transformation *)
}

(** A chain of upcasters to apply in sequence *)
type upcaster_chain = upcaster list

(** Upcaster registration record (for database storage) *)
type upcaster_record = {
  event_type: string;
  from_version: string;
  to_version: string;
  transform_fn: string;  (* Either a Latis function reference or inline JSON patch *)
  created_at: string;
}

(* ============================================
   Upcaster Table Management
   ============================================ *)

(** Ensure upcaster table exists in context schema *)
let ensure_upcaster_table conn ~context_name =
  Pg_target.ensure_context_schema conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    CREATE TABLE IF NOT EXISTS %s._upcasters (
      event_type TEXT NOT NULL,
      from_version TEXT NOT NULL,
      to_version TEXT NOT NULL,
      transform_fn TEXT NOT NULL,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      PRIMARY KEY (event_type, from_version, to_version)
    )
  |} schema in
  Pg_target.execute conn sql [];
  (* Index for event type lookup *)
  let idx_sql = Printf.sprintf {|
    CREATE INDEX IF NOT EXISTS %s_upcasters_type_idx
    ON %s._upcasters (event_type)
  |} context_name schema in
  Pg_target.execute conn idx_sql []

(** Drop upcaster table (for testing) *)
let drop_upcaster_table conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  Pg_target.execute conn (Printf.sprintf "DROP TABLE IF EXISTS %s._upcasters CASCADE" schema) []

(* ============================================
   Upcaster Registration
   ============================================ *)

(** Register an upcaster transformation.
    Returns true if successfully registered, false if already exists. *)
let register conn ~context_name ~record =
  ensure_upcaster_table conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    INSERT INTO %s._upcasters (event_type, from_version, to_version, transform_fn)
    VALUES ($1, $2, $3, $4)
    ON CONFLICT (event_type, from_version, to_version) DO NOTHING
    RETURNING event_type
  |} schema in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_string record.event_type;
    Pg_target.Value.of_string record.from_version;
    Pg_target.Value.of_string record.to_version;
    Pg_target.Value.of_string record.transform_fn;
  ] in
  List.length rows > 0

(** Update an existing upcaster *)
let update conn ~context_name ~record =
  ensure_upcaster_table conn ~context_name;
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    UPDATE %s._upcasters
    SET transform_fn = $4
    WHERE event_type = $1 AND from_version = $2 AND to_version = $3
    RETURNING event_type
  |} schema in
  let rows = Pg_target.query conn sql [
    Pg_target.Value.of_string record.event_type;
    Pg_target.Value.of_string record.from_version;
    Pg_target.Value.of_string record.to_version;
    Pg_target.Value.of_string record.transform_fn;
  ] in
  List.length rows > 0

(* ============================================
   Upcaster Retrieval
   ============================================ *)

(** Parse upcaster record from database row *)
let parse_record row =
  match row with
  | [type_val; from_val; to_val; fn_val; created_val] ->
      let event_type = Pg_target.Value.to_string type_val |> Option.value ~default:"" in
      let from_version = Pg_target.Value.to_string from_val |> Option.value ~default:"" in
      let to_version = Pg_target.Value.to_string to_val |> Option.value ~default:"" in
      let transform_fn = Pg_target.Value.to_string fn_val |> Option.value ~default:"" in
      let created_at = Pg_target.Value.to_string created_val |> Option.value ~default:"" in
      Some { event_type; from_version; to_version; transform_fn; created_at }
  | _ -> None

(** Get a specific upcaster *)
let get conn ~context_name ~event_type ~from_version ~to_version =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT event_type, from_version, to_version, transform_fn, created_at::text
    FROM %s._upcasters
    WHERE event_type = $1 AND from_version = $2 AND to_version = $3
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string event_type;
      Pg_target.Value.of_string from_version;
      Pg_target.Value.of_string to_version;
    ] in
    match rows with
    | [row] -> parse_record row
    | _ -> None
  with _ -> None

(** Get all upcasters for an event type *)
let get_all conn ~context_name ~event_type =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT event_type, from_version, to_version, transform_fn, created_at::text
    FROM %s._upcasters
    WHERE event_type = $1
    ORDER BY created_at
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string event_type;
    ] in
    List.filter_map parse_record rows
  with _ -> []

(** Get upcasters from a specific version *)
let get_from_version conn ~context_name ~event_type ~from_version =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT event_type, from_version, to_version, transform_fn, created_at::text
    FROM %s._upcasters
    WHERE event_type = $1 AND from_version = $2
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string event_type;
      Pg_target.Value.of_string from_version;
    ] in
    List.filter_map parse_record rows
  with _ -> []

(** List all upcasters in a context *)
let list_all conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    SELECT event_type, from_version, to_version, transform_fn, created_at::text
    FROM %s._upcasters
    ORDER BY event_type, created_at
  |} schema in
  try
    let rows = Pg_target.query conn sql [] in
    List.filter_map parse_record rows
  with _ -> []

(** Check if upcaster exists *)
let exists conn ~context_name ~event_type ~from_version ~to_version =
  get conn ~context_name ~event_type ~from_version ~to_version |> Option.is_some

(** Delete an upcaster *)
let delete conn ~context_name ~event_type ~from_version ~to_version =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf {|
    DELETE FROM %s._upcasters
    WHERE event_type = $1 AND from_version = $2 AND to_version = $3
    RETURNING event_type
  |} schema in
  try
    let rows = Pg_target.query conn sql [
      Pg_target.Value.of_string event_type;
      Pg_target.Value.of_string from_version;
      Pg_target.Value.of_string to_version;
    ] in
    List.length rows > 0
  with _ -> false

(* ============================================
   Transform Functions
   ============================================ *)

(** Simple JSON field extraction *)
let extract_json_field payload field_name =
  let pattern = Printf.sprintf "\"%s\"[ \t\n\r]*:" field_name in
  try
    let re = Str.regexp pattern in
    let _ = Str.search_forward re payload 0 in
    let after_colon = Str.match_end () in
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
        (* String value *)
        let buf = Buffer.create 64 in
        let i = ref (value_start + 1) in
        let len = String.length payload in
        let found = ref false in
        while !i < len && not !found do
          let ch = payload.[!i] in
          if ch = '"' then found := true
          else if ch = '\\' && !i + 1 < len then begin
            incr i;
            let escaped = match payload.[!i] with
              | 'n' -> '\n'
              | 'r' -> '\r'
              | 't' -> '\t'
              | c -> c
            in
            Buffer.add_char buf escaped
          end else
            Buffer.add_char buf ch;
          incr i
        done;
        if !found then Some (Printf.sprintf "\"%s\"" (Buffer.contents buf)) else None
      else if c = 't' || c = 'f' || c = 'n' || c = '-' || (c >= '0' && c <= '9') then
        (* Boolean, null, or number *)
        let rec find_end i =
          if i >= String.length payload then i
          else match payload.[i] with
            | ',' | '}' | ']' | ' ' | '\t' | '\n' | '\r' -> i
            | _ -> find_end (i + 1)
        in
        let end_pos = find_end value_start in
        Some (String.sub payload value_start (end_pos - value_start))
      else if c = '{' || c = '[' then
        (* Object or array - need balanced counting *)
        let depth = ref 1 in
        let i = ref (value_start + 1) in
        let len = String.length payload in
        let in_string = ref false in
        while !i < len && !depth > 0 do
          let ch = payload.[!i] in
          if !in_string then begin
            if ch = '"' then in_string := false
            else if ch = '\\' then incr i
          end else begin
            if ch = '"' then in_string := true
            else if ch = '{' || ch = '[' then incr depth
            else if ch = '}' || ch = ']' then decr depth
          end;
          incr i
        done;
        if !depth = 0 then Some (String.sub payload value_start (!i - value_start))
        else None
      else None
  with Not_found -> None

(** Add a field to JSON object *)
let add_json_field payload field_name field_value =
  (* Find the closing brace of the object *)
  let len = String.length payload in
  if len < 2 || payload.[0] <> '{' then payload
  else begin
    (* Find the last } *)
    let rec find_close i depth in_str =
      if i < 0 then None
      else
        let c = payload.[i] in
        if in_str then
          if c = '"' && (i = 0 || payload.[i-1] <> '\\') then
            find_close (i - 1) depth false
          else
            find_close (i - 1) depth true
        else if c = '}' then
          if depth = 0 then Some i
          else find_close (i - 1) (depth - 1) false
        else if c = '{' then find_close (i - 1) (depth + 1) false
        else if c = '"' then find_close (i - 1) depth true
        else find_close (i - 1) depth false
    in
    match find_close (len - 1) 0 false with
    | Some close_pos ->
        let before = String.sub payload 0 close_pos in
        let after = String.sub payload close_pos (len - close_pos) in
        (* Check if object has content *)
        let trimmed = String.trim before in
        let has_content = String.length trimmed > 1 in
        if has_content then
          Printf.sprintf "%s, \"%s\": %s%s" before field_name field_value after
        else
          Printf.sprintf "%s\"%s\": %s%s" before field_name field_value after
    | None -> payload
  end

(** Remove a field from JSON object *)
let remove_json_field payload field_name =
  let pattern = Printf.sprintf ",?[ \t\n\r]*\"%s\"[ \t\n\r]*:[^,}\\]]*" field_name in
  let re = Str.regexp pattern in
  let result = Str.global_replace re "" payload in
  (* Clean up leading comma if needed *)
  let cleaned = Str.global_replace (Str.regexp "{[ \t\n\r]*,") "{" result in
  cleaned

(** Rename a field in JSON object *)
let rename_json_field payload old_name new_name =
  let pattern = Printf.sprintf "\"%s\"[ \t\n\r]*:" old_name in
  let re = Str.regexp pattern in
  Str.global_replace re (Printf.sprintf "\"%s\":" new_name) payload

(** Set default value for a field if missing *)
let set_default_field payload field_name default_value =
  match extract_json_field payload field_name with
  | Some _ -> payload  (* Field exists, don't modify *)
  | None -> add_json_field payload field_name default_value

(* ============================================
   Transform Function Parsing and Execution
   ============================================ *)

(** Parse a transform function specification.
    Supports several formats:
    - "identity" - no transformation
    - "add:field:value" - add a field with value
    - "remove:field" - remove a field
    - "rename:old:new" - rename a field
    - "default:field:value" - set default if missing
    - "latis:function_name" - call a Latis function (not implemented here)
*)
type transform_op =
  | Identity
  | AddField of string * string
  | RemoveField of string
  | RenameField of string * string
  | DefaultField of string * string
  | LatisFunction of string
  | Unknown

let parse_transform_fn fn_spec =
  if fn_spec = "identity" then Identity
  else
    let parts = String.split_on_char ':' fn_spec in
    match parts with
    | ["add"; field; value] -> AddField (field, value)
    | ["remove"; field] -> RemoveField field
    | ["rename"; old_name; new_name] -> RenameField (old_name, new_name)
    | ["default"; field; value] -> DefaultField (field, value)
    | ["latis"; fn_name] -> LatisFunction fn_name
    | _ -> Unknown

(** Apply a single transform operation *)
let apply_transform_op op payload =
  match op with
  | Identity -> payload
  | AddField (field, value) -> add_json_field payload field value
  | RemoveField field -> remove_json_field payload field
  | RenameField (old_name, new_name) -> rename_json_field payload old_name new_name
  | DefaultField (field, value) -> set_default_field payload field value
  | LatisFunction _ -> payload  (* Would need Latis runtime integration *)
  | Unknown -> payload

(** Create an upcaster from a transform specification *)
let make_upcaster ~from_version ~to_version ~transform_fn =
  let op = parse_transform_fn transform_fn in
  {
    from_version;
    to_version;
    transform = apply_transform_op op;
  }

(* ============================================
   Chain Building (Graph Traversal)
   ============================================ *)

(** Build an upcaster chain from one version to another using BFS.
    Returns None if no path exists. *)
let build_chain ~(upcasters : upcaster list) ~from_ver ~to_ver : upcaster_chain option =
  if from_ver = to_ver then Some []  (* No transformation needed *)
  else begin
    (* Build adjacency list from upcasters *)
    let adj = Hashtbl.create 16 in
    List.iter (fun (u : upcaster) ->
      let existing = Hashtbl.find_opt adj u.from_version |> Option.value ~default:[] in
      Hashtbl.replace adj u.from_version ((u.to_version, u) :: existing)
    ) upcasters;

    (* BFS to find shortest path *)
    let queue = Queue.create () in
    let visited = Hashtbl.create 16 in
    let parent = Hashtbl.create 16 in

    Queue.add from_ver queue;
    Hashtbl.add visited from_ver true;

    let found = ref false in
    while not (Queue.is_empty queue) && not !found do
      let current = Queue.pop queue in
      if current = to_ver then found := true
      else begin
        let neighbors = Hashtbl.find_opt adj current |> Option.value ~default:[] in
        List.iter (fun (next_ver, upcaster) ->
          if not (Hashtbl.mem visited next_ver) then begin
            Hashtbl.add visited next_ver true;
            Hashtbl.add parent next_ver (current, upcaster);
            Queue.add next_ver queue
          end
        ) neighbors
      end
    done;

    if not !found then None
    else begin
      (* Reconstruct path *)
      let rec build_path ver acc =
        if ver = from_ver then acc
        else
          let (prev_ver, upcaster) = Hashtbl.find parent ver in
          build_path prev_ver (upcaster :: acc)
      in
      Some (build_path to_ver [])
    end
  end

(** Build chain from database upcaster records *)
let build_chain_from_db conn ~context_name ~event_type ~from_ver ~to_ver =
  let records = get_all conn ~context_name ~event_type in
  let upcasters = List.map (fun r ->
    make_upcaster ~from_version:r.from_version ~to_version:r.to_version ~transform_fn:r.transform_fn
  ) records in
  build_chain ~upcasters ~from_ver ~to_ver

(* ============================================
   Chain Application
   ============================================ *)

(** Apply an upcaster chain to a payload *)
let apply_chain ~chain ~payload =
  List.fold_left (fun p upcaster -> upcaster.transform p) payload chain

(** Apply chain from database for an event type *)
let apply_chain_from_db conn ~context_name ~event_type ~from_ver ~to_ver ~payload =
  match build_chain_from_db conn ~context_name ~event_type ~from_ver ~to_ver with
  | Some chain -> apply_chain ~chain ~payload
  | None -> payload  (* No path found, return unchanged *)

(* ============================================
   Upcaster Chain Validation
   ============================================ *)

(** Check if a chain exists from one version to another *)
let chain_exists conn ~context_name ~event_type ~from_ver ~to_ver =
  build_chain_from_db conn ~context_name ~event_type ~from_ver ~to_ver |> Option.is_some

(** Get all reachable versions from a given version *)
let reachable_versions conn ~context_name ~event_type ~from_ver =
  let records = get_all conn ~context_name ~event_type in
  let upcasters = List.map (fun r ->
    make_upcaster ~from_version:r.from_version ~to_version:r.to_version ~transform_fn:r.transform_fn
  ) records in

  (* Build adjacency list *)
  let adj = Hashtbl.create 16 in
  List.iter (fun (u : upcaster) ->
    let existing = Hashtbl.find_opt adj u.from_version |> Option.value ~default:[] in
    Hashtbl.replace adj u.from_version (u.to_version :: existing)
  ) upcasters;

  (* DFS to find all reachable *)
  let visited = Hashtbl.create 16 in
  let result = ref [] in
  let rec dfs ver =
    if not (Hashtbl.mem visited ver) then begin
      Hashtbl.add visited ver true;
      if ver <> from_ver then result := ver :: !result;
      let neighbors = Hashtbl.find_opt adj ver |> Option.value ~default:[] in
      List.iter dfs neighbors
    end
  in
  dfs from_ver;
  !result

(* ============================================
   Statistics
   ============================================ *)

(** Count upcasters in context *)
let count conn ~context_name =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "SELECT COUNT(*) FROM %s._upcasters" schema in
  try
    let rows = Pg_target.query conn sql [] in
    match rows with
    | [[cnt_val]] -> Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L |> Int64.to_int
    | _ -> 0
  with _ -> 0

(** Count upcasters for an event type *)
let count_for_type conn ~context_name ~event_type =
  let schema = Pg_target.escape_identifier context_name in
  let sql = Printf.sprintf "SELECT COUNT(*) FROM %s._upcasters WHERE event_type = $1" schema in
  try
    let rows = Pg_target.query conn sql [Pg_target.Value.of_string event_type] in
    match rows with
    | [[cnt_val]] -> Pg_target.Value.to_int64 cnt_val |> Option.value ~default:0L |> Int64.to_int
    | _ -> 0
  with _ -> 0
