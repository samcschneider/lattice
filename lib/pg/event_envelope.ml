(** Event Envelope - CloudEvents-compatible envelope for event subsystem

    Provides a standard envelope format for events in the WAL-backed event bus.
    Compatible with CloudEvents spec v1.0 but tailored for context-scoped events.
*)

(* ============================================
   Topic Types
   ============================================ *)

(** Topic identifier - scoped to a bounded context *)
type topic = {
  context: string;      (* Bounded context name *)
  name: string;         (* Topic name within context *)
}

(** Convert topic to string representation: "context.name" *)
let topic_to_string t =
  Printf.sprintf "%s.%s" t.context t.name

(** Parse topic from string "context.name" or "name" (uses default context) *)
let topic_of_string ?(default_context="default") s =
  match String.index_opt s '.' with
  | Some idx ->
      let context = String.sub s 0 idx in
      let name = String.sub s (idx + 1) (String.length s - idx - 1) in
      { context; name }
  | None ->
      { context = default_context; name = s }

(** Create a topic *)
let make_topic ~context ~name = { context; name }

(** Topic pattern matching for subscriptions *)
type topic_pattern =
  | ExactTopic of topic            (* Match exact topic *)
  | ContextWildcard of string      (* Match all topics in context: "context.*" *)
  | FullWildcard                   (* Match all topics: "*" *)

(** Parse topic pattern from string *)
let parse_topic_pattern s =
  if s = "*" then FullWildcard
  else if String.length s > 2 && String.sub s (String.length s - 2) 2 = ".*" then
    let context = String.sub s 0 (String.length s - 2) in
    ContextWildcard context
  else
    ExactTopic (topic_of_string s)

(** Check if a topic matches a pattern *)
let topic_matches_pattern pattern topic =
  match pattern with
  | ExactTopic t -> t.context = topic.context && t.name = topic.name
  | ContextWildcard ctx -> ctx = topic.context
  | FullWildcard -> true

(* ============================================
   Event Envelope Types
   ============================================ *)

(** CloudEvents-compatible event envelope *)
type event_envelope = {
  id: string;                           (* UUID - unique event identifier *)
  source: string;                       (* URI identifying producer: "context/aggregate" *)
  type_: string;                        (* Event type name, e.g., "OrderCreated" *)
  type_version: string;                 (* Schema version, e.g., "1.0" *)
  time: Hlc.t;                          (* HLC timestamp for ordering and causality *)
  data: string;                         (* JSON payload *)
  metadata: (string * string) list;     (* Extension attributes *)
}

(* ============================================
   UUID Generation
   ============================================ *)

let () = Random.self_init ()

(** Generate a UUID v4-like identifier *)
let make_uuid () =
  let r1 = Random.bits () land 0xFFFFFFFF in
  let r2 = Random.bits () land 0xFFFF in
  let r3 = 0x4000 lor (Random.bits () land 0x0FFF) in  (* Version 4 *)
  let r4 = 0x8000 lor (Random.bits () land 0x3FFF) in  (* Variant 1 *)
  let r5 = Int64.logand (Random.int64 Int64.max_int) 0xFFFFFFFFFFFFL in
  Printf.sprintf "%08x-%04x-%04x-%04x-%012Lx" r1 r2 r3 r4 r5

(* ============================================
   Envelope Construction
   ============================================ *)

(** Create a new event envelope *)
let create_envelope
    ~source
    ~type_
    ~version
    ~data
    ?(metadata=[])
    ?id
    ?time
    ()
  =
  let id = match id with Some i -> i | None -> make_uuid () in
  let time = match time with Some t -> t | None -> Hlc.create ~node_id:0 in
  {
    id;
    source;
    type_;
    type_version = version;
    time;
    data;
    metadata;
  }

(** Create envelope for an actor event *)
let from_actor
    ~context_name
    ~actor_type
    ~actor_id
    ~event_type
    ~version
    ~data
    ?(metadata=[])
    ()
  =
  let source = Printf.sprintf "%s/%s/%s" context_name actor_type actor_id in
  create_envelope ~source ~type_:event_type ~version ~data ~metadata ()

(* ============================================
   JSON Serialization Helpers
   ============================================ *)

(** Escape a string for JSON output *)
let escape_json_string s =
  let buf = Buffer.create (String.length s) in
  String.iter (fun c ->
    match c with
    | '"' -> Buffer.add_string buf "\\\""
    | '\\' -> Buffer.add_string buf "\\\\"
    | '\n' -> Buffer.add_string buf "\\n"
    | '\r' -> Buffer.add_string buf "\\r"
    | '\t' -> Buffer.add_string buf "\\t"
    | c when Char.code c < 32 ->
        Buffer.add_string buf (Printf.sprintf "\\u%04x" (Char.code c))
    | c -> Buffer.add_char buf c
  ) s;
  Buffer.contents buf

(** Unescape a JSON string *)
let unescape_json_string s =
  let buf = Buffer.create (String.length s) in
  let len = String.length s in
  let rec loop i =
    if i >= len then ()
    else if s.[i] = '\\' && i + 1 < len then begin
      (match s.[i+1] with
       | 'n' -> Buffer.add_char buf '\n'
       | 'r' -> Buffer.add_char buf '\r'
       | 't' -> Buffer.add_char buf '\t'
       | '"' -> Buffer.add_char buf '"'
       | '\\' -> Buffer.add_char buf '\\'
       | 'u' when i + 5 < len ->
           (* Parse \uXXXX *)
           let hex = String.sub s (i + 2) 4 in
           (try
              let code = int_of_string ("0x" ^ hex) in
              Buffer.add_char buf (Char.chr (code land 0xFF))
            with _ -> Buffer.add_string buf "\\u"; Buffer.add_string buf hex);
           loop (i + 6); (* Skip the extra 4 chars *)
           ()
       | c -> Buffer.add_char buf '\\'; Buffer.add_char buf c);
      loop (i + 2)
    end else begin
      Buffer.add_char buf s.[i];
      loop (i + 1)
    end
  in
  loop 0;
  Buffer.contents buf

(* ============================================
   Envelope JSON Serialization
   ============================================ *)

(** Convert envelope to JSON string *)
let to_json env =
  let metadata_json =
    if env.metadata = [] then ""
    else
      let fields = List.map (fun (k, v) ->
        Printf.sprintf "\"%s\": \"%s\"" (escape_json_string k) (escape_json_string v)
      ) env.metadata in
      ", " ^ String.concat ", " fields
  in
  Printf.sprintf {|{
  "id": "%s",
  "source": "%s",
  "type": "%s",
  "type_version": "%s",
  "time_wall_ms": %Ld,
  "time_logical": %d,
  "time_node_id": %d,
  "data": %s%s
}|}
    (escape_json_string env.id)
    (escape_json_string env.source)
    (escape_json_string env.type_)
    (escape_json_string env.type_version)
    (Hlc.box_int64 env.time.Hlc.wall_ms)
    env.time.Hlc.logical
    env.time.Hlc.node_id
    env.data  (* data is already JSON, don't escape *)
    metadata_json

(** Extract a JSON string value starting at position, handling escapes
    Returns (content, end_position) where content is the string content without quotes *)
let extract_json_string_at json start =
  if start >= String.length json || json.[start] <> '"' then None
  else begin
    let buf = Buffer.create 64 in
    let pos = ref (start + 1) in
    let done_ = ref false in
    while not !done_ && !pos < String.length json do
      let c = json.[!pos] in
      if c = '"' then
        done_ := true
      else if c = '\\' && !pos + 1 < String.length json then begin
        let next = json.[!pos + 1] in
        (match next with
         | 'n' -> Buffer.add_char buf '\n'
         | 'r' -> Buffer.add_char buf '\r'
         | 't' -> Buffer.add_char buf '\t'
         | '"' -> Buffer.add_char buf '"'
         | '\\' -> Buffer.add_char buf '\\'
         | '/' -> Buffer.add_char buf '/'
         | 'u' when !pos + 5 < String.length json ->
             let hex = String.sub json (!pos + 2) 4 in
             (try
                let code = int_of_string ("0x" ^ hex) in
                if code < 128 then Buffer.add_char buf (Char.chr code)
                else Buffer.add_char buf '?'  (* Non-ASCII, simplified handling *)
              with _ -> Buffer.add_string buf "\\u"; Buffer.add_string buf hex);
             pos := !pos + 4
         | _ -> Buffer.add_char buf '\\'; Buffer.add_char buf next);
        pos := !pos + 2
      end else begin
        Buffer.add_char buf c;
        incr pos
      end
    done;
    if !done_ then Some (Buffer.contents buf, !pos + 1)
    else None
  end

(** Extract a string field from JSON *)
let extract_string json field =
  (* Find "field": *)
  let pattern = Printf.sprintf "\"%s\"[ \t\n]*:[ \t\n]*" field in
  let re = Str.regexp pattern in
  try
    let _ = Str.search_forward re json 0 in
    let value_start = Str.match_end () in
    match extract_json_string_at json value_start with
    | Some (content, _) -> Some content
    | None -> None
  with Not_found -> None

(** Extract an int field from JSON *)
let extract_int json field =
  let pattern = Printf.sprintf "\"%s\"[ \t\n]*:[ \t\n]*\\(-?[0-9]+\\)" field in
  let re = Str.regexp pattern in
  try
    let _ = Str.search_forward re json 0 in
    Some (int_of_string (Str.matched_group 1 json))
  with Not_found | Failure _ -> None

(** Extract an int64 field from JSON *)
let extract_int64 json field =
  let pattern = Printf.sprintf "\"%s\"[ \t\n]*:[ \t\n]*\\(-?[0-9]+\\)" field in
  let re = Str.regexp pattern in
  try
    let _ = Str.search_forward re json 0 in
    Some (Int64.of_string (Str.matched_group 1 json))
  with Not_found | Failure _ -> None

(** Extract the data field (which is embedded JSON) *)
let extract_data json =
  (* Find "data": and then extract the JSON value *)
  let pattern = Str.regexp "\"data\"[ \t\n]*:[ \t\n]*" in
  try
    let _ = Str.search_forward pattern json 0 in
    let data_start = Str.match_end () in
    (* Find the matching end - could be object, array, string, number, bool, null *)
    let first_char = json.[data_start] in
    if first_char = '{' || first_char = '[' then begin
      (* Find matching bracket *)
      let open_char = first_char in
      let close_char = if first_char = '{' then '}' else ']' in
      let depth = ref 1 in
      let pos = ref (data_start + 1) in
      let in_string = ref false in
      while !depth > 0 && !pos < String.length json do
        let c = json.[!pos] in
        if !in_string then begin
          if c = '"' && json.[!pos - 1] <> '\\' then in_string := false
        end else begin
          if c = '"' then in_string := true
          else if c = open_char then incr depth
          else if c = close_char then decr depth
        end;
        incr pos
      done;
      Some (String.sub json data_start (!pos - data_start))
    end else if first_char = '"' then begin
      (* String value *)
      let pos = ref (data_start + 1) in
      while !pos < String.length json && not (json.[!pos] = '"' && json.[!pos - 1] <> '\\') do
        incr pos
      done;
      Some (String.sub json data_start (!pos - data_start + 1))
    end else begin
      (* Number, bool, or null *)
      let end_pattern = Str.regexp "[,}\n\r\t ]" in
      let end_pos = try Str.search_forward end_pattern json data_start with Not_found -> String.length json in
      Some (String.sub json data_start (end_pos - data_start))
    end
  with _ -> None

(** Extract metadata fields (all fields except known ones) *)
let extract_metadata json =
  let known_fields = ["id"; "source"; "type"; "type_version"; "time_wall_ms"; "time_logical"; "time_node_id"; "data"] in
  (* Find all "key": "value" pairs *)
  let re = Str.regexp "\"\\([^\"]+\\)\"[ \t\n]*:[ \t\n]*\"\\([^\"]*\\)\"" in
  let rec find_all start acc =
    try
      let _ = Str.search_forward re json start in
      let key = Str.matched_group 1 json in
      let value = Str.matched_group 2 json in
      let next_start = Str.match_end () in
      if List.mem key known_fields then
        find_all next_start acc
      else
        find_all next_start ((unescape_json_string key, unescape_json_string value) :: acc)
    with Not_found -> List.rev acc
  in
  find_all 0 []

(** Parse envelope from JSON string *)
let of_json json =
  let id = extract_string json "id" |> Option.value ~default:"" in
  let source = extract_string json "source" |> Option.value ~default:"" in
  let type_ = extract_string json "type" |> Option.value ~default:"" in
  let type_version = extract_string json "type_version" |> Option.value ~default:"1.0" in
  let wall_ms = extract_int64 json "time_wall_ms" |> Option.value ~default:0L in
  let logical = extract_int json "time_logical" |> Option.value ~default:0 in
  let node_id = extract_int json "time_node_id" |> Option.value ~default:0 in
  let data = extract_data json |> Option.value ~default:"{}" in
  let metadata = extract_metadata json in
  let time = { Hlc.wall_ms = Hlc.unbox_int64 wall_ms; logical; node_id } in
  {
    id;
    source;
    type_;
    type_version;
    time;
    data;
    metadata;
  }

(* ============================================
   Envelope Accessors
   ============================================ *)

(** Get a metadata value by key *)
let get_metadata env key =
  List.assoc_opt key env.metadata

(** Add or update metadata *)
let with_metadata env key value =
  let metadata = List.filter (fun (k, _) -> k <> key) env.metadata in
  { env with metadata = (key, value) :: metadata }

(** Get envelope HLC as int64 for storage/comparison *)
let hlc_to_int64 env = Hlc.to_int64 env.time

(** Compare two envelopes by HLC time *)
let compare_by_time e1 e2 = Hlc.compare e1.time e2.time

(* ============================================
   Topic Table Name Generation
   ============================================ *)

(** Generate the SQL table name for a topic's events
    Format: _events_{topic_name}
    The table is created in the context's schema *)
let topic_table_name topic =
  Printf.sprintf "_events_%s" topic.name

(** Generate the fully qualified table name: schema.table *)
let topic_table_fqn topic =
  Printf.sprintf "%s.%s" topic.context (topic_table_name topic)
