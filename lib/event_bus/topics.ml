(** Topics - Named event channels with schema associations

    Topic naming convention:
      {domain}.{entity}.{event-type}   e.g., orders.order.placed
      {domain}.{event-type}            e.g., payments.completed
      {domain}.*                       wildcard subscription
*)

(* ============================================
   Topic Types
   ============================================ *)

type retention_policy =
  | Forever                          (* Keep all events *)
  | Duration of int                  (* Keep for N milliseconds *)
  | MaxEvents of int                 (* Keep last N events *)
  | MaxSize of int                   (* Keep up to N bytes *)

type topic_config = {
  name: string;
  schema_type: string option;        (* Event type name *)
  schema_version: string option;     (* Schema version *)
  retention: retention_policy;
  partitions: int;                   (* For load balancing *)
  owner_context: string option;      (* Which BC owns this topic *)
}

type topic_info = {
  config: topic_config;
  created_at: float;
  event_count: int64;
  last_event_at: float option;
}

(* ============================================
   Topic Pattern Matching
   ============================================ *)

type topic_pattern =
  | Exact of string                  (* "orders.order.placed" *)
  | Prefix of string                 (* "orders.order.*" -> matches prefix *)
  | Wildcard of string               (* "orders.*" -> matches domain *)

let parse_pattern s =
  if String.length s > 0 && s.[String.length s - 1] = '*' then
    let prefix = String.sub s 0 (String.length s - 1) in
    if String.length prefix > 0 && prefix.[String.length prefix - 1] = '.' then
      Prefix (String.sub prefix 0 (String.length prefix - 1))
    else
      Wildcard prefix
  else
    Exact s

let pattern_matches pattern topic_name =
  match pattern with
  | Exact name -> name = topic_name
  | Prefix prefix ->
      String.length topic_name > String.length prefix &&
      String.sub topic_name 0 (String.length prefix) = prefix
  | Wildcard prefix ->
      String.length topic_name >= String.length prefix &&
      String.sub topic_name 0 (String.length prefix) = prefix

(* ============================================
   Topic Validation
   ============================================ *)

let valid_topic_char c =
  (c >= 'a' && c <= 'z') ||
  (c >= 'A' && c <= 'Z') ||
  (c >= '0' && c <= '9') ||
  c = '.' || c = '-' || c = '_'

let validate_topic_name name =
  if String.length name = 0 then
    Error "Topic name cannot be empty"
  else if String.length name > 255 then
    Error "Topic name too long (max 255 characters)"
  else if not (String.for_all valid_topic_char name) then
    Error "Topic name contains invalid characters"
  else if name.[0] = '.' || name.[String.length name - 1] = '.' then
    Error "Topic name cannot start or end with '.'"
  else if String.contains name '.' then
    let parts = String.split_on_char '.' name in
    if List.exists (fun p -> String.length p = 0) parts then
      Error "Topic name cannot have empty segments"
    else
      Ok name
  else
    Ok name

(* ============================================
   Topic Registry
   ============================================ *)

module TopicRegistry = struct
  type t = {
    topics: (string, topic_info) Hashtbl.t;
    lock: Mutex.t;
  }

  let create () = {
    topics = Hashtbl.create 64;
    lock = Mutex.create ();
  }

  let with_lock t f =
    Mutex.lock t.lock;
    match f () with
    | result -> Mutex.unlock t.lock; result
    | exception e -> Mutex.unlock t.lock; raise e

  let register t config =
    with_lock t (fun () ->
      match validate_topic_name config.name with
      | Error e -> Error e
      | Ok _ ->
          if Hashtbl.mem t.topics config.name then
            Error (Printf.sprintf "Topic '%s' already exists" config.name)
          else begin
            let info = {
              config;
              created_at = Unix.gettimeofday ();
              event_count = 0L;
              last_event_at = None;
            } in
            Hashtbl.add t.topics config.name info;
            Ok info
          end
    )

  let get t name =
    with_lock t (fun () ->
      Hashtbl.find_opt t.topics name
    )

  let exists t name =
    with_lock t (fun () ->
      Hashtbl.mem t.topics name
    )

  let list t =
    with_lock t (fun () ->
      Hashtbl.fold (fun _ info acc -> info :: acc) t.topics []
    )

  let list_matching t pattern =
    with_lock t (fun () ->
      let pat = parse_pattern pattern in
      Hashtbl.fold (fun name info acc ->
        if pattern_matches pat name then info :: acc else acc
      ) t.topics []
    )

  let update_stats t name ~event_count ~last_event_at =
    with_lock t (fun () ->
      match Hashtbl.find_opt t.topics name with
      | Some info ->
          let updated = {
            info with
            event_count;
            last_event_at = Some last_event_at;
          } in
          Hashtbl.replace t.topics name updated;
          Some updated
      | None -> None
    )

  let delete t name =
    with_lock t (fun () ->
      if Hashtbl.mem t.topics name then begin
        Hashtbl.remove t.topics name;
        true
      end else
        false
    )
end

(* ============================================
   Default Topic Configuration
   ============================================ *)

let default_config name = {
  name;
  schema_type = None;
  schema_version = None;
  retention = Duration (7 * 24 * 60 * 60 * 1000);  (* 7 days *)
  partitions = 1;
  owner_context = None;
}

let with_schema config ~schema_type ~schema_version =
  { config with schema_type = Some schema_type; schema_version = Some schema_version }

let with_retention config retention =
  { config with retention }

let with_partitions config partitions =
  { config with partitions = max 1 partitions }

let with_owner config owner_context =
  { config with owner_context = Some owner_context }
