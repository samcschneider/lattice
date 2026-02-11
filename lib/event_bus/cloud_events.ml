(** CloudEvents - Standard event envelope format (spec v1.0)

    See: https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md
*)

(* Simple Base64 encoding/decoding *)
module Base64 = struct
  let alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

  let encode_string s =
    let len = String.length s in
    let out_len = ((len + 2) / 3) * 4 in
    let out = Bytes.create out_len in
    let rec encode i j =
      if i >= len then j
      else
        let b0 = Char.code s.[i] in
        let b1 = if i + 1 < len then Char.code s.[i + 1] else 0 in
        let b2 = if i + 2 < len then Char.code s.[i + 2] else 0 in
        Bytes.set out j alphabet.[(b0 lsr 2) land 0x3F];
        Bytes.set out (j + 1) alphabet.[((b0 lsl 4) lor (b1 lsr 4)) land 0x3F];
        Bytes.set out (j + 2)
          (if i + 1 < len then alphabet.[((b1 lsl 2) lor (b2 lsr 6)) land 0x3F] else '=');
        Bytes.set out (j + 3)
          (if i + 2 < len then alphabet.[b2 land 0x3F] else '=');
        encode (i + 3) (j + 4)
    in
    let _ = encode 0 0 in
    Bytes.to_string out

  let decode_char c =
    if c >= 'A' && c <= 'Z' then Char.code c - Char.code 'A'
    else if c >= 'a' && c <= 'z' then Char.code c - Char.code 'a' + 26
    else if c >= '0' && c <= '9' then Char.code c - Char.code '0' + 52
    else if c = '+' then 62
    else if c = '/' then 63
    else 0

  let decode_exn s =
    let len = String.length s in
    if len mod 4 <> 0 then failwith "Invalid base64 length";
    let pad = if len >= 2 && s.[len - 1] = '=' then
        (if s.[len - 2] = '=' then 2 else 1)
      else 0 in
    let out_len = (len / 4) * 3 - pad in
    let out = Bytes.create out_len in
    let rec decode i j =
      if i >= len then ()
      else
        let c0 = decode_char s.[i] in
        let c1 = decode_char s.[i + 1] in
        let c2 = decode_char s.[i + 2] in
        let c3 = decode_char s.[i + 3] in
        if j < out_len then Bytes.set out j (Char.chr ((c0 lsl 2) lor (c1 lsr 4)));
        if j + 1 < out_len then Bytes.set out (j + 1) (Char.chr (((c1 land 0xF) lsl 4) lor (c2 lsr 2)));
        if j + 2 < out_len then Bytes.set out (j + 2) (Char.chr (((c2 land 0x3) lsl 6) lor c3));
        decode (i + 4) (j + 3)
    in
    decode 0 0;
    Bytes.to_string out
end

(* ============================================
   CloudEvents Core Attributes
   ============================================ *)

type specversion = V1_0

type content_type =
  | Json
  | Protobuf
  | Avro
  | Binary

type cloud_event = {
  (* Required attributes *)
  id: string;                        (* Unique event identifier *)
  source: string;                    (* URI identifying the event producer *)
  specversion: specversion;          (* CloudEvents spec version *)
  type_: string;                     (* Event type (e.g., "com.orders.order.placed") *)

  (* Optional attributes *)
  datacontenttype: content_type option;
  dataschema: string option;         (* URI to schema *)
  subject: string option;            (* Subject of event (e.g., actor ID) *)
  time: float option;                (* Timestamp (Unix epoch) *)

  (* Extension attributes *)
  extensions: (string * string) list;

  (* Data payload *)
  data: bytes;
}

(* ============================================
   Standard Extensions
   ============================================ *)

(* Effects platform extensions *)
let ext_schema_version = "effectsschemaversion"  (* e.g., "1.2.0" *)
let ext_correlation_id = "effectscorrelationid"  (* For tracing *)
let ext_causation_id = "effectscausationid"      (* What caused this event *)
let ext_actor_id = "effectsactorid"              (* Source actor *)
let ext_sequence = "effectssequence"             (* Per-actor sequence *)

(* ============================================
   Constructors
   ============================================ *)

let () = Random.self_init ()

let make_id () =
  (* Simple UUID v4-like ID *)
  let r1 = Random.bits () land 0xFFFFFFFF in
  let r2 = Random.bits () land 0xFFFF in
  let r3 = 0x4000 lor (Random.bits () land 0x0FFF) in  (* Version 4 *)
  let r4 = 0x8000 lor (Random.bits () land 0x3FFF) in  (* Variant 1 *)
  let r5 = Int64.logand (Random.int64 Int64.max_int) 0xFFFFFFFFFFFFL in
  Printf.sprintf "%08x-%04x-%04x-%04x-%012Lx" r1 r2 r3 r4 r5

let create
    ~source
    ~type_
    ?(id = make_id ())
    ?(datacontenttype = Some Json)
    ?dataschema
    ?subject
    ?(time = Some (Unix.gettimeofday ()))
    ?(extensions = [])
    ~data
    ()
  =
  {
    id;
    source;
    specversion = V1_0;
    type_;
    datacontenttype;
    dataschema;
    subject;
    time;
    extensions;
    data;
  }

(* Create from actor publish *)
let from_actor_publish
    ~actor_type
    ~actor_id
    ~event_type
    ~schema_version
    ?correlation_id
    ?causation_id
    ~sequence
    ~data
    ()
  =
  let source = Printf.sprintf "/actors/%s/%s" actor_type actor_id in
  let extensions = [
    (ext_actor_id, actor_id);
    (ext_sequence, Int64.to_string sequence);
    (ext_schema_version, schema_version);
  ] @ (match correlation_id with Some id -> [(ext_correlation_id, id)] | None -> [])
    @ (match causation_id with Some id -> [(ext_causation_id, id)] | None -> [])
  in
  create
    ~source
    ~type_:event_type
    ~subject:actor_id
    ~extensions
    ~data
    ()

(* ============================================
   Accessors
   ============================================ *)

let get_extension event key =
  List.assoc_opt key event.extensions

let get_correlation_id event =
  get_extension event ext_correlation_id

let get_causation_id event =
  get_extension event ext_causation_id

let get_schema_version event =
  get_extension event ext_schema_version

let get_actor_id event =
  get_extension event ext_actor_id

let get_sequence event =
  get_extension event ext_sequence |> Option.map Int64.of_string

(* ============================================
   JSON Serialization
   ============================================ *)

let content_type_to_string = function
  | Json -> "application/json"
  | Protobuf -> "application/protobuf"
  | Avro -> "application/avro"
  | Binary -> "application/octet-stream"

let content_type_of_string = function
  | "application/json" -> Some Json
  | "application/protobuf" -> Some Protobuf
  | "application/avro" -> Some Avro
  | "application/octet-stream" -> Some Binary
  | _ -> None

let specversion_to_string = function
  | V1_0 -> "1.0"

let to_json event =
  let base = [
    ("id", `String event.id);
    ("source", `String event.source);
    ("specversion", `String (specversion_to_string event.specversion));
    ("type", `String event.type_);
  ] in
  let optional =
    (match event.datacontenttype with
     | Some ct -> [("datacontenttype", `String (content_type_to_string ct))]
     | None -> [])
    @ (match event.dataschema with
       | Some s -> [("dataschema", `String s)]
       | None -> [])
    @ (match event.subject with
       | Some s -> [("subject", `String s)]
       | None -> [])
    @ (match event.time with
       | Some t -> [("time", `String (Printf.sprintf "%.3f" t))]
       | None -> [])
  in
  let extensions = List.map (fun (k, v) -> (k, `String v)) event.extensions in
  let data_field =
    match event.datacontenttype with
    | Some Json ->
        (* Try to parse as JSON, fallback to base64 *)
        (try
          let json = Yojson.Basic.from_string (Bytes.to_string event.data) in
          [("data", json)]
        with _ ->
          [("data_base64", `String (Base64.encode_string (Bytes.to_string event.data)))])
    | _ ->
        [("data_base64", `String (Base64.encode_string (Bytes.to_string event.data)))]
  in
  `Assoc (base @ optional @ extensions @ data_field)

let to_json_string event =
  Yojson.Basic.to_string (to_json event)

let of_json json =
  let open Yojson.Basic.Util in
  try
    let id = json |> member "id" |> to_string in
    let source = json |> member "source" |> to_string in
    let type_ = json |> member "type" |> to_string in
    let datacontenttype =
      match json |> member "datacontenttype" |> to_string_option with
      | Some s -> content_type_of_string s
      | None -> None
    in
    let dataschema = json |> member "dataschema" |> to_string_option in
    let subject = json |> member "subject" |> to_string_option in
    let time =
      json |> member "time" |> to_string_option
      |> Option.map float_of_string
    in
    (* Collect extensions (any field not in standard set) *)
    let standard_fields = [
      "id"; "source"; "specversion"; "type";
      "datacontenttype"; "dataschema"; "subject"; "time";
      "data"; "data_base64"
    ] in
    let extensions =
      match json with
      | `Assoc fields ->
          List.filter_map (fun (k, v) ->
            if List.mem k standard_fields then None
            else match v with `String s -> Some (k, s) | _ -> None
          ) fields
      | _ -> []
    in
    (* Get data *)
    let data =
      match json |> member "data_base64" |> to_string_option with
      | Some b64 -> Bytes.of_string (Base64.decode_exn b64)
      | None ->
          match json |> member "data" with
          | `Null -> Bytes.empty
          | other -> Bytes.of_string (Yojson.Basic.to_string other)
    in
    Ok {
      id;
      source;
      specversion = V1_0;
      type_;
      datacontenttype;
      dataschema;
      subject;
      time;
      extensions;
      data;
    }
  with e ->
    Error (Printexc.to_string e)

let of_json_string s =
  try of_json (Yojson.Basic.from_string s)
  with e -> Error (Printexc.to_string e)
