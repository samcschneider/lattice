(** Kafka wire protocol encoding/decoding — big-endian throughout.

    Supports pre-flexible versions only (no tagged fields / compact encoding).
    Request framing: 4-byte big-endian size prefix per message. *)

open Kafka_types

(* --- CRC-32C external bindings --- *)

external crc32c : string -> int32 = "kafka_crc32c"
external crc32c_bytes : bytes -> int -> int -> int32 = "kafka_crc32c_bytes"

(* --- Encoder (writes into a growing buffer) --- *)

module Enc = struct
  type t = {
    mutable buf: bytes;
    mutable pos: int;
  }

  let create ?(capacity=4096) () =
    { buf = Bytes.create capacity; pos = 0 }

  let ensure t n =
    let needed = t.pos + n in
    if needed > Bytes.length t.buf then begin
      let new_cap = max needed (Bytes.length t.buf * 2) in
      let new_buf = Bytes.create new_cap in
      Bytes.blit t.buf 0 new_buf 0 t.pos;
      t.buf <- new_buf
    end

  let int8 t v =
    ensure t 1;
    Bytes.set_uint8 t.buf t.pos v;
    t.pos <- t.pos + 1

  let int16 t v =
    ensure t 2;
    Bytes.set_int16_be t.buf t.pos v;
    t.pos <- t.pos + 2

  let int32 t v =
    ensure t 4;
    Bytes.set_int32_be t.buf t.pos v;
    t.pos <- t.pos + 4

  let int64 t v =
    ensure t 8;
    Bytes.set_int64_be t.buf t.pos v;
    t.pos <- t.pos + 8

  let bool t v = int8 t (if v then 1 else 0)

  let raw_bytes t b off len =
    ensure t len;
    Bytes.blit b off t.buf t.pos len;
    t.pos <- t.pos + len

  let raw_string t s =
    let len = String.length s in
    ensure t len;
    Bytes.blit_string s 0 t.buf t.pos len;
    t.pos <- t.pos + len

  (* Kafka string: int16 length + data *)
  let string t s =
    let len = String.length s in
    int16 t len;
    raw_string t s

  (* Kafka nullable string: int16 length (-1 for null) + data *)
  let nullable_string t = function
    | None -> int16 t (-1)
    | Some s -> string t s

  (* Kafka bytes: int32 length + data *)
  let kafka_bytes t b =
    let len = Bytes.length b in
    int32 t (Int32.of_int len);
    raw_bytes t b 0 len

  (* Kafka nullable bytes: int32 length (-1 for null) + data *)
  let nullable_bytes t = function
    | None -> int32 t (-1l)
    | Some b -> kafka_bytes t b

  (* Kafka array: int32 count + elements *)
  let array t items encode_item =
    int32 t (Int32.of_int (List.length items));
    List.iter (encode_item t) items

  (* Kafka nullable array *)
  let nullable_array t items encode_item =
    match items with
    | None -> int32 t (-1l)
    | Some items -> array t items encode_item

  (* --- Compact encoding (flexible versions, KIP-482) --- *)

  (* Unsigned varint for compact lengths *)
  let unsigned_varint t v =
    let v = ref v in
    while !v > 0x7F do
      int8 t ((!v land 0x7F) lor 0x80);
      v := !v lsr 7
    done;
    int8 t (!v land 0x7F)

  (* Compact string: unsigned_varint(len+1) + data. 0 = null *)
  let compact_string t s =
    let len = String.length s in
    unsigned_varint t (len + 1);
    raw_string t s

  let compact_nullable_string t = function
    | None -> unsigned_varint t 0
    | Some s -> compact_string t s

  (* Compact array: unsigned_varint(count+1) + elements. 0 = null *)
  let compact_array t items encode_item =
    unsigned_varint t (List.length items + 1);
    List.iter (encode_item t) items

  (* Tagged fields: varint(0) = no tagged fields *)
  let tagged_fields t = unsigned_varint t 0

  let to_bytes t = Bytes.sub t.buf 0 t.pos
  let to_string t = Bytes.sub_string t.buf 0 t.pos

  (* Access the internal buffer directly — avoids copy.
     Returns (buf, len). Valid data is buf[0..len-1]. *)
  let contents t = (t.buf, t.pos)

  (* Write the 4-byte size-prefixed framed message *)
  let with_size_prefix t f =
    (* Reserve 4 bytes for size *)
    let size_pos = t.pos in
    int32 t 0l;
    f ();
    let msg_len = t.pos - size_pos - 4 in
    Bytes.set_int32_be t.buf size_pos (Int32.of_int msg_len)
end

(* --- Decoder (reads from a buffer) --- *)

module Dec = struct
  type t = {
    buf: bytes;
    len: int;
    mutable pos: int;
  }

  exception Short_read
  exception Protocol_error of string

  let create buf ~off ~len =
    { buf; len = off + len; pos = off }

  let of_bytes buf =
    { buf; len = Bytes.length buf; pos = 0 }

  let of_string s =
    let buf = Bytes.of_string s in
    { buf; len = Bytes.length buf; pos = 0 }

  let remaining t = t.len - t.pos

  let check t n =
    if t.pos + n > t.len then raise Short_read

  let int8 t =
    check t 1;
    let v = Bytes.get_uint8 t.buf t.pos in
    t.pos <- t.pos + 1;
    v

  let int16 t =
    check t 2;
    let v = Bytes.get_int16_be t.buf t.pos in
    t.pos <- t.pos + 2;
    v

  let int32 t =
    check t 4;
    let v = Bytes.get_int32_be t.buf t.pos in
    t.pos <- t.pos + 4;
    v

  let int64 t =
    check t 8;
    let v = Bytes.get_int64_be t.buf t.pos in
    t.pos <- t.pos + 8;
    v

  let bool t = int8 t <> 0

  let raw_bytes t n =
    check t n;
    let b = Bytes.sub t.buf t.pos n in
    t.pos <- t.pos + n;
    b

  (** Zero-copy variant: returns (buf, off, len) view without copying. *)
  let raw_bytes_view t n =
    check t n;
    let off = t.pos in
    t.pos <- t.pos + n;
    (t.buf, off, n)

  let raw_string t n =
    check t n;
    let s = Bytes.sub_string t.buf t.pos n in
    t.pos <- t.pos + n;
    s

  let string t =
    let len = int16 t in
    if len < 0 then raise (Protocol_error "negative string length");
    raw_string t len

  let nullable_string t =
    let len = int16 t in
    if len < 0 then None
    else Some (raw_string t len)

  let kafka_bytes t =
    let len = Int32.to_int (int32 t) in
    if len < 0 then raise (Protocol_error "negative bytes length");
    raw_bytes t len

  let nullable_bytes t =
    let len = Int32.to_int (int32 t) in
    if len < 0 then None
    else Some (raw_bytes t len)

  let array t decode_item =
    let count = Int32.to_int (int32 t) in
    if count < 0 then raise (Protocol_error "negative array count");
    List.init count (fun _ -> decode_item t)

  let nullable_array t decode_item =
    let count = Int32.to_int (int32 t) in
    if count < 0 then None
    else Some (List.init count (fun _ -> decode_item t))

  (* --- Compact decoding (flexible versions) --- *)

  let unsigned_varint t =
    let result = ref 0 in
    let shift = ref 0 in
    let continue = ref true in
    while !continue do
      let b = int8 t in
      result := !result lor ((b land 0x7F) lsl !shift);
      shift := !shift + 7;
      if b land 0x80 = 0 then continue := false
    done;
    !result

  let compact_string t =
    let len = unsigned_varint t - 1 in
    if len < 0 then raise (Protocol_error "null compact string where non-null expected");
    raw_string t len

  let compact_nullable_string t =
    let len = unsigned_varint t in
    if len = 0 then None
    else Some (raw_string t (len - 1))

  (* Skip tagged fields *)
  let skip_tagged_fields t =
    let count = unsigned_varint t in
    for _ = 1 to count do
      let _tag = unsigned_varint t in
      let size = unsigned_varint t in
      ignore (raw_bytes t size)
    done
end

(* --- Request header decoding --- *)

(** ApiVersions v3+ uses flexible request header (header v2):
    api_key:int16, api_version:int16, correlation_id:int32,
    client_id:nullable_string, tagged_fields
    Other flexible APIs also use header v2, but we only support
    flexible for ApiVersions. *)
let decode_request_header dec =
  let api_key = Dec.int16 dec in
  let api_version = Dec.int16 dec in
  let correlation_id = Dec.int32 dec in
  let client_id = Dec.nullable_string dec in
  (* For ApiVersions v3+, skip the tagged fields in the header *)
  if api_key = 18 && api_version >= 3 then
    Dec.skip_tagged_fields dec;
  { api_key; api_version; correlation_id; client_id }

(* --- Response header encoding --- *)

let encode_response_header enc correlation_id =
  Enc.int32 enc correlation_id

(** Response header v1 (flexible): correlation_id + tagged_fields *)
let encode_response_header_v1 enc correlation_id =
  Enc.int32 enc correlation_id;
  Enc.tagged_fields enc

(* --- ApiVersions (key=18, v0 and v3) --- *)

let decode_api_versions_request dec ~api_version =
  if api_version >= 3 then begin
    (* v3 flexible request: client_software_name + version + tagged_fields *)
    let _name = Dec.compact_string dec in
    let _version = Dec.compact_string dec in
    Dec.skip_tagged_fields dec
  end;
  ()

(** v0-v2: non-flexible encoding *)
let encode_api_versions_response_v0 enc resp =
  Enc.int16 enc resp.av_error_code;
  Enc.array enc resp.av_api_versions (fun enc av ->
    Enc.int16 enc av.av_api_key;
    Enc.int16 enc av.av_min_version;
    Enc.int16 enc av.av_max_version
  )

(** v3: flexible (compact) encoding *)
let encode_api_versions_response_v3 enc resp =
  Enc.int16 enc resp.av_error_code;
  (* compact array: count+1 *)
  Enc.compact_array enc resp.av_api_versions (fun enc av ->
    Enc.int16 enc av.av_api_key;
    Enc.int16 enc av.av_min_version;
    Enc.int16 enc av.av_max_version;
    Enc.tagged_fields enc  (* per-entry tagged fields *)
  );
  Enc.int32 enc 0l;  (* throttle_time_ms, v1+ *)
  Enc.tagged_fields enc  (* top-level tagged fields *)

(* --- Metadata (key=3, v1) --- *)

let decode_metadata_request dec =
  let md_topics = Dec.nullable_array dec (fun dec -> Dec.string dec) in
  { md_topics }

let encode_metadata_response enc resp =
  Enc.array enc resp.md_brokers (fun enc bm ->
    Enc.int32 enc bm.bm_node_id;
    Enc.string enc bm.bm_host;
    Enc.int32 enc bm.bm_port;
    Enc.nullable_string enc bm.bm_rack
  );
  Enc.int32 enc resp.md_controller_id;
  Enc.array enc resp.md_topics (fun enc tm ->
    Enc.int16 enc tm.tm_error_code;
    Enc.string enc tm.tm_topic;
    Enc.bool enc tm.tm_is_internal;
    Enc.array enc tm.tm_partitions (fun enc pm ->
      Enc.int16 enc pm.pm_error_code;
      Enc.int32 enc pm.pm_partition_id;
      Enc.int32 enc pm.pm_leader;
      Enc.array enc pm.pm_replicas (fun enc nid -> Enc.int32 enc nid);
      Enc.array enc pm.pm_isr (fun enc nid -> Enc.int32 enc nid)
    )
  )

(* --- Produce (key=0, v3) --- *)

let decode_produce_request dec =
  let pr_transactional_id = Dec.nullable_string dec in
  let pr_acks = Dec.int16 dec in
  let pr_timeout_ms = Dec.int32 dec in
  let pr_topics = Dec.array dec (fun dec ->
    let ptd_topic = Dec.string dec in
    let ptd_partitions = Dec.array dec (fun dec ->
      let ppd_partition = Dec.int32 dec in
      (* Record set is length-prefixed as int32 + raw bytes *)
      let batch_len = Int32.to_int (Dec.int32 dec) in
      if batch_len < 0 then
        { ppd_partition; ppd_batch_buf = Bytes.empty;
          ppd_batch_off = 0; ppd_batch_len = 0 }
      else begin
        let (buf, off, len) = Dec.raw_bytes_view dec batch_len in
        { ppd_partition; ppd_batch_buf = buf;
          ppd_batch_off = off; ppd_batch_len = len }
      end
    ) in
    { ptd_topic; ptd_partitions }
  ) in
  { pr_transactional_id; pr_acks; pr_timeout_ms; pr_topics }

let encode_produce_response enc resp =
  Enc.array enc resp.pr_responses (fun enc ptr ->
    Enc.string enc ptr.ptr_topic;
    Enc.array enc ptr.ptr_partitions (fun enc ppr ->
      Enc.int32 enc ppr.ppr_partition;
      Enc.int16 enc ppr.ppr_error_code;
      Enc.int64 enc ppr.ppr_base_offset;
      Enc.int64 enc ppr.ppr_log_append_time
    )
  );
  Enc.int32 enc resp.pr_throttle_time_ms

(* --- Fetch (key=1, v4) --- *)

let decode_fetch_request dec =
  let fr_replica_id = Dec.int32 dec in
  let fr_max_wait_ms = Dec.int32 dec in
  let fr_min_bytes = Dec.int32 dec in
  let fr_max_bytes = Dec.int32 dec in
  let fr_isolation_level = Dec.int8 dec in
  let fr_topics = Dec.array dec (fun dec ->
    let ftr_topic = Dec.string dec in
    let ftr_partitions = Dec.array dec (fun dec ->
      let fpr_partition = Dec.int32 dec in
      let fpr_fetch_offset = Dec.int64 dec in
      let fpr_max_bytes = Dec.int32 dec in
      { fpr_partition; fpr_fetch_offset; fpr_max_bytes }
    ) in
    { ftr_topic; ftr_partitions }
  ) in
  { fr_replica_id; fr_max_wait_ms; fr_min_bytes; fr_max_bytes;
    fr_isolation_level; fr_topics }

let encode_fetch_response enc resp =
  Enc.int32 enc resp.fr_throttle_time_ms;
  Enc.array enc resp.fr_responses (fun enc ftrs ->
    Enc.string enc ftrs.ftrs_topic;
    Enc.array enc ftrs.ftrs_partitions (fun enc fprs ->
      Enc.int32 enc fprs.fprs_partition;
      Enc.int16 enc fprs.fprs_error_code;
      Enc.int64 enc fprs.fprs_high_watermark;
      Enc.int64 enc fprs.fprs_last_stable_offset;
      (* Aborted transactions array (v4+) *)
      Enc.int32 enc (Int32.of_int (List.length fprs.fprs_aborted_transactions));
      List.iter (fun fat ->
        Enc.int64 enc fat.fat_producer_id;
        Enc.int64 enc fat.fat_first_offset
      ) fprs.fprs_aborted_transactions;
      (* Record batches as raw bytes (no length prefix in fetch response) *)
      let rbs = fprs.fprs_record_batches in
      Enc.int32 enc (Int32.of_int (Bytes.length rbs));
      Enc.raw_bytes enc rbs 0 (Bytes.length rbs)
    )
  )

(* --- ListOffsets (key=2, v1) --- *)

let decode_list_offsets_request dec =
  let lor_replica_id = Dec.int32 dec in
  let lor_topics = Dec.array dec (fun dec ->
    let lotr_topic = Dec.string dec in
    let lotr_partitions = Dec.array dec (fun dec ->
      let lopr_partition = Dec.int32 dec in
      let lopr_timestamp = Dec.int64 dec in
      { lopr_partition; lopr_timestamp }
    ) in
    { lotr_topic; lotr_partitions }
  ) in
  { lor_replica_id; lor_topics }

let encode_list_offsets_response enc resp =
  Enc.array enc resp.lor_responses (fun enc lotrs ->
    Enc.string enc lotrs.lotrs_topic;
    Enc.array enc lotrs.lotrs_partitions (fun enc loprs ->
      Enc.int32 enc loprs.loprs_partition;
      Enc.int16 enc loprs.loprs_error_code;
      Enc.int64 enc loprs.loprs_timestamp;
      Enc.int64 enc loprs.loprs_offset
    )
  )

(* --- InitProducerId (key=22, v0) --- *)

let decode_init_producer_id_request dec =
  let ipir_transactional_id = Dec.nullable_string dec in
  let ipir_transaction_timeout_ms = Dec.int32 dec in
  { ipir_transactional_id; ipir_transaction_timeout_ms }

let encode_init_producer_id_response enc resp =
  Enc.int32 enc resp.ipirs_throttle_time_ms;
  Enc.int16 enc resp.ipirs_error_code;
  Enc.int64 enc resp.ipirs_producer_id;
  Enc.int16 enc resp.ipirs_producer_epoch

(* --- Unified dispatch --- *)

let decode_request header dec =
  match header.api_key with
  | 18 -> ApiVersionsReq (decode_api_versions_request dec ~api_version:header.api_version)
  | 3  -> MetadataReq (decode_metadata_request dec)
  | 0  -> ProduceReq (decode_produce_request dec)
  | 1  -> FetchReq (decode_fetch_request dec)
  | 2  -> ListOffsetsReq (decode_list_offsets_request dec)
  | 22 -> InitProducerIdReq (decode_init_producer_id_request dec)
  | k  -> raise (Dec.Protocol_error (Printf.sprintf "unsupported api_key %d" k))

let encode_response enc ~api_version correlation_id resp =
  match resp with
  | ApiVersionsResp r when api_version >= 3 ->
    (* ApiVersions is special: always uses response header v0 (no tagged fields)
       even for flexible versions, per KIP-482. Body uses compact encoding. *)
    encode_response_header enc correlation_id;
    encode_api_versions_response_v3 enc r
  | ApiVersionsResp r ->
    encode_response_header enc correlation_id;
    encode_api_versions_response_v0 enc r
  | MetadataResp r ->
    encode_response_header enc correlation_id;
    encode_metadata_response enc r
  | ProduceResp r ->
    encode_response_header enc correlation_id;
    encode_produce_response enc r
  | FetchResp r ->
    encode_response_header enc correlation_id;
    encode_fetch_response enc r
  | ListOffsetsResp r ->
    encode_response_header enc correlation_id;
    encode_list_offsets_response enc r
  | InitProducerIdResp r ->
    encode_response_header enc correlation_id;
    encode_init_producer_id_response enc r

(* --- Framed message reading/writing --- *)

(** Read a complete size-prefixed message from a buffer at [off].
    Returns (payload_bytes, bytes_consumed) or None if insufficient data. *)
let read_framed buf ~off ~len =
  if len < 4 then None
  else begin
    let msg_len = Int32.to_int (Bytes.get_int32_be buf off) in
    if msg_len < 0 then None
    else if len < 4 + msg_len then None
    else Some (Bytes.sub buf (off + 4) msg_len, 4 + msg_len)
  end

(** Zero-copy variant: returns (payload_off, payload_len, total_consumed)
    as a view into the existing buffer — no Bytes.sub. *)
let read_framed_view buf ~off ~len =
  if len < 4 then None
  else begin
    let msg_len = Int32.to_int (Bytes.get_int32_be buf off) in
    if msg_len < 0 then None
    else if len < 4 + msg_len then None
    else Some (off + 4, msg_len, 4 + msg_len)
  end

(** Estimate encoded size for pre-allocating the encoder buffer.
    Prevents repeated buffer doublings for large fetch responses. *)
let estimate_response_size = function
  | FetchResp r ->
    let data_size = List.fold_left (fun acc ftrs ->
      List.fold_left (fun acc fprs ->
        acc + Bytes.length fprs.fprs_record_batches + 40
      ) acc ftrs.ftrs_partitions
    ) 256 r.fr_responses in
    data_size
  | _ -> 4096

(** Encode a response with size prefix framing. *)
let encode_framed_response ?(api_version=0) correlation_id resp =
  let capacity = estimate_response_size resp in
  let enc = Enc.create ~capacity () in
  Enc.with_size_prefix enc (fun () ->
    encode_response enc ~api_version correlation_id resp
  );
  Enc.to_bytes enc

(** Encode directly into a Cstruct at [cs_off]. Returns bytes written.
    Avoids an intermediate copy vs encode_framed_response + blit. *)
let encode_framed_response_into_cstruct ?(api_version=0) correlation_id resp cs cs_off cs_len =
  let capacity = estimate_response_size resp in
  let enc = Enc.create ~capacity () in
  Enc.with_size_prefix enc (fun () ->
    encode_response enc ~api_version correlation_id resp
  );
  let (buf, len) = Enc.contents enc in
  if cs_off + len > cs_len then -1  (* doesn't fit *)
  else begin
    Cstruct.blit_from_bytes buf 0 cs cs_off len;
    len
  end
