(** Kafka RecordBatch (magic=2) encoding and decoding.

    RecordBatch binary format (61-byte header + variable records):
    {v
      baseOffset: int64           [0..7]
      batchLength: int32          [8..11]   (bytes from partitionLeaderEpoch to end)
      partitionLeaderEpoch: int32 [12..15]
      magic: int8                 [16]      (must be 2)
      crc: int32                  [17..20]  (CRC-32C of bytes [21..end])
      attributes: int16           [21..22]
      lastOffsetDelta: int32      [23..26]
      firstTimestamp: int64       [27..34]
      maxTimestamp: int64         [35..42]
      producerId: int64           [43..50]
      producerEpoch: int16        [51..52]
      baseSequence: int32         [53..56]
      recordCount: int32          [57..60]
      records: record[]           [61..]
    v}

    Each record uses varint-encoded fields:
    {v
      length: varint
      attributes: int8
      timestampDelta: varint
      offsetDelta: varint
      keyLength: varint (-1 for null)
      key: bytes
      valueLength: varint (-1 for null)
      value: bytes
      headersCount: varint
      headers: header[]
    v}
*)

(* --- Varint encoding (ZigZag signed, used by Kafka records) --- *)

let encode_varint buf pos v =
  (* Kafka uses unsigned varint for lengths, signed zigzag for deltas *)
  let p = ref pos in
  let v = ref v in
  while !v land (lnot 0x7F) <> 0 do
    Bytes.set_uint8 buf !p ((!v land 0x7F) lor 0x80);
    incr p;
    v := !v lsr 7   (* logical shift right for unsigned *)
  done;
  Bytes.set_uint8 buf !p (!v land 0x7F);
  incr p;
  !p

let decode_varint buf pos len =
  let p = ref pos in
  let result = ref 0 in
  let shift = ref 0 in
  let continue = ref true in
  while !continue do
    if !p >= pos + len then failwith "varint: unexpected end of data";
    let b = Bytes.get_uint8 buf !p in
    incr p;
    result := !result lor ((b land 0x7F) lsl !shift);
    shift := !shift + 7;
    if b land 0x80 = 0 then continue := false
  done;
  (!result, !p)

(* Signed varint: zigzag decode *)
let decode_signed_varint buf pos len =
  let (v, p) = decode_varint buf pos len in
  let decoded = (v lsr 1) lxor (-(v land 1)) in
  (decoded, p)

let encode_signed_varint buf pos v =
  let zigzag = (v lsl 1) lxor (v asr (Sys.int_size - 2)) in
  encode_varint buf pos zigzag

(* --- Record type --- *)

type record = {
  timestamp_delta: int;      (* ms delta from firstTimestamp *)
  offset_delta: int;         (* delta from baseOffset *)
  key: bytes option;         (* nullable *)
  value: bytes option;       (* nullable *)
  headers: (string * bytes) list;
}

(* --- RecordBatch type --- *)

type t = {
  base_offset: int64;
  partition_leader_epoch: int32;
  attributes: int;           (* int16: compression(0-2), timestamp_type(3), etc. *)
  last_offset_delta: int32;
  first_timestamp: int64;
  max_timestamp: int64;
  producer_id: int64;
  producer_epoch: int;       (* int16 *)
  base_sequence: int32;
  records: record list;
}

(* --- Decode --- *)

let decode_record buf pos len =
  let (record_len, p) = decode_signed_varint buf pos len in
  let record_end = p + record_len in
  if record_end > pos + len then failwith "record extends past batch";
  let _attributes = Bytes.get_uint8 buf p in
  let p = p + 1 in
  let (timestamp_delta, p) = decode_signed_varint buf p (record_end - p) in
  let (offset_delta, p) = decode_signed_varint buf p (record_end - p) in
  let (key_len, p) = decode_signed_varint buf p (record_end - p) in
  let (key, p) =
    if key_len < 0 then (None, p)
    else (Some (Bytes.sub buf p key_len), p + key_len)
  in
  let (value_len, p) = decode_signed_varint buf p (record_end - p) in
  let (value, p) =
    if value_len < 0 then (None, p)
    else (Some (Bytes.sub buf p value_len), p + value_len)
  in
  let (headers_count, p) = decode_varint buf p (record_end - p) in
  let headers = ref [] in
  let p = ref p in
  for _ = 1 to headers_count do
    let (hk_len, p') = decode_signed_varint buf !p (record_end - !p) in
    let hk = Bytes.sub_string buf p' hk_len in
    let p' = p' + hk_len in
    let (hv_len, p') = decode_signed_varint buf p' (record_end - p') in
    let hv = Bytes.sub buf p' hv_len in
    let p' = p' + hv_len in
    headers := (hk, hv) :: !headers;
    p := p'
  done;
  let record = {
    timestamp_delta;
    offset_delta;
    key;
    value;
    headers = List.rev !headers;
  } in
  (record, record_end)

let decode buf ~off ~len =
  if len < 61 then failwith "RecordBatch too short for header";
  let base_offset = Bytes.get_int64_be buf off in
  let _batch_length = Bytes.get_int32_be buf (off + 8) in
  let partition_leader_epoch = Bytes.get_int32_be buf (off + 12) in
  let magic = Bytes.get_uint8 buf (off + 16) in
  if magic <> 2 then
    failwith (Printf.sprintf "RecordBatch magic=%d, expected 2" magic);
  let crc_expected = Bytes.get_int32_be buf (off + 17) in
  (* CRC-32C covers bytes from attributes [21] to end of batch *)
  let crc_offset = off + 21 in
  let crc_len = len - 21 in
  let crc_actual = Kafka_codec.crc32c_bytes buf crc_offset crc_len in
  if crc_expected <> crc_actual then
    failwith (Printf.sprintf "RecordBatch CRC mismatch: expected %lx, got %lx"
                crc_expected crc_actual);
  let attributes = Bytes.get_int16_be buf (off + 21) in
  let last_offset_delta = Bytes.get_int32_be buf (off + 23) in
  let first_timestamp = Bytes.get_int64_be buf (off + 27) in
  let max_timestamp = Bytes.get_int64_be buf (off + 35) in
  let producer_id = Bytes.get_int64_be buf (off + 43) in
  let producer_epoch = Bytes.get_int16_be buf (off + 51) in
  let base_sequence = Bytes.get_int32_be buf (off + 53) in
  let record_count = Int32.to_int (Bytes.get_int32_be buf (off + 57)) in
  let records = ref [] in
  let p = ref (off + 61) in
  let batch_end = off + len in
  for _ = 1 to record_count do
    let (record, next_p) = decode_record buf !p (batch_end - !p) in
    records := record :: !records;
    p := next_p
  done;
  {
    base_offset;
    partition_leader_epoch;
    attributes;
    last_offset_delta;
    first_timestamp;
    max_timestamp;
    producer_id;
    producer_epoch;
    base_sequence;
    records = List.rev !records;
  }

(* --- Encode --- *)

(* Shared temp buffer for record encoding — avoids per-record allocation *)
let shared_body_buf = Bytes.create 65536

(** Encode a single record into buf at pos, using shared_body_buf as scratch.
    Returns new pos. *)
let encode_record_into buf pos record =
  let body_buf = shared_body_buf in
  let p = ref 0 in
  Bytes.set_uint8 body_buf !p 0;
  incr p;
  p := encode_signed_varint body_buf !p record.timestamp_delta;
  p := encode_signed_varint body_buf !p record.offset_delta;
  (match record.key with
   | None -> p := encode_signed_varint body_buf !p (-1)
   | Some k ->
     let klen = Bytes.length k in
     p := encode_signed_varint body_buf !p klen;
     Bytes.blit k 0 body_buf !p klen;
     p := !p + klen);
  (match record.value with
   | None -> p := encode_signed_varint body_buf !p (-1)
   | Some v ->
     let vlen = Bytes.length v in
     p := encode_signed_varint body_buf !p vlen;
     Bytes.blit v 0 body_buf !p vlen;
     p := !p + vlen);
  p := encode_varint body_buf !p (List.length record.headers);
  List.iter (fun (hk, hv) ->
    let hk_bytes = Bytes.unsafe_of_string hk in
    p := encode_signed_varint body_buf !p (Bytes.length hk_bytes);
    Bytes.blit hk_bytes 0 body_buf !p (Bytes.length hk_bytes);
    p := !p + Bytes.length hk_bytes;
    p := encode_signed_varint body_buf !p (Bytes.length hv);
    Bytes.blit hv 0 body_buf !p (Bytes.length hv);
    p := !p + Bytes.length hv
  ) record.headers;
  let body_len = !p in
  let out_pos = encode_signed_varint buf pos body_len in
  Bytes.blit body_buf 0 buf out_pos body_len;
  out_pos + body_len

(** Encode a complete RecordBatch. Returns bytes. *)
let encode batch =
  let record_count = List.length batch.records in
  (* Encode records first to know total size *)
  let rec_buf = Bytes.create (record_count * 512) in
  let rec_pos = List.fold_left (fun pos record ->
    encode_record_into rec_buf pos record
  ) 0 batch.records in
  (* Total batch: 61-byte header + records *)
  let total_len = 61 + rec_pos in
  let buf = Bytes.create total_len in
  (* baseOffset *)
  Bytes.set_int64_be buf 0 batch.base_offset;
  (* batchLength = total_len - 12 (excludes baseOffset and batchLength itself) *)
  Bytes.set_int32_be buf 8 (Int32.of_int (total_len - 12));
  (* partitionLeaderEpoch *)
  Bytes.set_int32_be buf 12 batch.partition_leader_epoch;
  (* magic = 2 *)
  Bytes.set_uint8 buf 16 2;
  (* CRC placeholder — filled after encoding the rest *)
  Bytes.set_int32_be buf 17 0l;
  (* attributes *)
  Bytes.set_int16_be buf 21 batch.attributes;
  (* lastOffsetDelta *)
  Bytes.set_int32_be buf 23 batch.last_offset_delta;
  (* firstTimestamp *)
  Bytes.set_int64_be buf 27 batch.first_timestamp;
  (* maxTimestamp *)
  Bytes.set_int64_be buf 35 batch.max_timestamp;
  (* producerId *)
  Bytes.set_int64_be buf 43 batch.producer_id;
  (* producerEpoch *)
  Bytes.set_int16_be buf 51 batch.producer_epoch;
  (* baseSequence *)
  Bytes.set_int32_be buf 53 batch.base_sequence;
  (* recordCount *)
  Bytes.set_int32_be buf 57 (Int32.of_int record_count);
  (* records *)
  Bytes.blit rec_buf 0 buf 61 rec_pos;
  (* CRC-32C over bytes [21..end] *)
  let crc = Kafka_codec.crc32c_bytes buf 21 (total_len - 21) in
  Bytes.set_int32_be buf 17 crc;
  buf

(** Return the number of records in a raw RecordBatch buffer. *)
let record_count_raw buf ~off ~len =
  if len < 61 then 0
  else Int32.to_int (Bytes.get_int32_be buf (off + 57))

(** Extract record values from a decoded batch. *)
let values batch =
  List.filter_map (fun r -> r.value) batch.records

(** Compute batch length from the header (batchLength field). *)
let batch_total_length_raw buf ~off =
  (* baseOffset(8) + batchLength(4) + batchLength value *)
  let batch_length = Int32.to_int (Bytes.get_int32_be buf (off + 8)) in
  12 + batch_length
