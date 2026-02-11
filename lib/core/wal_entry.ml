(** WAL Entry encoding/decoding with CRC32 checksums

    Binary format for each WAL entry:

    Header (17 bytes):
      length:    4 bytes (uint32 LE) - total entry size including header
      crc32:     4 bytes (uint32 LE) - checksum of body (everything after crc32)
      hlc:       8 bytes (int64 LE)  - HLC timestamp
      flags:     1 byte              - 0x01=batch_start, 0x02=batch_end

    Body (variable):
      stream_id_len:   2 bytes (uint16 LE) + N bytes
      event_type_len:  2 bytes (uint16 LE) + M bytes
      payload_len:     4 bytes (uint32 LE) + P bytes
      metadata_count:  2 bytes (uint16 LE) + key/value pairs
        each pair: 2 bytes key_len + key + 2 bytes val_len + val
*)

(* CRC32 via zlib — direct C stubs *)
external compute_crc32 : string -> int32 = "lattice_crc32"
external compute_crc32_bytes : bytes -> int -> int -> int32 = "lattice_crc32_bytes"

(* Entry flags *)
module Flags = struct
  let batch_start = 0x01
  let batch_end   = 0x02
  let normal      = 0x00  (* single event, not part of batch *)
  let single      = 0x03  (* both start and end = single event batch *)
end

(* WAL entry type *)
type t = {
  hlc: Hlc.t;
  flags: int;
  stream_id: string;
  event_type: string;
  payload: bytes;
  metadata: (string * string) list;
}

(* Header size: 4 (length) + 4 (crc32) + 8 (hlc) + 1 (flags) = 17 bytes *)
let header_size = 17

(* Calculate body size for an entry *)
let body_size entry =
  2 + String.length entry.stream_id +     (* stream_id_len + stream_id *)
  2 + String.length entry.event_type +    (* event_type_len + event_type *)
  4 + Bytes.length entry.payload +        (* payload_len + payload *)
  2 +                                     (* metadata_count *)
  List.fold_left (fun acc (k, v) ->
    acc + 2 + String.length k + 2 + String.length v
  ) 0 entry.metadata

(* Total encoded size *)
let encoded_size entry = header_size + body_size entry

(* Encode an entry to bytes *)
let encode entry : bytes =
  let body_sz = body_size entry in
  let total_sz = header_size + body_sz in
  let buf = Bytes.create total_sz in

  (* We'll fill in length and crc32 after encoding the rest *)
  let pos = ref 4 in  (* skip length field for now *)
  let crc_pos = !pos in
  pos := !pos + 4;    (* skip crc32 field for now *)

  (* HLC (8 bytes) *)
  Bytes.set_int64_le buf !pos (Hlc.to_int64 entry.hlc);
  pos := !pos + 8;

  (* Flags (1 byte) *)
  Bytes.set_uint8 buf !pos entry.flags;
  pos := !pos + 1;

  (* Stream ID *)
  Bytes.set_uint16_le buf !pos (String.length entry.stream_id);
  pos := !pos + 2;
  Bytes.blit_string entry.stream_id 0 buf !pos (String.length entry.stream_id);
  pos := !pos + String.length entry.stream_id;

  (* Event type *)
  Bytes.set_uint16_le buf !pos (String.length entry.event_type);
  pos := !pos + 2;
  Bytes.blit_string entry.event_type 0 buf !pos (String.length entry.event_type);
  pos := !pos + String.length entry.event_type;

  (* Payload *)
  Bytes.set_int32_le buf !pos (Int32.of_int (Bytes.length entry.payload));
  pos := !pos + 4;
  Bytes.blit entry.payload 0 buf !pos (Bytes.length entry.payload);
  pos := !pos + Bytes.length entry.payload;

  (* Metadata *)
  Bytes.set_uint16_le buf !pos (List.length entry.metadata);
  pos := !pos + 2;
  List.iter (fun (k, v) ->
    Bytes.set_uint16_le buf !pos (String.length k);
    pos := !pos + 2;
    Bytes.blit_string k 0 buf !pos (String.length k);
    pos := !pos + String.length k;
    Bytes.set_uint16_le buf !pos (String.length v);
    pos := !pos + 2;
    Bytes.blit_string v 0 buf !pos (String.length v);
    pos := !pos + String.length v;
  ) entry.metadata;

  (* Now fill in length *)
  Bytes.set_int32_le buf 0 (Int32.of_int total_sz);

  (* Compute CRC32 over everything after the crc32 field — no sub_string *)
  let crc = compute_crc32_bytes buf (crc_pos + 4) (total_sz - crc_pos - 4) in
  Bytes.set_int32_le buf crc_pos crc;

  buf

(* Encode directly into a pre-allocated buffer at the given offset.
   Returns the number of bytes written (= encoded_size entry). *)
let encode_into entry (dst : bytes) (off : int) : int =
  let body_sz = body_size entry in
  let total_sz = header_size + body_sz in

  let pos = ref (off + 4) in  (* skip length field *)
  let crc_pos = !pos in
  pos := !pos + 4;            (* skip crc32 field *)

  (* HLC (8 bytes) *)
  Bytes.set_int64_le dst !pos (Hlc.to_int64 entry.hlc);
  pos := !pos + 8;

  (* Flags (1 byte) *)
  Bytes.set_uint8 dst !pos entry.flags;
  pos := !pos + 1;

  (* Stream ID *)
  Bytes.set_uint16_le dst !pos (String.length entry.stream_id);
  pos := !pos + 2;
  Bytes.blit_string entry.stream_id 0 dst !pos (String.length entry.stream_id);
  pos := !pos + String.length entry.stream_id;

  (* Event type *)
  Bytes.set_uint16_le dst !pos (String.length entry.event_type);
  pos := !pos + 2;
  Bytes.blit_string entry.event_type 0 dst !pos (String.length entry.event_type);
  pos := !pos + String.length entry.event_type;

  (* Payload *)
  Bytes.set_int32_le dst !pos (Int32.of_int (Bytes.length entry.payload));
  pos := !pos + 4;
  Bytes.blit entry.payload 0 dst !pos (Bytes.length entry.payload);
  pos := !pos + Bytes.length entry.payload;

  (* Metadata *)
  Bytes.set_uint16_le dst !pos (List.length entry.metadata);
  pos := !pos + 2;
  List.iter (fun (k, v) ->
    Bytes.set_uint16_le dst !pos (String.length k);
    pos := !pos + 2;
    Bytes.blit_string k 0 dst !pos (String.length k);
    pos := !pos + String.length k;
    Bytes.set_uint16_le dst !pos (String.length v);
    pos := !pos + 2;
    Bytes.blit_string v 0 dst !pos (String.length v);
    pos := !pos + String.length v;
  ) entry.metadata;

  (* Fill in length *)
  Bytes.set_int32_le dst off (Int32.of_int total_sz);

  (* CRC32 over everything after the crc32 field *)
  let crc = compute_crc32_bytes dst (crc_pos + 4) (total_sz - 8) in
  Bytes.set_int32_le dst crc_pos crc;

  total_sz

(* Decode result *)
type decode_result =
  | Ok of t * int  (* entry and bytes consumed *)
  | Incomplete     (* need more data *)
  | Corrupted of string  (* CRC mismatch or invalid data *)

(* Decode an entry from bytes at given offset *)
let decode ?(node_id=0) (data : bytes) ~(offset : int) : decode_result =
  let len = Bytes.length data in
  let available = len - offset in

  (* Need at least 4 bytes for length *)
  if available < 4 then Incomplete
  else begin
    let entry_len = Int32.to_int (Bytes.get_int32_le data offset) in

    (* Sanity check entry length *)
    if entry_len < header_size || entry_len > 256 * 1024 * 1024 then
      Corrupted (Printf.sprintf "Invalid entry length: %d" entry_len)
    else if available < entry_len then
      Incomplete
    else begin
      (* Read and verify CRC — use compute_crc32_bytes to avoid sub_string *)
      let stored_crc = Bytes.get_int32_le data (offset + 4) in
      let computed_crc = compute_crc32_bytes data (offset + 8) (entry_len - 8) in

      if stored_crc <> computed_crc then
        Corrupted (Printf.sprintf "CRC mismatch: stored=%ld computed=%ld"
                     stored_crc computed_crc)
      else begin
        let pos = ref (offset + 8) in

        (* HLC *)
        let hlc_raw = Bytes.get_int64_le data !pos in
        let hlc = Hlc.of_int64 ~node_id hlc_raw in
        pos := !pos + 8;

        (* Flags *)
        let flags = Bytes.get_uint8 data !pos in
        pos := !pos + 1;

        (* Stream ID *)
        let stream_id_len = Bytes.get_uint16_le data !pos in
        pos := !pos + 2;
        let stream_id = Bytes.sub_string data !pos stream_id_len in
        pos := !pos + stream_id_len;

        (* Event type *)
        let event_type_len = Bytes.get_uint16_le data !pos in
        pos := !pos + 2;
        let event_type = Bytes.sub_string data !pos event_type_len in
        pos := !pos + event_type_len;

        (* Payload *)
        let payload_len = Int32.to_int (Bytes.get_int32_le data !pos) in
        pos := !pos + 4;
        let payload = Bytes.sub data !pos payload_len in
        pos := !pos + payload_len;

        (* Metadata *)
        let meta_count = Bytes.get_uint16_le data !pos in
        pos := !pos + 2;
        let metadata = List.init meta_count (fun _ ->
          let k_len = Bytes.get_uint16_le data !pos in
          pos := !pos + 2;
          let k = Bytes.sub_string data !pos k_len in
          pos := !pos + k_len;
          let v_len = Bytes.get_uint16_le data !pos in
          pos := !pos + 2;
          let v = Bytes.sub_string data !pos v_len in
          pos := !pos + v_len;
          (k, v)
        ) in

        Ok ({ hlc; flags; stream_id; event_type; payload; metadata }, entry_len)
      end
    end
  end

(* Create entry from event record *)
let of_event_record ~flags (r : Sharded_store.event_record) : t =
  {
    hlc = r.hlc;
    flags;
    stream_id = r.stream_id;
    event_type = r.event_type;
    payload = r.payload;
    metadata = r.metadata;
  }

(* Convert entry to event record *)
let to_event_record (entry : t) : Sharded_store.event_record =
  {
    Sharded_store.stream_id = entry.stream_id;
    hlc = entry.hlc;
    event_type = entry.event_type;
    payload = entry.payload;
    metadata = entry.metadata;
  }
