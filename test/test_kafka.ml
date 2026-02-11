(** Unit tests for Kafka wire protocol codec and RecordBatch. *)

let tests_run = ref 0
let tests_passed = ref 0

let check name cond =
  incr tests_run;
  if cond then begin
    incr tests_passed;
    Printf.printf "  PASS: %s\n%!" name
  end else
    Printf.printf "  FAIL: %s\n%!" name

let section name = Printf.printf "\n=== %s ===\n%!" name

(* --- CRC-32C tests --- *)

let test_crc32c () =
  section "CRC-32C";
  (* Known test vectors for CRC-32C (Castagnoli) *)
  let crc = Kafka_codec.crc32c "" in
  check "empty string" (crc = 0l);
  (* "123456789" → 0xE3069283 *)
  let crc = Kafka_codec.crc32c "123456789" in
  check "123456789" (crc = 0xE3069283l);
  (* Single byte 0x00 *)
  let crc = Kafka_codec.crc32c "\x00" in
  check "single zero byte" (crc <> 0l);
  (* Bytes variant *)
  let buf = Bytes.of_string "hello world" in
  let crc1 = Kafka_codec.crc32c (Bytes.to_string buf) in
  let crc2 = Kafka_codec.crc32c_bytes buf 0 (Bytes.length buf) in
  check "bytes vs string consistency" (crc1 = crc2);
  (* Sub-range *)
  let crc_sub = Kafka_codec.crc32c_bytes buf 6 5 in  (* "world" *)
  let crc_world = Kafka_codec.crc32c "world" in
  check "sub-range consistency" (crc_sub = crc_world)

(* --- Varint tests --- *)

let test_varint () =
  section "Varint";
  let buf = Bytes.create 32 in
  (* Test unsigned varint roundtrip *)
  let values = [0; 1; 127; 128; 16383; 16384; 2097151; 268435455] in
  List.iter (fun v ->
    let end_pos = Kafka_record_batch.encode_varint buf 0 v in
    let (decoded, dec_end) = Kafka_record_batch.decode_varint buf 0 end_pos in
    check (Printf.sprintf "unsigned varint %d" v) (decoded = v && dec_end = end_pos)
  ) values;
  (* Test signed varint roundtrip *)
  let signed_values = [0; -1; 1; -64; 63; -8192; 8191; -1048576] in
  List.iter (fun v ->
    let end_pos = Kafka_record_batch.encode_signed_varint buf 0 v in
    let (decoded, dec_end) = Kafka_record_batch.decode_signed_varint buf 0 end_pos in
    check (Printf.sprintf "signed varint %d" v) (decoded = v && dec_end = end_pos)
  ) signed_values

(* --- Encoder/Decoder primitive tests --- *)

let test_codec_primitives () =
  section "Codec primitives";
  let enc = Kafka_codec.Enc.create () in
  Kafka_codec.Enc.int8 enc 42;
  Kafka_codec.Enc.int16 enc (-1);
  Kafka_codec.Enc.int32 enc 12345l;
  Kafka_codec.Enc.int64 enc 9876543210L;
  Kafka_codec.Enc.string enc "hello";
  Kafka_codec.Enc.nullable_string enc None;
  Kafka_codec.Enc.nullable_string enc (Some "world");
  let data = Kafka_codec.Enc.to_bytes enc in
  let dec = Kafka_codec.Dec.of_bytes data in
  check "int8 roundtrip" (Kafka_codec.Dec.int8 dec = 42);
  check "int16 roundtrip" (Kafka_codec.Dec.int16 dec = -1);
  check "int32 roundtrip" (Kafka_codec.Dec.int32 dec = 12345l);
  check "int64 roundtrip" (Kafka_codec.Dec.int64 dec = 9876543210L);
  check "string roundtrip" (Kafka_codec.Dec.string dec = "hello");
  check "null string" (Kafka_codec.Dec.nullable_string dec = None);
  check "some string" (Kafka_codec.Dec.nullable_string dec = Some "world")

(* --- ApiVersions roundtrip --- *)

let test_api_versions () =
  section "ApiVersions";
  let resp = Kafka_types.{
    av_error_code = 0;
    av_api_versions = [
      { av_api_key = 0; av_min_version = 3; av_max_version = 3 };
      { av_api_key = 18; av_min_version = 0; av_max_version = 0 };
    ];
  } in
  let frame = Kafka_codec.encode_framed_response 42l
    (Kafka_types.ApiVersionsResp resp) in
  check "ApiVersions frame not empty" (Bytes.length frame > 4);
  (* Decode the frame *)
  match Kafka_codec.read_framed frame ~off:0 ~len:(Bytes.length frame) with
  | None -> check "ApiVersions frame parse" false
  | Some (payload, consumed) ->
    check "ApiVersions consumed all" (consumed = Bytes.length frame);
    let dec = Kafka_codec.Dec.of_bytes payload in
    let corr_id = Kafka_codec.Dec.int32 dec in
    check "correlation id" (corr_id = 42l);
    let error_code = Kafka_codec.Dec.int16 dec in
    check "error code 0" (error_code = 0);
    let versions = Kafka_codec.Dec.array dec (fun dec ->
      let key = Kafka_codec.Dec.int16 dec in
      let min_v = Kafka_codec.Dec.int16 dec in
      let max_v = Kafka_codec.Dec.int16 dec in
      (key, min_v, max_v)
    ) in
    check "2 api versions" (List.length versions = 2);
    check "first api key=0" (match versions with (0,3,3)::_ -> true | _ -> false)

(* --- Metadata request decode --- *)

let test_metadata_request () =
  section "Metadata request";
  (* Encode a Metadata request like a client would *)
  let enc = Kafka_codec.Enc.create () in
  (* Request header *)
  Kafka_codec.Enc.int16 enc 3;   (* api_key = Metadata *)
  Kafka_codec.Enc.int16 enc 1;   (* api_version = 1 *)
  Kafka_codec.Enc.int32 enc 1l;  (* correlation_id *)
  Kafka_codec.Enc.nullable_string enc (Some "test-client");
  (* Metadata request body: topics = null (all topics) *)
  Kafka_codec.Enc.int32 enc (-1l);  (* nullable array = null *)
  let data = Kafka_codec.Enc.to_bytes enc in
  let dec = Kafka_codec.Dec.of_bytes data in
  let header = Kafka_codec.decode_request_header dec in
  check "api_key=3" (header.api_key = 3);
  check "api_version=1" (header.api_version = 1);
  check "client_id" (header.client_id = Some "test-client");
  let req = Kafka_codec.decode_request header dec in
  (match req with
   | Kafka_types.MetadataReq r ->
     check "null topics" (r.md_topics = None)
   | _ -> check "MetadataReq variant" false)

(* --- Produce request decode --- *)

let test_produce_request () =
  section "Produce request";
  (* Build a minimal RecordBatch *)
  let batch = Kafka_record_batch.{
    base_offset = 0L;
    partition_leader_epoch = 0l;
    attributes = 0;
    last_offset_delta = 0l;
    first_timestamp = 1000L;
    max_timestamp = 1000L;
    producer_id = -1L;
    producer_epoch = -1;
    base_sequence = -1l;
    records = [{
      timestamp_delta = 0;
      offset_delta = 0;
      key = None;
      value = Some (Bytes.of_string "hello kafka");
      headers = [];
    }];
  } in
  let batch_bytes = Kafka_record_batch.encode batch in
  (* Encode produce request *)
  let enc = Kafka_codec.Enc.create () in
  Kafka_codec.Enc.int16 enc 0;   (* api_key = Produce *)
  Kafka_codec.Enc.int16 enc 3;   (* api_version = 3 *)
  Kafka_codec.Enc.int32 enc 7l;  (* correlation_id *)
  Kafka_codec.Enc.nullable_string enc (Some "producer-1");
  (* Produce body *)
  Kafka_codec.Enc.nullable_string enc None;  (* transactional_id *)
  Kafka_codec.Enc.int16 enc 1;   (* acks *)
  Kafka_codec.Enc.int32 enc 5000l; (* timeout_ms *)
  (* topics array *)
  Kafka_codec.Enc.int32 enc 1l;  (* 1 topic *)
  Kafka_codec.Enc.string enc "bench";
  (* partitions array *)
  Kafka_codec.Enc.int32 enc 1l;  (* 1 partition *)
  Kafka_codec.Enc.int32 enc 0l;  (* partition 0 *)
  (* record set: int32 length + bytes *)
  Kafka_codec.Enc.int32 enc (Int32.of_int (Bytes.length batch_bytes));
  Kafka_codec.Enc.raw_bytes enc batch_bytes 0 (Bytes.length batch_bytes);
  let data = Kafka_codec.Enc.to_bytes enc in
  let dec = Kafka_codec.Dec.of_bytes data in
  let header = Kafka_codec.decode_request_header dec in
  let req = Kafka_codec.decode_request header dec in
  (match req with
   | Kafka_types.ProduceReq r ->
     check "acks=1" (r.pr_acks = 1);
     check "1 topic" (List.length r.pr_topics = 1);
     let td = List.hd r.pr_topics in
     check "topic=bench" (td.ptd_topic = "bench");
     check "1 partition" (List.length td.ptd_partitions = 1);
     let pd = List.hd td.ptd_partitions in
     check "partition=0" (pd.ppd_partition = 0l);
     (* Decode the record batch from the request *)
     let rb = Kafka_record_batch.decode pd.ppd_record_batch
       ~off:0 ~len:(Bytes.length pd.ppd_record_batch) in
     check "1 record" (List.length rb.records = 1);
     let v = (List.hd rb.records).value in
     check "value=hello kafka" (v = Some (Bytes.of_string "hello kafka"))
   | _ -> check "ProduceReq variant" false)

(* --- Fetch request decode --- *)

let test_fetch_request () =
  section "Fetch request";
  let enc = Kafka_codec.Enc.create () in
  Kafka_codec.Enc.int16 enc 1;   (* api_key = Fetch *)
  Kafka_codec.Enc.int16 enc 4;   (* api_version = 4 *)
  Kafka_codec.Enc.int32 enc 10l;
  Kafka_codec.Enc.nullable_string enc (Some "consumer-1");
  (* Fetch body *)
  Kafka_codec.Enc.int32 enc (-1l);   (* replica_id *)
  Kafka_codec.Enc.int32 enc 500l;    (* max_wait_ms *)
  Kafka_codec.Enc.int32 enc 1l;      (* min_bytes *)
  Kafka_codec.Enc.int32 enc 1048576l; (* max_bytes *)
  Kafka_codec.Enc.int8 enc 0;        (* isolation_level *)
  Kafka_codec.Enc.int32 enc 1l;      (* 1 topic *)
  Kafka_codec.Enc.string enc "bench";
  Kafka_codec.Enc.int32 enc 1l;      (* 1 partition *)
  Kafka_codec.Enc.int32 enc 0l;      (* partition 0 *)
  Kafka_codec.Enc.int64 enc 0L;      (* fetch_offset *)
  Kafka_codec.Enc.int32 enc 1048576l; (* partition_max_bytes *)
  let data = Kafka_codec.Enc.to_bytes enc in
  let dec = Kafka_codec.Dec.of_bytes data in
  let header = Kafka_codec.decode_request_header dec in
  let req = Kafka_codec.decode_request header dec in
  (match req with
   | Kafka_types.FetchReq r ->
     check "replica_id=-1" (r.fr_replica_id = -1l);
     check "1 topic" (List.length r.fr_topics = 1);
     let tr = List.hd r.fr_topics in
     check "topic=bench" (tr.ftr_topic = "bench");
     check "fetch_offset=0" ((List.hd tr.ftr_partitions).fpr_fetch_offset = 0L)
   | _ -> check "FetchReq variant" false)

(* --- ListOffsets request decode --- *)

let test_list_offsets_request () =
  section "ListOffsets request";
  let enc = Kafka_codec.Enc.create () in
  Kafka_codec.Enc.int16 enc 2;   (* api_key = ListOffsets *)
  Kafka_codec.Enc.int16 enc 1;   (* api_version = 1 *)
  Kafka_codec.Enc.int32 enc 5l;
  Kafka_codec.Enc.nullable_string enc None;
  Kafka_codec.Enc.int32 enc (-1l);  (* replica_id *)
  Kafka_codec.Enc.int32 enc 1l;     (* 1 topic *)
  Kafka_codec.Enc.string enc "bench";
  Kafka_codec.Enc.int32 enc 1l;     (* 1 partition *)
  Kafka_codec.Enc.int32 enc 0l;     (* partition 0 *)
  Kafka_codec.Enc.int64 enc (-1L);  (* latest *)
  let data = Kafka_codec.Enc.to_bytes enc in
  let dec = Kafka_codec.Dec.of_bytes data in
  let header = Kafka_codec.decode_request_header dec in
  let req = Kafka_codec.decode_request header dec in
  (match req with
   | Kafka_types.ListOffsetsReq r ->
     check "1 topic" (List.length r.lor_topics = 1);
     let tr = List.hd r.lor_topics in
     check "timestamp=-1 (latest)"
       ((List.hd tr.lotr_partitions).lopr_timestamp = -1L)
   | _ -> check "ListOffsetsReq variant" false)

(* --- InitProducerId request decode --- *)

let test_init_producer_id () =
  section "InitProducerId request";
  let enc = Kafka_codec.Enc.create () in
  Kafka_codec.Enc.int16 enc 22;  (* api_key = InitProducerId *)
  Kafka_codec.Enc.int16 enc 0;
  Kafka_codec.Enc.int32 enc 3l;
  Kafka_codec.Enc.nullable_string enc None;
  Kafka_codec.Enc.nullable_string enc None;  (* transactional_id *)
  Kafka_codec.Enc.int32 enc 60000l;  (* transaction_timeout_ms *)
  let data = Kafka_codec.Enc.to_bytes enc in
  let dec = Kafka_codec.Dec.of_bytes data in
  let header = Kafka_codec.decode_request_header dec in
  let req = Kafka_codec.decode_request header dec in
  (match req with
   | Kafka_types.InitProducerIdReq r ->
     check "transactional_id=None" (r.ipir_transactional_id = None);
     check "timeout=60000" (r.ipir_transaction_timeout_ms = 60000l)
   | _ -> check "InitProducerIdReq variant" false)

(* --- RecordBatch roundtrip --- *)

let test_record_batch_roundtrip () =
  section "RecordBatch roundtrip";
  let batch = Kafka_record_batch.{
    base_offset = 42L;
    partition_leader_epoch = 1l;
    attributes = 0;
    last_offset_delta = 2l;
    first_timestamp = 1000000L;
    max_timestamp = 1000002L;
    producer_id = 1L;
    producer_epoch = 0;
    base_sequence = 0l;
    records = [
      { timestamp_delta = 0; offset_delta = 0;
        key = Some (Bytes.of_string "key0");
        value = Some (Bytes.of_string "value0");
        headers = [] };
      { timestamp_delta = 1; offset_delta = 1;
        key = None;
        value = Some (Bytes.of_string "value1");
        headers = [("h1", Bytes.of_string "v1")] };
      { timestamp_delta = 2; offset_delta = 2;
        key = Some (Bytes.of_string "key2");
        value = None;
        headers = [] };
    ];
  } in
  let encoded = Kafka_record_batch.encode batch in
  check "encoded length > 61" (Bytes.length encoded > 61);
  (* Verify magic byte *)
  check "magic=2" (Bytes.get_uint8 encoded 16 = 2);
  (* Verify record count in header *)
  check "record count=3"
    (Kafka_record_batch.record_count_raw encoded ~off:0
       ~len:(Bytes.length encoded) = 3);
  (* Decode *)
  let decoded = Kafka_record_batch.decode encoded
    ~off:0 ~len:(Bytes.length encoded) in
  check "base_offset" (decoded.base_offset = 42L);
  check "3 records" (List.length decoded.records = 3);
  (* Check first record *)
  let r0 = List.nth decoded.records 0 in
  check "r0 key" (r0.key = Some (Bytes.of_string "key0"));
  check "r0 value" (r0.value = Some (Bytes.of_string "value0"));
  check "r0 offset_delta" (r0.offset_delta = 0);
  (* Check second record *)
  let r1 = List.nth decoded.records 1 in
  check "r1 key=None" (r1.key = None);
  check "r1 value" (r1.value = Some (Bytes.of_string "value1"));
  check "r1 headers" (List.length r1.headers = 1);
  check "r1 header key"
    (fst (List.hd r1.headers) = "h1");
  check "r1 header value"
    (snd (List.hd r1.headers) = Bytes.of_string "v1");
  (* Check third record *)
  let r2 = List.nth decoded.records 2 in
  check "r2 value=None" (r2.value = None);
  check "r2 key" (r2.key = Some (Bytes.of_string "key2"));
  (* CRC validation: corrupt a byte and verify decode fails *)
  let corrupted = Bytes.copy encoded in
  let last = Bytes.length corrupted - 1 in
  Bytes.set_uint8 corrupted last ((Bytes.get_uint8 corrupted last) lxor 0xFF);
  let crc_ok = try
    ignore (Kafka_record_batch.decode corrupted ~off:0 ~len:(Bytes.length corrupted));
    false
  with Failure msg ->
    String.length msg > 0 (* CRC mismatch error *)
  in
  check "CRC corruption detected" crc_ok

(* --- RecordBatch with empty records --- *)

let test_record_batch_empty () =
  section "RecordBatch empty";
  let batch = Kafka_record_batch.{
    base_offset = 0L;
    partition_leader_epoch = 0l;
    attributes = 0;
    last_offset_delta = -1l;
    first_timestamp = 0L;
    max_timestamp = 0L;
    producer_id = -1L;
    producer_epoch = -1;
    base_sequence = -1l;
    records = [];
  } in
  let encoded = Kafka_record_batch.encode batch in
  check "empty batch = 61 bytes" (Bytes.length encoded = 61);
  let decoded = Kafka_record_batch.decode encoded
    ~off:0 ~len:(Bytes.length encoded) in
  check "0 records" (List.length decoded.records = 0)

(* --- Frame reading --- *)

let test_framing () =
  section "Framing";
  (* Encode a response with framing *)
  let resp = Kafka_types.ApiVersionsResp {
    av_error_code = 0;
    av_api_versions = [];
  } in
  let frame = Kafka_codec.encode_framed_response 99l resp in
  (* Read it back *)
  (match Kafka_codec.read_framed frame ~off:0 ~len:(Bytes.length frame) with
   | None -> check "frame parse" false
   | Some (payload, consumed) ->
     check "consumed all bytes" (consumed = Bytes.length frame);
     check "payload non-empty" (Bytes.length payload > 0));
  (* Partial frame *)
  check "partial frame returns None"
    (Kafka_codec.read_framed frame ~off:0 ~len:3 = None);
  (* Frame with insufficient body *)
  check "short body returns None"
    (Kafka_codec.read_framed frame ~off:0 ~len:5 = None)

(* --- Topic config --- *)

let test_topic_config () =
  section "Topic config";
  let cfg = Kafka_topic_config.create
    ~node_id:0 ~host:"localhost" ~port:9092
    ~topics:[("bench", 6); ("test", 3)] in
  check "2 topics" (List.length cfg.topics = 2);
  (match Kafka_topic_config.find_topic cfg "bench" with
   | Some t ->
     check "bench has 6 partitions" (t.num_partitions = 6);
     check "bench p0 stream_id" ((List.hd t.partitions).stream_id = "bench-0")
   | None -> check "find bench topic" false);
  check "unknown topic" (Kafka_topic_config.find_topic cfg "unknown" = None);
  check "stream_id format"
    (Kafka_topic_config.stream_id_for_partition "bench" 3 = "bench-3")

(* --- Run all tests --- *)

let () =
  Printf.printf "Kafka Wire Protocol Tests\n%!";
  Printf.printf "=========================\n%!";
  test_crc32c ();
  test_varint ();
  test_codec_primitives ();
  test_api_versions ();
  test_metadata_request ();
  test_produce_request ();
  test_fetch_request ();
  test_list_offsets_request ();
  test_init_producer_id ();
  test_record_batch_roundtrip ();
  test_record_batch_empty ();
  test_framing ();
  test_topic_config ();
  Printf.printf "\n=========================\n%!";
  Printf.printf "%d/%d tests passed\n%!" !tests_passed !tests_run;
  if !tests_passed < !tests_run then exit 1
