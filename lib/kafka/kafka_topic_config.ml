(** Static topic/partition configuration for the Kafka-compatible endpoint.

    Kafka clients expect topic/partition metadata from Metadata responses.
    This module holds the configured topics and maps them to Lattice stream IDs. *)

type partition_info = {
  partition_id: int;
  stream_id: string;   (* "{topic}-{partition}" in Lattice *)
}

type topic_info = {
  topic_name: string;
  partitions: partition_info list;
  num_partitions: int;
}

type t = {
  topics: topic_info list;
  node_id: int;
  host: string;
  port: int;
}

let create ~node_id ~host ~port ~topics =
  let topics = List.map (fun (name, num_partitions) ->
    let partitions = List.init num_partitions (fun i ->
      { partition_id = i;
        stream_id = Printf.sprintf "%s-%d" name i }
    ) in
    { topic_name = name; partitions; num_partitions }
  ) topics in
  { topics; node_id; host; port }

let find_topic t name =
  List.find_opt (fun ti -> ti.topic_name = name) t.topics

let stream_id_for_partition topic_name partition_id =
  Printf.sprintf "%s-%d" topic_name partition_id

let partition_for_key ~num_partitions key =
  (* Murmur2-like hash for Kafka's default partitioner compatibility *)
  let h = ref 0x9747b28c in
  for i = 0 to Bytes.length key - 1 do
    h := !h lxor (Bytes.get_uint8 key i);
    h := !h * 0x5bd1e995;
    h := !h lxor (!h lsr 15)
  done;
  (abs !h) mod num_partitions
