(** Kafka-specific view of cluster metadata.

    Tracks partition-to-node assignments, ISR membership, and broker info.
    Updated from Raft-committed metadata; queried by kafka_server for
    Metadata responses and leadership checks. *)

type partition_assignment = {
  topic: string;
  partition_id: int;
  leader_node_id: int;
  replica_node_ids: int list;
  isr_node_ids: int list;
}

type broker_info = {
  node_id: int;
  host: string;
  kafka_port: int;
}

type t = {
  my_node_id: int;
  assignments: (string, partition_assignment) Hashtbl.t;  (* stream_id -> assignment *)
  brokers: broker_info list ref;
  lock: Mutex.t;
}

let create ~node_id () = {
  my_node_id = node_id;
  assignments = Hashtbl.create 64;
  brokers = ref [];
  lock = Mutex.create ();
}

(* Stream ID is "{topic}-{partition}" *)
let stream_id_of topic partition_id =
  Printf.sprintf "%s-%d" topic partition_id

let update_assignments t (assignments : partition_assignment list) =
  Mutex.lock t.lock;
  List.iter (fun a ->
    let sid = stream_id_of a.topic a.partition_id in
    Hashtbl.replace t.assignments sid a
  ) assignments;
  Mutex.unlock t.lock

let update_assignment t (a : partition_assignment) =
  Mutex.lock t.lock;
  let sid = stream_id_of a.topic a.partition_id in
  Hashtbl.replace t.assignments sid a;
  Mutex.unlock t.lock

let is_leader t ~stream_id =
  Mutex.lock t.lock;
  let result = match Hashtbl.find_opt t.assignments stream_id with
  | Some a -> a.leader_node_id = t.my_node_id
  | None -> false
  in
  Mutex.unlock t.lock;
  result

let get_leader t ~stream_id =
  Mutex.lock t.lock;
  let result = match Hashtbl.find_opt t.assignments stream_id with
  | Some a -> Some a.leader_node_id
  | None -> None
  in
  Mutex.unlock t.lock;
  result

let get_assignment t ~stream_id =
  Mutex.lock t.lock;
  let result = Hashtbl.find_opt t.assignments stream_id in
  Mutex.unlock t.lock;
  result

let all_assignments_for_topic t topic =
  Mutex.lock t.lock;
  let result = Hashtbl.fold (fun _sid a acc ->
    if a.topic = topic then a :: acc else acc
  ) t.assignments [] in
  Mutex.unlock t.lock;
  List.sort (fun a b -> compare a.partition_id b.partition_id) result

let update_isr t ~stream_id ~isr =
  Mutex.lock t.lock;
  (match Hashtbl.find_opt t.assignments stream_id with
   | Some a ->
       Hashtbl.replace t.assignments stream_id { a with isr_node_ids = isr }
   | None -> ());
  Mutex.unlock t.lock

let set_brokers t brokers =
  Mutex.lock t.lock;
  t.brokers := List.map (fun (node_id, host, kafka_port) ->
    { node_id; host; kafka_port }
  ) brokers;
  Mutex.unlock t.lock

let add_broker t (node_id, host, kafka_port) =
  Mutex.lock t.lock;
  let exists = List.exists (fun b -> b.node_id = node_id) !(t.brokers) in
  if not exists then
    t.brokers := { node_id; host; kafka_port } :: !(t.brokers);
  Mutex.unlock t.lock

let get_brokers t =
  Mutex.lock t.lock;
  let result = !(t.brokers) in
  Mutex.unlock t.lock;
  result

let get_controller_id t =
  (* In cluster mode, controller = Raft leader. Caller sets this. *)
  Mutex.lock t.lock;
  let result = t.my_node_id in  (* fallback; overridden by caller *)
  Mutex.unlock t.lock;
  result
