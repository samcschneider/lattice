(** Hybrid Logical Clock (HLC) implementation

    HLC combines wall-clock time with a logical counter to provide:
    - Monotonically increasing timestamps
    - Causality tracking without coordination
    - Bounded clock skew tolerance

    Format: 64-bit timestamp
    - Upper 48 bits: wall clock milliseconds (good until year 10889)
    - Lower 16 bits: logical counter (65536 events per millisecond)
*)

external box_int64 : int64# -> (int64[@local_opt]) = "%box_int64"
external unbox_int64 : (int64[@local_opt]) -> int64# = "%unbox_int64"

type t = {
  wall_ms: int64#;   (* wall clock in milliseconds, unboxed *)
  logical: int;      (* logical counter, resets when wall advances *)
  node_id: int;      (* node identifier for tie-breaking *)
}

(* Pack HLC into 64-bit integer for storage *)
let to_int64 hlc =
  let wall_ms = box_int64 hlc.wall_ms in
  let wall_shifted = Int64.shift_left wall_ms 16 in
  Int64.logor wall_shifted (Int64.of_int (hlc.logical land 0xFFFF))

(* Unpack 64-bit integer to HLC (node_id not stored, defaults to 0) *)
let of_int64 ?(node_id=0) packed =
  let wall_ms = Int64.shift_right_logical packed 16 in
  let logical = Int64.to_int (Int64.logand packed 0xFFFFL) in
  { wall_ms = unbox_int64 wall_ms; logical; node_id }

(* Compare two HLCs *)
let compare a b =
  let c = Int64.compare (box_int64 a.wall_ms) (box_int64 b.wall_ms) in
  if c <> 0 then c
  else
    let c = Int.compare a.logical b.logical in
    if c <> 0 then c
    else Int.compare a.node_id b.node_id

let equal a b = compare a b = 0

(* Comparison operators - use these for HLC comparisons *)
let lt a b = compare a b < 0
let le a b = compare a b <= 0
let gt a b = compare a b > 0
let ge a b = compare a b >= 0

(* Shadowing operators for use in expressions - be careful! *)
module Infix = struct
  let ( < ) = lt
  let ( <= ) = le
  let ( > ) = gt
  let ( >= ) = ge
end

(* Get current wall clock in milliseconds *)
let wall_clock_ms () =
  Int64.of_float (Unix.gettimeofday () *. 1000.0)

(* Create initial HLC for a node *)
let create ~node_id =
  { wall_ms = unbox_int64 (wall_clock_ms ()); logical = 0; node_id }

(* HLC state for a node *)
type clock = {
  mutable last: t;
  node_id: int;
  mutable max_drift_ms: int64#;  (* maximum allowed clock drift, unboxed *)
}

let create_clock ~node_id ?(max_drift_ms=60000L) () =
  {
    last = { wall_ms = unbox_int64 0L; logical = 0; node_id };
    node_id;
    max_drift_ms = unbox_int64 max_drift_ms;
  }

(* Generate next timestamp for a local event *)
let tick clock =
  let now = wall_clock_ms () in
  let last_wall = box_int64 clock.last.wall_ms in
  let next =
    if Int64.compare now last_wall > 0 then
      (* Wall clock advanced, reset logical counter *)
      { wall_ms = unbox_int64 now; logical = 0; node_id = clock.node_id }
    else
      (* Wall clock hasn't advanced, increment logical *)
      { clock.last with logical = clock.last.logical + 1 }
  in
  clock.last <- next;
  next

(* Update clock when receiving a message with timestamp *)
let receive clock remote_ts =
  let now = wall_clock_ms () in
  let last_wall = box_int64 clock.last.wall_ms in
  let remote_wall = box_int64 remote_ts.wall_ms in
  let max_drift = box_int64 clock.max_drift_ms in

  (* Check for excessive drift *)
  if Int64.compare (Int64.sub remote_wall now) max_drift > 0 then
    failwith (Printf.sprintf "HLC: remote clock too far ahead (drift: %Ld ms)"
      (Int64.sub remote_wall now));

  let next =
    if Int64.compare now last_wall > 0 &&
       Int64.compare now remote_wall > 0 then
      (* Local wall clock is ahead, use it *)
      { wall_ms = unbox_int64 now; logical = 0; node_id = clock.node_id }
    else if Int64.compare last_wall remote_wall > 0 then
      (* Our last timestamp is ahead of remote *)
      { clock.last with logical = clock.last.logical + 1 }
    else if Int64.compare remote_wall last_wall > 0 then
      (* Remote is ahead, adopt its wall time *)
      { wall_ms = remote_ts.wall_ms; logical = remote_ts.logical + 1; node_id = clock.node_id }
    else
      (* Same wall time, take max logical + 1 *)
      { wall_ms = clock.last.wall_ms;
        logical = max clock.last.logical remote_ts.logical + 1;
        node_id = clock.node_id }
  in
  clock.last <- next;
  next

(* Format HLC for display *)
let to_string hlc =
  Printf.sprintf "%Ld.%04d@%d" (box_int64 hlc.wall_ms) hlc.logical hlc.node_id

(* Parse HLC from string *)
let of_string s =
  Scanf.sscanf s "%Ld.%d@%d" (fun wall_ms logical node_id ->
    { wall_ms = unbox_int64 wall_ms; logical; node_id })

(* Format as sortable hex string (for RocksDB keys) *)
let to_hex hlc =
  Printf.sprintf "%012Lx%04x" (box_int64 hlc.wall_ms) hlc.logical

(* Parse from hex string *)
let of_hex ?(node_id=0) s =
  let wall_ms = Int64.of_string ("0x" ^ String.sub s 0 12) in
  let logical = int_of_string ("0x" ^ String.sub s 12 4) in
  { wall_ms = unbox_int64 wall_ms; logical; node_id }
