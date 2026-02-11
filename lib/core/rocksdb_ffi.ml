(** RocksDB FFI bindings via direct C stubs

    Opaque handles stored as nativeint.  All low-level FFI overhead is in
    rocksdb_stubs.c — this module provides the high-level OCaml wrapper
    that the rest of the codebase depends on. *)

(* ============================================
   External declarations (C stubs)
   ============================================ *)

(* Options *)
external options_create : unit -> nativeint = "lattice_rocksdb_options_create"
external options_destroy : nativeint -> unit = "lattice_rocksdb_options_destroy"
external options_set_create_if_missing : nativeint -> bool -> unit
  = "lattice_rocksdb_options_set_create_if_missing"

(* ReadOptions *)
external readoptions_create : unit -> nativeint = "lattice_rocksdb_readoptions_create"
external readoptions_destroy : nativeint -> unit = "lattice_rocksdb_readoptions_destroy"

(* WriteOptions *)
external writeoptions_create : unit -> nativeint = "lattice_rocksdb_writeoptions_create"
external writeoptions_destroy : nativeint -> unit = "lattice_rocksdb_writeoptions_destroy"
external writeoptions_set_sync : nativeint -> bool -> unit
  = "lattice_rocksdb_writeoptions_set_sync"

(* Database *)
external db_open : nativeint -> string -> nativeint = "lattice_rocksdb_open"
external db_close : nativeint -> unit = "lattice_rocksdb_close"
external db_put : nativeint -> nativeint -> string -> string -> unit
  = "lattice_rocksdb_put"
external db_get : nativeint -> nativeint -> string -> string option
  = "lattice_rocksdb_get"
external db_delete : nativeint -> nativeint -> string -> unit
  = "lattice_rocksdb_delete"

(* WriteBatch *)
external writebatch_create : unit -> nativeint = "lattice_rocksdb_writebatch_create"
external writebatch_destroy : nativeint -> unit = "lattice_rocksdb_writebatch_destroy"
external writebatch_clear : nativeint -> unit = "lattice_rocksdb_writebatch_clear"
external writebatch_put : nativeint -> string -> string -> unit
  = "lattice_rocksdb_writebatch_put"
external writebatch_delete : nativeint -> string -> unit
  = "lattice_rocksdb_writebatch_delete"
external db_write : nativeint -> nativeint -> nativeint -> unit
  = "lattice_rocksdb_write"

(* Iterator *)
external iter_create : nativeint -> nativeint -> nativeint
  = "lattice_rocksdb_create_iterator"
external iter_destroy : nativeint -> unit = "lattice_rocksdb_iter_destroy"
external iter_valid : nativeint -> bool = "lattice_rocksdb_iter_valid"
external iter_seek_to_first : nativeint -> unit = "lattice_rocksdb_iter_seek_to_first"
external iter_seek : nativeint -> string -> unit = "lattice_rocksdb_iter_seek"
external iter_next : nativeint -> unit = "lattice_rocksdb_iter_next"
external iter_key : nativeint -> string = "lattice_rocksdb_iter_key"
external iter_value : nativeint -> string = "lattice_rocksdb_iter_value"

(* ============================================
   High-level OCaml wrapper
   ============================================ *)

exception RocksDBError of string

module Options = struct
  type t = nativeint

  let create () = options_create ()
  let destroy t = options_destroy t
  let set_create_if_missing t v = options_set_create_if_missing t v
end

module ReadOptions = struct
  type t = nativeint

  let create () = readoptions_create ()
  let destroy t = readoptions_destroy t
end

module WriteOptions = struct
  type t = nativeint

  let create () = writeoptions_create ()
  let destroy t = writeoptions_destroy t
  let set_sync t v = writeoptions_set_sync t v
end

module WriteBatch = struct
  type t = nativeint

  let create () = writebatch_create ()
  let destroy t = writebatch_destroy t
  let clear t = writebatch_clear t
  let put t ~key ~value = writebatch_put t key value
  let delete t ~key = writebatch_delete t key
end

module Iterator = struct
  type t = {
    handle: nativeint;
    mutable valid: bool;
  }

  let create db ropts =
    let handle = iter_create db ropts in
    { handle; valid = false }

  let destroy t = iter_destroy t.handle

  let seek_to_first t =
    iter_seek_to_first t.handle;
    t.valid <- iter_valid t.handle

  let seek t key =
    iter_seek t.handle key;
    t.valid <- iter_valid t.handle

  let is_valid t = t.valid

  let next t =
    iter_next t.handle;
    t.valid <- iter_valid t.handle

  let key t = iter_key t.handle
  let value t = iter_value t.handle
end

module DB = struct
  type t = {
    db: nativeint;
    wopts: WriteOptions.t;
    ropts: ReadOptions.t;
    sync: bool;
  }

  let open_db ?(create_if_missing=true) ?(sync=true) path =
    let opts = Options.create () in
    if create_if_missing then
      Options.set_create_if_missing opts true;
    let db =
      try db_open opts path
      with Failure msg ->
        Options.destroy opts;
        raise (RocksDBError msg)
    in
    Options.destroy opts;
    let wopts = WriteOptions.create () in
    WriteOptions.set_sync wopts sync;
    {
      db;
      wopts;
      ropts = ReadOptions.create ();
      sync;
    }

  let close t =
    WriteOptions.destroy t.wopts;
    ReadOptions.destroy t.ropts;
    db_close t.db

  let put t ~key ~value =
    try db_put t.db t.wopts key value
    with Failure msg -> raise (RocksDBError msg)

  let get t ~key =
    try db_get t.db t.ropts key
    with Failure msg -> raise (RocksDBError msg)

  let delete t ~key =
    try db_delete t.db t.wopts key
    with Failure msg -> raise (RocksDBError msg)

  let write t batch =
    try db_write t.db t.wopts batch
    with Failure msg -> raise (RocksDBError msg)

  let create_iterator t =
    Iterator.create t.db t.ropts
end
