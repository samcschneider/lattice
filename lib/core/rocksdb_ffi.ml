(** RocksDB FFI bindings using ctypes

    Direct bindings to the RocksDB C API (rocksdb/c.h).
    Works with RocksDB 8.x and later.
*)

open Ctypes

(* Load the rocksdb library explicitly *)
let () =
  let _ = Dl.dlopen ~filename:"librocksdb.so" ~flags:[Dl.RTLD_NOW; Dl.RTLD_GLOBAL] in
  ()

open Foreign

(* Opaque types *)
type rocksdb
let rocksdb : rocksdb structure typ = structure "rocksdb_t"
let rocksdb_ptr = ptr rocksdb

type rocksdb_options
let rocksdb_options : rocksdb_options structure typ = structure "rocksdb_options_t"
let rocksdb_options_ptr = ptr rocksdb_options

type rocksdb_readoptions
let rocksdb_readoptions : rocksdb_readoptions structure typ = structure "rocksdb_readoptions_t"
let rocksdb_readoptions_ptr = ptr rocksdb_readoptions

type rocksdb_writeoptions
let rocksdb_writeoptions : rocksdb_writeoptions structure typ = structure "rocksdb_writeoptions_t"
let rocksdb_writeoptions_ptr = ptr rocksdb_writeoptions

type rocksdb_writebatch
let rocksdb_writebatch : rocksdb_writebatch structure typ = structure "rocksdb_writebatch_t"
let rocksdb_writebatch_ptr = ptr rocksdb_writebatch

type rocksdb_iterator
let rocksdb_iterator : rocksdb_iterator structure typ = structure "rocksdb_iterator_t"
let rocksdb_iterator_ptr = ptr rocksdb_iterator

(* Error handling: RocksDB returns errors via char** errptr *)
let errptr = ptr (ptr char)

(* Options *)
let rocksdb_options_create =
  foreign "rocksdb_options_create" (void @-> returning rocksdb_options_ptr)

let rocksdb_options_destroy =
  foreign "rocksdb_options_destroy" (rocksdb_options_ptr @-> returning void)

let rocksdb_options_set_create_if_missing =
  foreign "rocksdb_options_set_create_if_missing"
    (rocksdb_options_ptr @-> uchar @-> returning void)

(* Read/Write options *)
let rocksdb_readoptions_create =
  foreign "rocksdb_readoptions_create" (void @-> returning rocksdb_readoptions_ptr)

let rocksdb_readoptions_destroy =
  foreign "rocksdb_readoptions_destroy" (rocksdb_readoptions_ptr @-> returning void)

let rocksdb_writeoptions_create =
  foreign "rocksdb_writeoptions_create" (void @-> returning rocksdb_writeoptions_ptr)

let rocksdb_writeoptions_destroy =
  foreign "rocksdb_writeoptions_destroy" (rocksdb_writeoptions_ptr @-> returning void)

let rocksdb_writeoptions_set_sync =
  foreign "rocksdb_writeoptions_set_sync"
    (rocksdb_writeoptions_ptr @-> uchar @-> returning void)

(* Database operations *)
let rocksdb_open =
  foreign "rocksdb_open"
    (rocksdb_options_ptr @-> string @-> errptr @-> returning rocksdb_ptr)

let rocksdb_close =
  foreign "rocksdb_close" (rocksdb_ptr @-> returning void)

let rocksdb_put =
  foreign "rocksdb_put"
    (rocksdb_ptr @-> rocksdb_writeoptions_ptr @->
     ptr char @-> size_t @->  (* key, keylen *)
     ptr char @-> size_t @->  (* value, vallen *)
     errptr @-> returning void)

let rocksdb_get =
  foreign "rocksdb_get"
    (rocksdb_ptr @-> rocksdb_readoptions_ptr @->
     ptr char @-> size_t @->  (* key, keylen *)
     ptr size_t @->           (* vallen output *)
     errptr @-> returning (ptr char))

let rocksdb_delete =
  foreign "rocksdb_delete"
    (rocksdb_ptr @-> rocksdb_writeoptions_ptr @->
     ptr char @-> size_t @->  (* key, keylen *)
     errptr @-> returning void)

(* WriteBatch for atomic operations *)
let rocksdb_writebatch_create =
  foreign "rocksdb_writebatch_create" (void @-> returning rocksdb_writebatch_ptr)

let rocksdb_writebatch_destroy =
  foreign "rocksdb_writebatch_destroy" (rocksdb_writebatch_ptr @-> returning void)

let rocksdb_writebatch_clear =
  foreign "rocksdb_writebatch_clear" (rocksdb_writebatch_ptr @-> returning void)

let rocksdb_writebatch_put =
  foreign "rocksdb_writebatch_put"
    (rocksdb_writebatch_ptr @->
     ptr char @-> size_t @->  (* key, keylen *)
     ptr char @-> size_t @->  (* value, vallen *)
     returning void)

let rocksdb_writebatch_delete =
  foreign "rocksdb_writebatch_delete"
    (rocksdb_writebatch_ptr @->
     ptr char @-> size_t @->  (* key, keylen *)
     returning void)

let rocksdb_write =
  foreign "rocksdb_write"
    (rocksdb_ptr @-> rocksdb_writeoptions_ptr @->
     rocksdb_writebatch_ptr @-> errptr @-> returning void)

(* Iterator *)
let rocksdb_create_iterator =
  foreign "rocksdb_create_iterator"
    (rocksdb_ptr @-> rocksdb_readoptions_ptr @-> returning rocksdb_iterator_ptr)

let rocksdb_iter_destroy =
  foreign "rocksdb_iter_destroy" (rocksdb_iterator_ptr @-> returning void)

let rocksdb_iter_valid =
  foreign "rocksdb_iter_valid" (rocksdb_iterator_ptr @-> returning uchar)

let rocksdb_iter_seek_to_first =
  foreign "rocksdb_iter_seek_to_first" (rocksdb_iterator_ptr @-> returning void)

let rocksdb_iter_seek =
  foreign "rocksdb_iter_seek"
    (rocksdb_iterator_ptr @-> ptr char @-> size_t @-> returning void)

let rocksdb_iter_next =
  foreign "rocksdb_iter_next" (rocksdb_iterator_ptr @-> returning void)

let rocksdb_iter_key =
  foreign "rocksdb_iter_key"
    (rocksdb_iterator_ptr @-> ptr size_t @-> returning (ptr char))

let rocksdb_iter_value =
  foreign "rocksdb_iter_value"
    (rocksdb_iterator_ptr @-> ptr size_t @-> returning (ptr char))

(* Memory management *)
let rocksdb_free =
  foreign "rocksdb_free" (ptr char @-> returning void)

(* ============================================
   High-level OCaml wrapper
   ============================================ *)

exception RocksDBError of string

let check_error errp =
  let err = !@ errp in
  if not (is_null err) then begin
    let msg = coerce (ptr char) string err in
    rocksdb_free err;
    raise (RocksDBError msg)
  end

module Options = struct
  type t = rocksdb_options structure ptr

  let create () = rocksdb_options_create ()

  let destroy t = rocksdb_options_destroy t

  let set_create_if_missing t v =
    rocksdb_options_set_create_if_missing t (Unsigned.UChar.of_int (if v then 1 else 0))
end

module ReadOptions = struct
  type t = rocksdb_readoptions structure ptr

  let create () = rocksdb_readoptions_create ()
  let destroy t = rocksdb_readoptions_destroy t
end

module WriteOptions = struct
  type t = rocksdb_writeoptions structure ptr

  let create () = rocksdb_writeoptions_create ()
  let destroy t = rocksdb_writeoptions_destroy t

  let set_sync t v =
    rocksdb_writeoptions_set_sync t (Unsigned.UChar.of_int (if v then 1 else 0))
end

module WriteBatch = struct
  type t = rocksdb_writebatch structure ptr

  let create () = rocksdb_writebatch_create ()
  let destroy t = rocksdb_writebatch_destroy t
  let clear t = rocksdb_writebatch_clear t

  let put t ~key ~value =
    let key_ptr = coerce string (ptr char) key in
    let key_len = Unsigned.Size_t.of_int (String.length key) in
    let val_ptr = coerce string (ptr char) value in
    let val_len = Unsigned.Size_t.of_int (String.length value) in
    rocksdb_writebatch_put t key_ptr key_len val_ptr val_len

  let delete t ~key =
    let key_ptr = coerce string (ptr char) key in
    let key_len = Unsigned.Size_t.of_int (String.length key) in
    rocksdb_writebatch_delete t key_ptr key_len
end

module Iterator = struct
  type t = {
    iter: rocksdb_iterator structure ptr;
    mutable valid: bool;
  }

  let create db ropts =
    let iter = rocksdb_create_iterator db ropts in
    { iter; valid = false }

  let destroy t = rocksdb_iter_destroy t.iter

  let seek_to_first t =
    rocksdb_iter_seek_to_first t.iter;
    t.valid <- Unsigned.UChar.to_int (rocksdb_iter_valid t.iter) <> 0

  let seek t key =
    let key_ptr = coerce string (ptr char) key in
    let key_len = Unsigned.Size_t.of_int (String.length key) in
    rocksdb_iter_seek t.iter key_ptr key_len;
    t.valid <- Unsigned.UChar.to_int (rocksdb_iter_valid t.iter) <> 0

  let is_valid t = t.valid

  let next t =
    rocksdb_iter_next t.iter;
    t.valid <- Unsigned.UChar.to_int (rocksdb_iter_valid t.iter) <> 0

  let key t =
    let len_ptr = allocate size_t (Unsigned.Size_t.of_int 0) in
    let key_ptr = rocksdb_iter_key t.iter len_ptr in
    let len = Unsigned.Size_t.to_int (!@ len_ptr) in
    string_from_ptr key_ptr ~length:len

  let value t =
    let len_ptr = allocate size_t (Unsigned.Size_t.of_int 0) in
    let val_ptr = rocksdb_iter_value t.iter len_ptr in
    let len = Unsigned.Size_t.to_int (!@ len_ptr) in
    string_from_ptr val_ptr ~length:len
end

module DB = struct
  type t = {
    db: rocksdb structure ptr;
    wopts: WriteOptions.t;
    ropts: ReadOptions.t;
    sync: bool;
  }

  let open_db ?(create_if_missing=true) ?(sync=true) path =
    let opts = Options.create () in
    if create_if_missing then
      Options.set_create_if_missing opts true;
    let errp = allocate (ptr char) (from_voidp char null) in
    let db = rocksdb_open opts path errp in
    Options.destroy opts;
    check_error errp;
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
    rocksdb_close t.db

  let put t ~key ~value =
    let key_ptr = coerce string (ptr char) key in
    let key_len = Unsigned.Size_t.of_int (String.length key) in
    let val_ptr = coerce string (ptr char) value in
    let val_len = Unsigned.Size_t.of_int (String.length value) in
    let errp = allocate (ptr char) (from_voidp char null) in
    rocksdb_put t.db t.wopts key_ptr key_len val_ptr val_len errp;
    check_error errp

  let get t ~key =
    let key_ptr = coerce string (ptr char) key in
    let key_len = Unsigned.Size_t.of_int (String.length key) in
    let len_ptr = allocate size_t (Unsigned.Size_t.of_int 0) in
    let errp = allocate (ptr char) (from_voidp char null) in
    let result = rocksdb_get t.db t.ropts key_ptr key_len len_ptr errp in
    check_error errp;
    if is_null result then
      None
    else begin
      let len = Unsigned.Size_t.to_int (!@ len_ptr) in
      let s = string_from_ptr result ~length:len in
      rocksdb_free result;
      Some s
    end

  let delete t ~key =
    let key_ptr = coerce string (ptr char) key in
    let key_len = Unsigned.Size_t.of_int (String.length key) in
    let errp = allocate (ptr char) (from_voidp char null) in
    rocksdb_delete t.db t.wopts key_ptr key_len errp;
    check_error errp

  let write t batch =
    let errp = allocate (ptr char) (from_voidp char null) in
    rocksdb_write t.db t.wopts batch errp;
    check_error errp

  let create_iterator t =
    Iterator.create t.db t.ropts
end
