/* RocksDB C stubs for Lattice
   Opaque handles passed as nativeint (intptr_t).
   Replaces ctypes FFI for lower allocation overhead. */

#include <caml/mlvalues.h>
#include <caml/memory.h>
#include <caml/alloc.h>
#include <caml/fail.h>
#include <string.h>
#include <rocksdb/c.h>

/* ── helpers ─────────────────────────────────────────────────────── */

static inline void *Nativeint_ptr(value v) { return (void *)Nativeint_val(v); }

/* Check errptr; if non-NULL, copy message and free, then raise. */
static inline void check_err(char *err)
{
  if (err) {
    /* caml_failwith copies the string, so we can free the original. */
    /* But caml_failwith raises, so free first. */
    char buf[512];
    size_t n = strlen(err);
    if (n >= sizeof(buf)) n = sizeof(buf) - 1;
    memcpy(buf, err, n);
    buf[n] = '\0';
    rocksdb_free(err);
    caml_failwith(buf);
  }
}

/* ── Options ─────────────────────────────────────────────────────── */

CAMLprim value lattice_rocksdb_options_create(value unit)
{
  (void)unit;
  return caml_copy_nativeint((intptr_t)rocksdb_options_create());
}

CAMLprim value lattice_rocksdb_options_destroy(value v_opts)
{
  rocksdb_options_destroy(Nativeint_ptr(v_opts));
  return Val_unit;
}

CAMLprim value lattice_rocksdb_options_set_create_if_missing(value v_opts, value v_flag)
{
  rocksdb_options_set_create_if_missing(Nativeint_ptr(v_opts),
                                        (unsigned char)Bool_val(v_flag));
  return Val_unit;
}

/* ── ReadOptions ─────────────────────────────────────────────────── */

CAMLprim value lattice_rocksdb_readoptions_create(value unit)
{
  (void)unit;
  return caml_copy_nativeint((intptr_t)rocksdb_readoptions_create());
}

CAMLprim value lattice_rocksdb_readoptions_destroy(value v_ro)
{
  rocksdb_readoptions_destroy(Nativeint_ptr(v_ro));
  return Val_unit;
}

/* ── WriteOptions ────────────────────────────────────────────────── */

CAMLprim value lattice_rocksdb_writeoptions_create(value unit)
{
  (void)unit;
  return caml_copy_nativeint((intptr_t)rocksdb_writeoptions_create());
}

CAMLprim value lattice_rocksdb_writeoptions_destroy(value v_wo)
{
  rocksdb_writeoptions_destroy(Nativeint_ptr(v_wo));
  return Val_unit;
}

CAMLprim value lattice_rocksdb_writeoptions_set_sync(value v_wo, value v_flag)
{
  rocksdb_writeoptions_set_sync(Nativeint_ptr(v_wo),
                                (unsigned char)Bool_val(v_flag));
  return Val_unit;
}

/* ── Database ────────────────────────────────────────────────────── */

CAMLprim value lattice_rocksdb_open(value v_opts, value v_path)
{
  char *err = NULL;
  rocksdb_t *db = rocksdb_open(Nativeint_ptr(v_opts), String_val(v_path), &err);
  check_err(err);
  return caml_copy_nativeint((intptr_t)db);
}

CAMLprim value lattice_rocksdb_close(value v_db)
{
  rocksdb_close(Nativeint_ptr(v_db));
  return Val_unit;
}

/* put(db, wopts, key, value) — extracts string data+length in C */
CAMLprim value lattice_rocksdb_put(value v_db, value v_wo,
                                   value v_key, value v_val)
{
  char *err = NULL;
  rocksdb_put(Nativeint_ptr(v_db),
              Nativeint_ptr(v_wo),
              String_val(v_key), caml_string_length(v_key),
              String_val(v_val), caml_string_length(v_val),
              &err);
  check_err(err);
  return Val_unit;
}

/* get(db, ropts, key) → string option */
CAMLprim value lattice_rocksdb_get(value v_db, value v_ro, value v_key)
{
  CAMLparam3(v_db, v_ro, v_key);
  CAMLlocal2(v_some, v_str);
  char *err = NULL;
  size_t vallen = 0;
  char *val = rocksdb_get(Nativeint_ptr(v_db),
                          Nativeint_ptr(v_ro),
                          String_val(v_key), caml_string_length(v_key),
                          &vallen, &err);
  check_err(err);
  if (val == NULL) {
    CAMLreturn(Val_none);
  }
  v_str = caml_alloc_initialized_string(vallen, val);
  rocksdb_free(val);
  v_some = caml_alloc(1, 0); /* Some */
  Store_field(v_some, 0, v_str);
  CAMLreturn(v_some);
}

/* delete(db, wopts, key) */
CAMLprim value lattice_rocksdb_delete(value v_db, value v_wo, value v_key)
{
  char *err = NULL;
  rocksdb_delete(Nativeint_ptr(v_db),
                 Nativeint_ptr(v_wo),
                 String_val(v_key), caml_string_length(v_key),
                 &err);
  check_err(err);
  return Val_unit;
}

/* ── WriteBatch ──────────────────────────────────────────────────── */

CAMLprim value lattice_rocksdb_writebatch_create(value unit)
{
  (void)unit;
  return caml_copy_nativeint((intptr_t)rocksdb_writebatch_create());
}

CAMLprim value lattice_rocksdb_writebatch_destroy(value v_wb)
{
  rocksdb_writebatch_destroy(Nativeint_ptr(v_wb));
  return Val_unit;
}

CAMLprim value lattice_rocksdb_writebatch_clear(value v_wb)
{
  rocksdb_writebatch_clear(Nativeint_ptr(v_wb));
  return Val_unit;
}

CAMLprim value lattice_rocksdb_writebatch_put(value v_wb,
                                              value v_key, value v_val)
{
  rocksdb_writebatch_put(Nativeint_ptr(v_wb),
                         String_val(v_key), caml_string_length(v_key),
                         String_val(v_val), caml_string_length(v_val));
  return Val_unit;
}

CAMLprim value lattice_rocksdb_writebatch_delete(value v_wb, value v_key)
{
  rocksdb_writebatch_delete(Nativeint_ptr(v_wb),
                            String_val(v_key), caml_string_length(v_key));
  return Val_unit;
}

/* write(db, wopts, batch) */
CAMLprim value lattice_rocksdb_write(value v_db, value v_wo, value v_wb)
{
  char *err = NULL;
  rocksdb_write(Nativeint_ptr(v_db),
                Nativeint_ptr(v_wo),
                Nativeint_ptr(v_wb),
                &err);
  check_err(err);
  return Val_unit;
}

/* ── Iterator ────────────────────────────────────────────────────── */

CAMLprim value lattice_rocksdb_create_iterator(value v_db, value v_ro)
{
  rocksdb_iterator_t *it = rocksdb_create_iterator(Nativeint_ptr(v_db),
                                                    Nativeint_ptr(v_ro));
  return caml_copy_nativeint((intptr_t)it);
}

CAMLprim value lattice_rocksdb_iter_destroy(value v_it)
{
  rocksdb_iter_destroy(Nativeint_ptr(v_it));
  return Val_unit;
}

CAMLprim value lattice_rocksdb_iter_valid(value v_it)
{
  return Val_bool(rocksdb_iter_valid(Nativeint_ptr(v_it)));
}

CAMLprim value lattice_rocksdb_iter_seek_to_first(value v_it)
{
  rocksdb_iter_seek_to_first(Nativeint_ptr(v_it));
  return Val_unit;
}

CAMLprim value lattice_rocksdb_iter_seek(value v_it, value v_key)
{
  rocksdb_iter_seek(Nativeint_ptr(v_it),
                    String_val(v_key), caml_string_length(v_key));
  return Val_unit;
}

CAMLprim value lattice_rocksdb_iter_next(value v_it)
{
  rocksdb_iter_next(Nativeint_ptr(v_it));
  return Val_unit;
}

/* iter_key(it) → string */
CAMLprim value lattice_rocksdb_iter_key(value v_it)
{
  size_t len = 0;
  const char *key = rocksdb_iter_key(Nativeint_ptr(v_it), &len);
  return caml_alloc_initialized_string(len, key);
}

/* iter_value(it) → string */
CAMLprim value lattice_rocksdb_iter_value(value v_it)
{
  size_t len = 0;
  const char *val = rocksdb_iter_value(Nativeint_ptr(v_it), &len);
  return caml_alloc_initialized_string(len, val);
}
