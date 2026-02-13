/*
 * mmap helpers: msync and madvise for memory-mapped segment files.
 *
 * These supplement OCaml's Unix.map_file with operations not exposed
 * by the standard library.
 */

#include <caml/mlvalues.h>
#include <caml/memory.h>
#include <caml/bigarray.h>
#include <caml/fail.h>
#include <sys/mman.h>
#include <string.h>
#include <errno.h>

/* Get the raw pointer from a Bigarray (char, c_layout) */
static inline void *ba_ptr(value ba, intnat off) {
  return (char *)Caml_ba_data_val(ba) + off;
}

/* msync(addr + off, len, MS_ASYNC) — non-blocking flush to disk */
CAMLprim value lattice_msync(value ba, value v_off, value v_len) {
  intnat off = Long_val(v_off);
  intnat len = Long_val(v_len);
  void *addr = ba_ptr(ba, off);
  if (msync(addr, (size_t)len, MS_ASYNC) != 0)
    caml_failwith(strerror(errno));
  return Val_unit;
}

/* madvise(addr + off, len, MADV_SEQUENTIAL) — readahead hint for fetch */
CAMLprim value lattice_madvise_sequential(value ba, value v_off, value v_len) {
  intnat off = Long_val(v_off);
  intnat len = Long_val(v_len);
  void *addr = ba_ptr(ba, off);
  if (madvise(addr, (size_t)len, MADV_SEQUENTIAL) != 0)
    caml_failwith(strerror(errno));
  return Val_unit;
}

/* madvise(addr + off, len, MADV_DONTNEED) — release page cache for old segments */
CAMLprim value lattice_madvise_dontneed(value ba, value v_off, value v_len) {
  intnat off = Long_val(v_off);
  intnat len = Long_val(v_len);
  void *addr = ba_ptr(ba, off);
  if (madvise(addr, (size_t)len, MADV_DONTNEED) != 0)
    caml_failwith(strerror(errno));
  return Val_unit;
}
