/* CRC32 C stubs for Lattice — wraps zlib crc32() directly */

#include <caml/mlvalues.h>
#include <caml/memory.h>
#include <caml/alloc.h>
#include <caml/fail.h>
#include <zlib.h>

/* lattice_crc32(data : string) : int32
   CRC32 over a full OCaml string. */
CAMLprim value lattice_crc32(value v_data)
{
  const unsigned char *buf = (const unsigned char *)String_val(v_data);
  mlsize_t len = caml_string_length(v_data);
  uLong crc = crc32(0L, buf, (uInt)len);
  return caml_copy_int32((int32_t)crc);
}

/* lattice_crc32_bytes(buf : bytes, off : int, len : int) : int32
   CRC32 over a byte range — avoids Bytes.sub_string allocation. */
CAMLprim value lattice_crc32_bytes(value v_buf, value v_off, value v_len)
{
  CAMLparam3(v_buf, v_off, v_len);
  intnat off = Long_val(v_off);
  intnat len = Long_val(v_len);
  mlsize_t buf_len = caml_string_length(v_buf);
  if (off < 0 || len < 0 || (mlsize_t)(off + len) > buf_len)
    caml_invalid_argument("lattice_crc32_bytes: out of bounds");
  const unsigned char *buf = (const unsigned char *)Bytes_val(v_buf) + off;
  uLong crc = crc32(0L, buf, (uInt)len);
  CAMLreturn(caml_copy_int32((int32_t)crc));
}
