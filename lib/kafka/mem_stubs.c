#include <malloc.h>
#include <caml/mlvalues.h>

CAMLprim value lattice_malloc_trim(value unit) {
  (void)unit;
  malloc_trim(0);
  return Val_unit;
}
