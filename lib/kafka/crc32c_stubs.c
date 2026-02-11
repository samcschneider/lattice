/*
 * CRC-32C (Castagnoli) via SSE4.2 hardware intrinsics.
 *
 * Kafka RecordBatch uses CRC-32C (polynomial 0x1EDC6F41), NOT zlib's CRC-32.
 * All x86-64 CPUs since Nehalem (2008) support SSE4.2 _mm_crc32_* intrinsics.
 *
 * Software fallback included for non-x86 architectures.
 */

#include <caml/mlvalues.h>
#include <caml/memory.h>
#include <caml/alloc.h>
#include <caml/fail.h>
#include <stdint.h>
#include <string.h>

#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#define USE_SSE42 1
#include <nmmintrin.h>  /* SSE4.2: _mm_crc32_u8, _mm_crc32_u32, _mm_crc32_u64 */
#endif

static uint32_t crc32c_sw(uint32_t crc, const uint8_t *buf, size_t len)
{
  /* CRC-32C lookup table (Castagnoli polynomial 0x82F63B78, bit-reversed) */
  static const uint32_t table[256] = {
    0x00000000, 0xF26B8303, 0xE13B70F7, 0x1350F3F4,
    0xC79A971F, 0x35F1141C, 0x26A1E7E8, 0xD4CA64EB,
    0x8AD958CF, 0x78B2DBCC, 0x6BE22838, 0x9989AB3B,
    0x4D43CFD0, 0xBF284CD3, 0xAC78BF27, 0x5E133C24,
    0x105EC76F, 0xE235446C, 0xF165B798, 0x030E349B,
    0xD7C45070, 0x25AFD373, 0x36FF2087, 0xC494A384,
    0x9A879FA0, 0x68EC1CA3, 0x7BBCEF57, 0x89D76C54,
    0x5D1D08BF, 0xAF768BBC, 0xBC267848, 0x4E4DFB4B,
    0x20BD8EDE, 0xD2D60DDD, 0xC186FE29, 0x33ED7D2A,
    0xE72719C1, 0x154C9AC2, 0x061C6936, 0xF477EA35,
    0xAA64D611, 0x580F5512, 0x4B5FA6E6, 0xB93425E5,
    0x6DFE410E, 0x9F95C20D, 0x8CC531F9, 0x7EAEB2FA,
    0x30E349B1, 0xC288CAB2, 0xD1D83946, 0x23B3BA45,
    0xF779DEAE, 0x05125DAD, 0x1642AE59, 0xE4292D5A,
    0xBA3A117E, 0x4851927D, 0x5B016189, 0xA96AE28A,
    0x7DA08661, 0x8FCB0562, 0x9C9BF696, 0x6EF07595,
    0x417B1DBC, 0xB3109EBF, 0xA0406D4B, 0x522BEE48,
    0x86E18AA3, 0x748A09A0, 0x67DAFA54, 0x95B17957,
    0xCBA24573, 0x39C9C670, 0x2A993584, 0xD8F2B687,
    0x0C38D26C, 0xFE53516F, 0xED03A29B, 0x1F682198,
    0x5125DAD3, 0xA34E59D0, 0xB01EAA24, 0x42752927,
    0x96BF4DCC, 0x64D4CECF, 0x77843D3B, 0x85EFBE38,
    0xDBFC821C, 0x2997011F, 0x3AC7F2EB, 0xC8AC71E8,
    0x1C661503, 0xEE0D9600, 0xFD5D65F4, 0x0F36E6F7,
    0x61C69362, 0x93AD1061, 0x80FDE395, 0x72966096,
    0xA65C047D, 0x5437877E, 0x4767748A, 0xB50CF789,
    0xEB1FCBAD, 0x197448AE, 0x0A24BB5A, 0xF84F3859,
    0x2C855CB2, 0xDEEEDFB1, 0xCDBE2C45, 0x3FD5AF46,
    0x7198540D, 0x83F3D70E, 0x90A324FA, 0x62C8A7F9,
    0xB602C312, 0x44694011, 0x5739B3E5, 0xA55230E6,
    0xFB410CC2, 0x092A8FC1, 0x1A7A7C35, 0xE811FF36,
    0x3CDB9BDD, 0xCEB018DE, 0xDDE0EB2A, 0x2F8B6829,
    0x82F63B78, 0x70DB887B, 0x638B7B8F, 0x91E0F88C,
    0x45209C67, 0xB74B1F64, 0xA41BEC90, 0x56706F93,
    0x086353B7, 0xFA08D0B4, 0xE9582340, 0x1B33A043,
    0xCFF9C4A8, 0x3D9247AB, 0x2EC2B45F, 0xDCA9375C,
    0x92E4CC17, 0x608F4F14, 0x73DFBCE0, 0x81B43FE3,
    0x557E5B08, 0xA715D80B, 0xB4452BFF, 0x4622A8FC,
    0x1831D4D8, 0xEA5A57DB, 0xF90AA42F, 0x0B61272C,
    0xDFAB43C7, 0x2DC0C0C4, 0x3E903330, 0xCCFBB033,
    0xA20B8578, 0x5060067B, 0x4330F58F, 0xB15B768C,
    0x65911267, 0x97FA9164, 0x84AA6290, 0x76C1E193,
    0x28D2DDB7, 0xDAB95EB4, 0xC9E9AD40, 0x3B822E43,
    0xEF484AA8, 0x1D23C9AB, 0x0E733A5F, 0xFC18B95C,
    0xB2554217, 0x403EC114, 0x536E32E0, 0xA105B1E3,
    0x75CFD508, 0x87A4560B, 0x94F4A5FF, 0x66912BFC,
    0x388236D8, 0xCAE9B5DB, 0xD9B9462F, 0x2BD2C52C,
    0xFF18A1C7, 0x0D7322C4, 0x1E23D130, 0xEC485233,
    0xC3C33AA2, 0x31A8B9A1, 0x22F84A55, 0xD093C956,
    0x0459ADBD, 0xF6322EBE, 0xE562DD4A, 0x17095E49,
    0x491A626D, 0xBB71E16E, 0xA821129A, 0x5A4A9199,
    0x8E80F572, 0x7CEB7671, 0x6FBB8585, 0x9DD00686,
    0xD39DFDCD, 0x21F67ECE, 0x32A68D3A, 0xC0CD0E39,
    0x14076AD2, 0xE66CE9D1, 0xF53C1A25, 0x07579926,
    0x5944A502, 0xAB2F2601, 0xB87FD5F5, 0x4A1456F6,
    0x9EDE321D, 0x6CB5B11E, 0x7FE542EA, 0x8D8EC1E9,
    0xE37E5448, 0x1115D74B, 0x024524BF, 0xF02EA7BC,
    0x24E4C357, 0xD68F4054, 0xC5DFB3A0, 0x37B430A3,
    0x69A70C87, 0x9BCC8F84, 0x889C7C70, 0x7AF7FF73,
    0xAE3D9B98, 0x5C56189B, 0x4F06EB6F, 0xBD6D686C,
    0xF3209327, 0x014B1024, 0x121BE3D0, 0xE07060D3,
    0x34BA0438, 0xC6D1873B, 0xD58174CF, 0x27EAF7CC,
    0x79F9CBE8, 0x8B9248EB, 0x98C2BB1F, 0x6AA9381C,
    0xBE635CF7, 0x4C08DFF4, 0x5F582C00, 0xAD33AF03,
  };

  crc = crc ^ 0xFFFFFFFF;
  while (len--)
    crc = table[(crc ^ *buf++) & 0xFF] ^ (crc >> 8);
  return crc ^ 0xFFFFFFFF;
}

#ifdef USE_SSE42
static uint32_t crc32c_hw(uint32_t crc, const uint8_t *buf, size_t len)
{
  crc = ~crc;

#if defined(__x86_64__) || defined(_M_X64)
  /* Process 8 bytes at a time on 64-bit */
  while (len >= 8) {
    uint64_t val;
    memcpy(&val, buf, 8);
    crc = (uint32_t)_mm_crc32_u64((uint64_t)crc, val);
    buf += 8;
    len -= 8;
  }
#endif

  /* Process 4 bytes at a time */
  while (len >= 4) {
    uint32_t val;
    memcpy(&val, buf, 4);
    crc = _mm_crc32_u32(crc, val);
    buf += 4;
    len -= 4;
  }

  /* Process remaining bytes */
  while (len > 0) {
    crc = _mm_crc32_u8(crc, *buf);
    buf++;
    len--;
  }

  return ~crc;
}
#endif

static uint32_t compute_crc32c(uint32_t crc, const uint8_t *buf, size_t len)
{
#ifdef USE_SSE42
  return crc32c_hw(crc, buf, len);
#else
  return crc32c_sw(crc, buf, len);
#endif
}

/* CRC-32C of an entire string */
CAMLprim value kafka_crc32c(value v_data)
{
  const uint8_t *buf = (const uint8_t *)String_val(v_data);
  mlsize_t len = caml_string_length(v_data);
  uint32_t crc = compute_crc32c(0, buf, len);
  return caml_copy_int32((int32_t)crc);
}

/* CRC-32C of a byte range (avoids sub-string allocation) */
CAMLprim value kafka_crc32c_bytes(value v_buf, value v_off, value v_len)
{
  CAMLparam3(v_buf, v_off, v_len);
  intnat off = Long_val(v_off);
  intnat len = Long_val(v_len);
  mlsize_t buf_len = caml_string_length(v_buf);
  if (off < 0 || len < 0 || (mlsize_t)(off + len) > buf_len)
    caml_invalid_argument("kafka_crc32c_bytes: out of bounds");
  const uint8_t *buf = (const uint8_t *)Bytes_val(v_buf) + off;
  uint32_t crc = compute_crc32c(0, buf, (size_t)len);
  CAMLreturn(caml_copy_int32((int32_t)crc));
}
