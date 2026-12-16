#ifndef UMX_POLL_POLL_H
#define UMX_POLL_POLL_H

#include <umx/umx.h>

#ifdef __cplusplus
extern "C" {
#endif

#ifndef UMX_POLL_EVENT_STORAGE_BYTES
#if UINTPTR_MAX <= 0xFFFFFFFFu
#define UMX_POLL_EVENT_STORAGE_BYTES 64u
#else
#define UMX_POLL_EVENT_STORAGE_BYTES 128u
#endif
#endif

typedef struct umx_poll_item {
  const umx_sub_t *sub;
  bool             ready;
  umx_waker_reg_t  _reg;
} umx_poll_item_t;

#define UMX_POLL_ITEM(sub_ptr) { (sub_ptr), false, UMX_WAKER_REG_INIT }

typedef struct umx_waitset {
  size_t  cursor;
  uint8_t initialized;
  UMX_ALIGNAS(umx_max_align_t) uint8_t _ev[UMX_POLL_EVENT_STORAGE_BYTES];
} umx_waitset_t;

#define UMX_WAITSET_INIT { 0u, 0u, { 0u } }

umx_err_t umx_waitset_init(umx_waitset_t *ws);
umx_err_t umx_waitset_destroy(umx_waitset_t *ws);
umx_err_t umx_wait_any(umx_waitset_t *ws, umx_poll_item_t *items,
                       size_t count, int32_t timeout_ms, size_t *out_ready);

#ifdef __cplusplus
}
#endif

#endif
