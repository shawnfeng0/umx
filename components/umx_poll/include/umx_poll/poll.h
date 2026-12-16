#ifndef UMX_POLL_POLL_H
#define UMX_POLL_POLL_H

#include <umx/umx.h>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Compile-time storage capacity (bytes) embedded inside umx_waitset_t for
 * the internal wait event object. Must match between poll.c and all callers
 * (CMake propagates -DUMX_POLL_EVENT_STORAGE_BYTES as a PUBLIC definition).
 */
#ifndef UMX_POLL_EVENT_STORAGE_BYTES
#if UINTPTR_MAX <= 0xFFFFFFFFu
#define UMX_POLL_EVENT_STORAGE_BYTES 64u
#else
#define UMX_POLL_EVENT_STORAGE_BYTES 128u
#endif
#endif

/** Entry passed in the items array to umx_wait_any(). Set sub before calling; ready is output. */
typedef struct umx_poll_item {
  const umx_sub_t *sub;   /* Open subscriber handle to monitor (must not be NULL). */
  bool             ready; /* Set true by umx_wait_any() if sub currently has unread data. */
  umx_waker_reg_t  _reg;  /* Internal waker node attached transiently during blocking waits. */
} umx_poll_item_t;

/** Aggregate initializer for an umx_poll_item_t entry monitoring sub_ptr. */
#define UMX_POLL_ITEM(sub_ptr) { (sub_ptr), false, UMX_WAKER_REG_INIT }

/** Reusable multi-topic waitset with caller-owned storage (zero heap allocation). */
typedef struct umx_waitset {
  size_t  cursor;
  uint8_t initialized;
  UMX_ALIGNAS(umx_max_align_t) uint8_t _ev[UMX_POLL_EVENT_STORAGE_BYTES];
} umx_waitset_t;

/** Zero-initialized waitset state; safe to pass to umx_waitset_destroy() before init. */
#define UMX_WAITSET_INIT { 0u, 0u, { 0u } }

/** Initialize a reusable waitset (thread-context only). */
umx_err_t umx_waitset_init(umx_waitset_t *ws);

/** Destroy a waitset; idempotent on NULL, UMX_WAITSET_INIT, or already-destroyed waitsets. */
umx_err_t umx_waitset_destroy(umx_waitset_t *ws);

/**
 * Wait until one or more monitored subscribers have unread data or timeout_ms expires.
 * - ws may be NULL for a one-shot wait, or an initialized umx_waitset_t for round-robin cursor fairness.
 * - timeout_ms == UMX_NO_WAIT (0) performs a non-blocking scan without attaching wakers.
 * - On success returns UMX_OK, sets item.ready for every ready entry, and writes count to *out_ready (optional).
 * - Thread-context only; do not share one umx_waitset_t concurrently across threads.
 */
umx_err_t umx_wait_any(umx_waitset_t *ws, umx_poll_item_t *items,
                       size_t count, int32_t timeout_ms, size_t *out_ready);

#ifdef __cplusplus
}
#endif

#endif
