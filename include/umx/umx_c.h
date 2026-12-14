/*
 * @file umx_c.h
 * Unified C11 ABI wrapper over UMX Topic / Bytes / Dispatcher APIs.
 *
 * Compatible with strict ISO C11 (-std=c11 -Wall -Wextra -Werror) and C++17.
 */

#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <umx/topic_macros.h>
#include <umx/types.h>
#include <umx/waker.h>

#ifdef __cplusplus
extern "C" {
#endif

// ============================================================================
// Deterministic Cross-ABI Schema Hash
// ============================================================================

uint32_t umx_type_hash(const char *type_name, uint32_t size, uint32_t align,
                       uint32_t schema_version);

// ============================================================================
// Opaque Runtime Handles
// ============================================================================

typedef struct umx_topic_pub_s umx_topic_pub_t;
typedef struct umx_topic_sub_s umx_topic_sub_t;
typedef struct umx_bytes_pub_s umx_bytes_pub_t;
typedef struct umx_bytes_loan_s umx_bytes_loan_t;
typedef struct umx_bytes_sub_s umx_bytes_sub_t;
typedef struct umx_sample_view_s umx_sample_view_t;
typedef struct umx_waker_handle_s umx_waker_handle_t;

// ============================================================================
// C11 Configuration & Metadata Constructors
// ============================================================================

typedef struct {
  bool backpressure;
  umx_history_t history;
} umx_sub_options_t;

typedef struct {
  uint32_t payload_len;
} umx_sample_meta_t;

void umx_dispatcher_options_default(umx_dispatcher_options_t *opts);
void umx_sub_options_default(umx_sub_options_t *opts);

/// Construct a runtime (non-static) fixed-size topic descriptor.
static inline umx_topic_meta_t umx_topic_meta(const char *name,
                                              uint32_t payload_size,
                                              uint16_t payload_align,
                                              uint32_t depth, uint32_t flags,
                                              uint32_t type_hash) {
  umx_topic_meta_t m;
  m.name = name;
  m.type_hash = type_hash;
  m.payload_size = payload_size;
  m.depth = depth;
  m.payload_align = payload_align;
  m.payload_kind = (uint8_t)UMX_PAYLOAD_FIXED;
  m.flags = (uint8_t)(flags > 0x7Fu ? 0x7Fu : flags);
  m.init_fn = NULL;
  return m;
}

/// Construct a runtime (non-static) variable-length bytes topic descriptor.
static inline umx_topic_meta_t umx_bytes_meta(const char *name,
                                              size_t arena_bytes,
                                              uint32_t flags,
                                              uint16_t payload_align,
                                              uint32_t type_hash) {
  umx_topic_meta_t m;
  m.name = name;
  m.type_hash = type_hash;
  m.payload_size = 0u;
  m.depth = (arena_bytes > (size_t)UINT32_MAX) ? UINT32_MAX
                                               : (uint32_t)arena_bytes;
  m.payload_align = payload_align;
  m.payload_kind = (uint8_t)UMX_PAYLOAD_BYTES;
  m.flags = (uint8_t)(flags > 0x7Fu ? 0x7Fu : flags);
  m.init_fn = NULL;
  return m;
}

// ============================================================================
// Process-Wide Shutdown & Dispatcher Control
// ============================================================================

void umx_shutdown(void);

umx_err umx_dispatcher_start(const umx_dispatcher_options_t *opts);
void umx_dispatcher_stop(void);
bool umx_dispatcher_running(void);
umx_err umx_dispatcher_stats(umx_notify_stats_t *out_stats);

// ============================================================================
// Unified Fixed-Size Topic API (Accepts both UMX_ID(...) & umx_topic_meta(...))
// ============================================================================

umx_err umx_topic_get(const umx_topic_meta_t *meta, void *out_buf,
                      size_t buf_size);

umx_err umx_topic_pub_create(const umx_topic_meta_t *meta,
                             umx_topic_pub_t **out_pub);
umx_err umx_topic_pub_publish(umx_topic_pub_t *pub, const void *data,
                              uint32_t len);
void umx_topic_pub_destroy(umx_topic_pub_t *pub);

umx_err umx_topic_sub_create(const umx_topic_meta_t *meta,
                             const umx_sub_options_t *opts,
                             umx_topic_sub_t **out_sub);
umx_err umx_topic_sub_try_recv(umx_topic_sub_t *sub, void *dst, uint32_t dst_cap,
                               umx_sample_meta_t *meta_out);
umx_err umx_topic_sub_try_recv_latest(umx_topic_sub_t *sub, void *dst,
                                      uint32_t dst_cap,
                                      umx_sample_meta_t *meta_out);
umx_err umx_topic_sub_recv(umx_topic_sub_t *sub, void *dst, uint32_t dst_cap,
                           int64_t timeout_ns, umx_sample_meta_t *meta_out);
umx_err umx_topic_sub_wait(const umx_topic_sub_t *sub, int64_t timeout_ns);
bool umx_topic_sub_has_data(const umx_topic_sub_t *sub);
uint32_t umx_topic_sub_dropped_count(const umx_topic_sub_t *sub);
umx_err umx_topic_sub_attach_waker(umx_topic_sub_t *sub,
                                   const umx_waker_t *waker,
                                   umx_waker_handle_t **out_handle);
void umx_topic_sub_destroy(umx_topic_sub_t *sub);

// ============================================================================
// Variable-Length Zero-Copy Bytes Topic API (Accepts UMX_ID & umx_bytes_meta)
// ============================================================================

umx_err umx_bytes_pub_create(const umx_topic_meta_t *meta,
                             umx_bytes_pub_t **out_pub);
void umx_bytes_pub_destroy(umx_bytes_pub_t *pub);
umx_err umx_bytes_pub_publish(umx_bytes_pub_t *pub, const void *data,
                              uint32_t len);
umx_err umx_bytes_pub_loan(umx_bytes_pub_t *pub, uint32_t size,
                           umx_bytes_loan_t **out_loan);
void *umx_bytes_loan_data(umx_bytes_loan_t *loan);
uint32_t umx_bytes_loan_capacity(const umx_bytes_loan_t *loan);
umx_err umx_bytes_loan_send(umx_bytes_loan_t *loan, uint32_t actual_len);
void umx_bytes_loan_discard(umx_bytes_loan_t *loan);

umx_err umx_bytes_sub_create(const umx_topic_meta_t *meta,
                             const umx_sub_options_t *opts,
                             umx_bytes_sub_t **out_sub);
void umx_bytes_sub_destroy(umx_bytes_sub_t *sub);
bool umx_bytes_sub_has_data(const umx_bytes_sub_t *sub);
umx_err umx_bytes_sub_wait(const umx_bytes_sub_t *sub, int64_t timeout_ns);
umx_err umx_bytes_sub_try_recv(umx_bytes_sub_t *sub,
                               umx_sample_view_t **out_view);
umx_err umx_bytes_sub_try_recv_latest(umx_bytes_sub_t *sub,
                                      umx_sample_view_t **out_view);
umx_err umx_bytes_sub_recv(umx_bytes_sub_t *sub, int64_t timeout_ns,
                           umx_sample_view_t **out_view);

const void *umx_sample_view_data(const umx_sample_view_t *view);
uint32_t umx_sample_view_size(const umx_sample_view_t *view);
void umx_sample_view_meta(const umx_sample_view_t *view,
                          umx_sample_meta_t *meta_out);
void umx_sample_view_release(umx_sample_view_t *view);
uint32_t umx_bytes_sub_dropped_count(const umx_bytes_sub_t *sub);
umx_err umx_bytes_sub_attach_waker(umx_bytes_sub_t *sub,
                                   const umx_waker_t *waker,
                                   umx_waker_handle_t **out_handle);

void umx_waker_detach(umx_waker_handle_t *handle);

#ifdef __cplusplus
}  // extern "C"
#endif
