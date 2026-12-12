/**
 * @file umx_c.h
 * Stable pure C11 ABI for UMX (Node, Fixed Pub/Sub, Variable-Length / Zero-Copy
 * Bytes Pub/Sub with Shrink-on-Send, and Type-Erased Raw Pub/Sub).
 *
 * All opaque handles are allocated via umx::pal::New/Delete so custom RTOS
 * allocators installed via umx::pal::SetAllocator are respected transparently.
 */

#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <umx/types.h>
#include <umx/waker.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct umx_node_s umx_node_t;
typedef struct umx_pub_s umx_pub_t;
typedef struct umx_sub_s umx_sub_t;
typedef struct umx_bytes_pub_s umx_bytes_pub_t;
typedef struct umx_bytes_sub_s umx_bytes_sub_t;
typedef struct umx_raw_pub_s umx_raw_pub_t;
typedef struct umx_raw_sub_s umx_raw_sub_t;
typedef struct umx_bytes_loan_s umx_bytes_loan_t;
typedef struct umx_sample_view_s umx_sample_view_t;
typedef struct umx_waker_handle_s umx_waker_handle_t;

typedef struct {
  const char *domain; /* NULL => "default" */
  uint32_t source_id; /* Default publisher source_id */
  umx_dispatcher_mode_t dispatcher_mode;
  umx_dispatcher_options_t dispatcher;
  uint32_t event_ring_capacity; /* 0 => default (32 MCU / 256 desktop) */
} umx_node_options_t;

typedef struct {
  uint32_t type_hash;
  uint32_t payload_size;
  uint32_t payload_align; /* 0 => default 8 */
  uint32_t queue_depth;   /* 0 => default 8 */
  umx_topic_mode_t mode;
  umx_history_t history;
  umx_scope_t scope;
  bool enable_meta;
} umx_topic_config_t;

typedef struct {
  uint32_t type_hash;
  size_t arena_bytes;        /* 0 => default 65536 */
  uint32_t payload_align;    /* 0 => default 64 */
  uint32_t max_payload_size; /* 0 => up to arena capacity */
  umx_topic_mode_t mode;
  umx_history_t history;
  umx_scope_t scope;
  bool enable_meta;
} umx_bytes_config_t;

typedef struct {
  umx_overflow_mode_t overflow;
  umx_history_t history;
  uint32_t group_id; /* 0 => independent subscriber; != 0 => competing group */
} umx_sub_options_t;

typedef struct {
  uint64_t published_ns;
  uint64_t stamp_ns;
  uint32_t source_id;
  uint32_t payload_len;
  uint16_t flags;
} umx_sample_meta_t;

typedef struct {
  char topic[UMX_MAX_TOPIC_LENGTH + 1];
  umx_payload_kind_t payload_kind;
  umx_topic_mode_t mode;
  umx_history_t history;
  umx_scope_t scope;
  umx_encoding_t encoding;
  uint32_t type_hash;
  uint32_t payload_size;
  uint32_t queue_depth;
  uint32_t active_pubs;
  uint32_t active_subs;
  bool enable_meta;
} umx_topic_info_t;

typedef bool (*umx_topic_list_cb)(const umx_topic_info_t *info, void *ctx);

/// Compute deterministic FNV-1a type hash matching C++ `umx::TypeHash<T>()`
/// when `T::kTypeName` equals `type_name`.
uint32_t umx_type_hash(const char *type_name, uint32_t payload_size,
                       uint32_t payload_align, uint32_t schema_version);

/// Fill structs with sensible defaults (recommended before customizing fields).
void umx_dispatcher_options_default(umx_dispatcher_options_t *opts);
void umx_node_options_default(umx_node_options_t *opts);
void umx_topic_config_default(umx_topic_config_t *cfg);
void umx_bytes_config_default(umx_bytes_config_t *cfg);
void umx_sub_options_default(umx_sub_options_t *opts);

// ============================================================================
// Node Lifecycle, Discovery & Dispatcher Control
// ============================================================================

umx_node_t *umx_node_default(void);
umx_err umx_node_create(const umx_node_options_t *opts, umx_node_t **out_node);
void umx_node_destroy(umx_node_t *node);
const char *umx_node_domain(const umx_node_t *node);
umx_err umx_node_list_topics(const umx_node_t *node, const char *prefix,
                             umx_topic_list_cb cb, void *ctx);

umx_err umx_node_start_dispatcher(umx_node_t *node,
                                  const umx_dispatcher_options_t *opts);
void umx_node_stop_dispatcher(umx_node_t *node);
umx_err umx_node_drain_dispatcher(umx_node_t *node);
bool umx_node_dispatcher_running(const umx_node_t *node);
umx_err umx_node_dispatcher_stats(const umx_node_t *node,
                                  umx_notify_stats_t *out_stats);

// ============================================================================
// Fixed-Size Pub/Sub
// ============================================================================

umx_err umx_pub_create(umx_node_t *node, const char *topic,
                       const umx_topic_config_t *cfg, umx_pub_t **out_pub);
void umx_pub_destroy(umx_pub_t *pub);
umx_err umx_pub_publish(umx_pub_t *pub, const void *data, uint32_t len,
                        uint64_t stamp_ns, uint16_t flags);
uint32_t umx_pub_subscriber_count(const umx_pub_t *pub);

umx_err umx_sub_create(umx_node_t *node, const char *topic,
                       const umx_topic_config_t *cfg,
                       const umx_sub_options_t *opts, umx_sub_t **out_sub);
void umx_sub_destroy(umx_sub_t *sub);
bool umx_sub_has_data(const umx_sub_t *sub);
umx_err umx_sub_wait(const umx_sub_t *sub, int64_t timeout_ns);
umx_err umx_sub_try_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap,
                         umx_sample_meta_t *meta_out);
umx_err umx_sub_try_recv_latest(umx_sub_t *sub, void *dst, uint32_t dst_cap,
                                umx_sample_meta_t *meta_out);
umx_err umx_sub_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap,
                     int64_t timeout_ns, umx_sample_meta_t *meta_out);
uint64_t umx_sub_dropped_count(const umx_sub_t *sub);
bool umx_sub_has_backpressure(const umx_sub_t *sub);
void umx_sub_set_max_age_ns(umx_sub_t *sub, uint64_t max_age_ns);
uint64_t umx_sub_expired_count(const umx_sub_t *sub);

// ============================================================================
// Variable-Length / Zero-Copy Bytes Pub/Sub
// ============================================================================

umx_err umx_bytes_pub_create(umx_node_t *node, const char *topic,
                             const umx_bytes_config_t *cfg,
                             umx_bytes_pub_t **out_pub);
void umx_bytes_pub_destroy(umx_bytes_pub_t *pub);
umx_err umx_bytes_pub_publish(umx_bytes_pub_t *pub, const void *data,
                              uint32_t len, uint64_t stamp_ns, uint16_t flags);
umx_err umx_bytes_pub_loan(umx_bytes_pub_t *pub, uint32_t size,
                           umx_bytes_loan_t **out_loan);
void *umx_bytes_loan_data(umx_bytes_loan_t *loan);
uint32_t umx_bytes_loan_capacity(const umx_bytes_loan_t *loan);
umx_err umx_bytes_loan_send(umx_bytes_loan_t *loan, uint32_t actual_len,
                            uint64_t stamp_ns, uint16_t flags);
void umx_bytes_loan_discard(umx_bytes_loan_t *loan);

umx_err umx_bytes_sub_create(umx_node_t *node, const char *topic,
                             const umx_bytes_config_t *cfg,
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
uint64_t umx_bytes_sub_dropped_count(const umx_bytes_sub_t *sub);
bool umx_bytes_sub_has_backpressure(const umx_bytes_sub_t *sub);
void umx_bytes_sub_set_max_age_ns(umx_bytes_sub_t *sub, uint64_t max_age_ns);
uint64_t umx_bytes_sub_expired_count(const umx_bytes_sub_t *sub);

// ============================================================================
// Type-Erased Raw Subscriber (Auto-Detects Fixed vs Bytes)
// ============================================================================

umx_err umx_raw_sub_open(umx_node_t *node, const char *topic,
                         const umx_sub_options_t *opts,
                         umx_raw_sub_t **out_sub);
void umx_raw_sub_destroy(umx_raw_sub_t *sub);
void umx_raw_sub_info(const umx_raw_sub_t *sub, umx_topic_info_t *info_out);
bool umx_raw_sub_has_data(const umx_raw_sub_t *sub);
umx_err umx_raw_sub_wait(const umx_raw_sub_t *sub, int64_t timeout_ns);
umx_err umx_raw_sub_try_recv(umx_raw_sub_t *sub, void *dst, uint32_t dst_cap,
                             umx_sample_meta_t *meta_out);
umx_err umx_raw_sub_try_recv_latest(umx_raw_sub_t *sub, void *dst,
                                    uint32_t dst_cap,
                                    umx_sample_meta_t *meta_out);
umx_err umx_raw_sub_recv(umx_raw_sub_t *sub, void *dst, uint32_t dst_cap,
                         int64_t timeout_ns, umx_sample_meta_t *meta_out);
void umx_raw_sub_set_max_age_ns(umx_raw_sub_t *sub, uint64_t max_age_ns);
uint64_t umx_raw_sub_expired_count(const umx_raw_sub_t *sub);

// ============================================================================
// Subscriber Notification Waker Registration
// ============================================================================

umx_err umx_sub_attach_waker(umx_sub_t *sub, const umx_waker_t *waker,
                             umx_waker_handle_t **out_handle);
umx_err umx_bytes_sub_attach_waker(umx_bytes_sub_t *sub,
                                   const umx_waker_t *waker,
                                   umx_waker_handle_t **out_handle);
umx_err umx_raw_sub_attach_waker(umx_raw_sub_t *sub,
                                 const umx_waker_t *waker,
                                 umx_waker_handle_t **out_handle);
void umx_waker_detach(umx_waker_handle_t *handle);

#ifdef __cplusplus
}  // extern "C"
#endif
