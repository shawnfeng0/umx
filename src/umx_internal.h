#ifndef UMX_INTERNAL_H
#define UMX_INTERNAL_H

#include <umx/umx.h>
#include <string.h>

#ifndef UMX_WAIT_STRIPES
#if UINTPTR_MAX <= 0xFFFFFFFFu
#define UMX_WAIT_STRIPES 1u
#else
#define UMX_WAIT_STRIPES 4u
#endif
#endif

#ifndef UMX_SUB_STRIPES
#if UINTPTR_MAX <= 0xFFFFFFFFu
#define UMX_SUB_STRIPES 1u
#else
#define UMX_SUB_STRIPES 4u
#endif
#endif

#define UMX_WAIT_ARMED_BIT ((uintptr_t)1u)
#define UMX_WAIT_PTR_MASK  (~UMX_WAIT_ARMED_BIT)

#define UMX_HDR_SHIFT      30u
#define UMX_HDR_TAG_MASK   (0x3u << UMX_HDR_SHIFT)
#define UMX_HDR_LEN_MASK   ((1u << UMX_HDR_SHIFT) - 1u)
#define UMX_HDR_FREE       0u
#define UMX_HDR_DATA       (1u << UMX_HDR_SHIFT)
#define UMX_HDR_SKIP       (2u << UMX_HDR_SHIFT)

#if defined(__SANITIZE_THREAD__)
#define UMX_TSAN_ENABLED 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define UMX_TSAN_ENABLED 1
#else
#define UMX_TSAN_ENABLED 0
#endif
#else
#define UMX_TSAN_ENABLED 0
#endif

static inline uint32_t umx_hdr_tag(uint32_t hdr) { return hdr & UMX_HDR_TAG_MASK; }
static inline uint32_t umx_hdr_val(uint32_t hdr) { return hdr & UMX_HDR_LEN_MASK; }
static inline uint32_t umx_hdr_make(uint32_t tag, uint32_t val) { return tag | (val & UMX_HDR_LEN_MASK); }

static inline umx_pos_t umx_align_up_pos(umx_pos_t n, umx_pos_t a) {
  return (n + (a - 1u)) & ~(a - 1u);
}

static inline umx_pos_t umx_frame_stride(const umx_topic_t *t, uint32_t len) {
  return umx_align_up_pos((umx_pos_t)t->payload_offset + (umx_pos_t)len, (umx_pos_t)t->payload_offset);
}

static inline umx_pos_t umx_pos_off(umx_pos_t p, umx_pos_t cap_bytes) {
  return p % cap_bytes;
}

static inline umx_pos_t umx_pos_add(umx_pos_t p, umx_pos_t n, umx_pos_t pos_mod) {
  umx_pos_t rem = pos_mod - p;
  return (n < rem) ? (p + n) : (n - rem);
}

static inline umx_pos_t umx_pos_dist(umx_pos_t head, umx_pos_t tail, umx_pos_t pos_mod) {
  return (head >= tail) ? (head - tail) : ((pos_mod - tail) + head);
}

static inline bool umx_pos_behind(umx_pos_t a, umx_pos_t b, umx_pos_t pos_mod) {
  return (a != b) && (umx_pos_dist(b, a, pos_mod) < (pos_mod >> 1u));
}

static inline bool umx_topic_is_state(const umx_topic_t *t) {
  return (t->flags & (UMX_FLAG_STATE_PP | UMX_FLAG_STATE_OBJ)) != 0u;
}

static inline bool umx_topic_is_queue(const umx_topic_t *t) {
  return (t->flags & (UMX_FLAG_QUEUE_OVERWRITE | UMX_FLAG_QUEUE_LOSSLESS | UMX_FLAG_QUEUE_COMPETING)) != 0u;
}

static inline void umx_seqlock_write_copy(void *aligned_dst, const void *src, size_t len) {
#if UMX_TSAN_ENABLED
  uint8_t *d = (uint8_t *)aligned_dst;
  const uint8_t *s = (const uint8_t *)src;
  size_t off = 0u;
  while (off + 4u <= len) {
    uint32_t w;
    memcpy(&w, s + off, 4u);
    atomic_store_explicit((_Atomic(uint32_t) *)(d + off), w, memory_order_relaxed);
    off += 4u;
  }
  if (off < len) {
    uint32_t w = 0u;
    memcpy(&w, s + off, len - off);
    atomic_store_explicit((_Atomic(uint32_t) *)(d + off), w, memory_order_relaxed);
  }
#else
  if (len > 0u) memcpy(aligned_dst, src, len);
#endif
}

static inline void umx_seqlock_read_copy(void *dst, const void *aligned_src, size_t len) {
#if UMX_TSAN_ENABLED
  uint8_t *d = (uint8_t *)dst;
  const uint8_t *s = (const uint8_t *)aligned_src;
  size_t off = 0u;
  while (off + 4u <= len) {
    uint32_t w = atomic_load_explicit((const _Atomic(uint32_t) *)(s + off), memory_order_relaxed);
    memcpy(d + off, &w, 4u);
    off += 4u;
  }
  if (off < len) {
    uint32_t w = atomic_load_explicit((const _Atomic(uint32_t) *)(s + off), memory_order_relaxed);
    memcpy(d + off, &w, len - off);
  }
#else
  if (len > 0u) memcpy(dst, aligned_src, len);
#endif
}

static inline void umx_seqlock_zero(void *aligned_dst, size_t len) {
#if UMX_TSAN_ENABLED
  uint8_t *d = (uint8_t *)aligned_dst;
  for (size_t off = 0u; off + 4u <= len; off += 4u) {
    atomic_store_explicit((_Atomic(uint32_t) *)(d + off), 0u, memory_order_relaxed);
  }
#else
  if (len > 0u) memset(aligned_dst, 0, len);
#endif
}

static inline uint32_t umx_seqlock_read_barrier_u32(const UMX_ATOMIC_U32 *seq) {
#if UMX_TSAN_ENABLED
  return atomic_load_explicit(seq, memory_order_seq_cst);
#else
  atomic_thread_fence(memory_order_acquire);
  return atomic_load_explicit(seq, memory_order_relaxed);
#endif
}

static inline umx_pos_t umx_seqlock_read_barrier_pos(const UMX_ATOMIC_POS *probe) {
#if UMX_TSAN_ENABLED
  return atomic_load_explicit(probe, memory_order_seq_cst);
#else
  atomic_thread_fence(memory_order_acquire);
  return atomic_load_explicit(probe, memory_order_relaxed);
#endif
}

static inline umx_pos_t umx_seq_cst_load_pos(const UMX_ATOMIC_POS *p) {
#if UMX_TSAN_ENABLED
  return atomic_load_explicit(p, memory_order_seq_cst);
#else
  return atomic_load_explicit(p, memory_order_seq_cst);
#endif
}

void      umx_sub_lock(const umx_topic_t *t);
void      umx_sub_unlock(const umx_topic_t *t);
void      umx_notify_topic(const umx_topic_t *t);
void      umx_notify_competing_after_recv(const umx_topic_t *t);
umx_err_t umx_detach_waker_internal(umx_waker_reg_t *reg, bool relay_if_competing);
umx_err_t umx_wait_internal(const umx_sub_t *sub, int32_t timeout_ms, bool relay_if_competing);

umx_err_t umx_state_publish(const umx_topic_t *t, const void *data, uint32_t len, umx_ctor_fn_t ctor, void *arg);
umx_err_t umx_state_read(const umx_topic_t *t, umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len, umx_copy_fn_t copy_fn);
bool      umx_state_has_data(const umx_sub_t *sub);
uint32_t  umx_state_current_gen(const umx_topic_t *t);
void      umx_state_destroy_nonpod(const umx_topic_t *t);

umx_err_t umx_queue_open_sub(const umx_topic_t *t, umx_start_t start, umx_sub_t *sub);
umx_err_t umx_queue_close_sub(umx_sub_t *sub);
umx_err_t umx_queue_publish(const umx_topic_t *t, const void *data, uint32_t len, umx_ctor_fn_t ctor, void *arg);
umx_err_t umx_queue_loan(const umx_topic_t *t, uint32_t max_len, umx_loan_t *out_loan);
umx_err_t umx_queue_loan_send(umx_loan_t *loan, uint32_t actual_len);
umx_err_t umx_queue_loan_cancel(umx_loan_t *loan);
umx_err_t umx_queue_try_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len, umx_copy_fn_t copy_fn, umx_view_t *out_view);
umx_err_t umx_queue_view_release(umx_view_t *view);
bool      umx_queue_has_data(const umx_sub_t *sub);
void      umx_queue_destroy_nonpod(const umx_topic_t *t);

#endif
