#include "umx_os_posix.h"
#include "umx_internal.h"
#include <string.h>

#if UINTPTR_MAX <= 0xFFFFFFFFu
_Static_assert(sizeof(umx_topic_t) == 32u, "Cortex-M3 umx_topic_t must be 32 B");
_Static_assert(sizeof(umx_state_pp_ram_t) == 8u, "Cortex-M3 umx_state_pp_ram_t must be 8 B");
_Static_assert(sizeof(umx_state_obj_ram_t) == 20u, "Cortex-M3 umx_state_obj_ram_t must be 20 B");
_Static_assert(sizeof(umx_queue_ram_t) == 24u, "Cortex-M3 umx_queue_ram_t must be 24 B");
_Static_assert(sizeof(umx_queue_ovw_ram_t) == 28u, "Cortex-M3 umx_queue_ovw_ram_t must be 28 B");
_Static_assert(sizeof(umx_sub_t) == 24u, "Cortex-M3 umx_sub_t must be 24 B");
_Static_assert(sizeof(umx_loan_t) == 16u, "Cortex-M3 umx_loan_t must be 16 B");
_Static_assert(sizeof(umx_view_t) == 16u, "Cortex-M3 umx_view_t must be 16 B");
_Static_assert(sizeof(umx_waker_reg_t) == 24u, "Cortex-M3 umx_waker_reg_t must be 24 B");
#endif

const umx_topic_t *umx_topic_init_internal(
    umx_topic_t *desc, void *ram, uint8_t *buf, size_t buf_bytes,
    uint32_t elem_size, uint16_t elem_align, size_t depth, uint16_t mode) {
  if (desc == NULL || ram == NULL || buf == NULL) return NULL;
  if (buf_bytes < 4u || buf_bytes > (size_t)(UINTPTR_MAX / 4u)) return NULL;
  if (elem_align == 0u || (elem_align & (elem_align - 1u)) != 0u) return NULL;

  uint16_t payload_off = (elem_align >= 4u) ? elem_align : 4u;
  uint16_t saved_align = elem_align, flags = 0u;
  umx_pos_t cap_bytes = 0u, pos_mod = 0u;

  if (elem_size > 0u && depth == 1u) {
    if (mode != (uint16_t)UMX_OVERWRITE) return NULL;
    umx_pos_t stride = umx_align_up_pos(elem_size, payload_off);
    if ((size_t)stride * 2u != buf_bytes) return NULL;
    memset(ram, 0, sizeof(umx_state_pp_ram_t));
    memset(buf, 0, buf_bytes);
    flags = UMX_FLAG_STATE_PP;
    cap_bytes = stride;
  } else {
    uint16_t mflag = 0u;
    size_t ram_sz = 0u;
    if (mode == (uint16_t)UMX_OVERWRITE) {
      mflag = UMX_FLAG_QUEUE_OVERWRITE;
      ram_sz = sizeof(umx_queue_ovw_ram_t);
    } else if (mode == (uint16_t)UMX_LOSSLESS) {
      mflag = UMX_FLAG_QUEUE_LOSSLESS;
      ram_sz = sizeof(umx_queue_ram_t);
    } else if (mode == (uint16_t)UMX_COMPETING) {
      mflag = UMX_FLAG_QUEUE_COMPETING;
      ram_sz = sizeof(umx_queue_ram_t);
    } else {
      return NULL;
    }
    if (elem_size > 0u && depth > 1u) {
      umx_pos_t stride = umx_align_up_pos((umx_pos_t)payload_off + elem_size, payload_off);
      if ((size_t)stride * depth != buf_bytes) return NULL;
      flags = mflag;
    } else if (elem_size == 0u && depth == 0u) {
      if (buf_bytes < 8u || (buf_bytes & 3u) != 0u) return NULL;
      saved_align = 4u;
      payload_off = 4u;
      flags = (uint16_t)(mflag | UMX_FLAG_BYTES);
    } else {
      return NULL;
    }
    memset(ram, 0, ram_sz);
    memset(buf, 0, buf_bytes);
    cap_bytes = (umx_pos_t)buf_bytes;
    pos_mod = (umx_pos_t)((UINTPTR_MAX / cap_bytes) * cap_bytes);
  }

  desc->ram = ram;
  desc->buf = buf;
  desc->cap_bytes = cap_bytes;
  desc->pos_mod = pos_mod;
  desc->elem_size = elem_size;
  desc->elem_align = saved_align;
  desc->payload_offset = payload_off;
  desc->flags = flags;
  desc->reserved = 0u;
  desc->dtor = NULL;
  return desc;
}

umx_err_t umx_open_pub(const umx_topic_t *topic, umx_pub_t *out_pub) {
  if (topic == NULL || out_pub == NULL || topic->ram == NULL) return UMX_ERR_INVALID;
  out_pub->topic = topic;
  return UMX_OK;
}

umx_err_t umx_close_pub(umx_pub_t *pub) {
  if (pub != NULL) pub->topic = NULL;
  return UMX_OK;
}

umx_err_t umx_open_sub(const umx_topic_t *topic, umx_start_t start, umx_sub_t *out_sub) {
  if (topic == NULL || out_sub == NULL || topic->ram == NULL) return UMX_ERR_INVALID;
  if (start != UMX_START_OLDEST && start != UMX_START_TAIL) return UMX_ERR_INVALID;
  if (!umx_topic_is_state(topic)) return umx_queue_open_sub(topic, start, out_sub);
  out_sub->topic = topic;
  atomic_store_explicit(&out_sub->pin, 0u, memory_order_relaxed);
  atomic_store_explicit(&out_sub->dropped_bytes, 0u, memory_order_relaxed);
  out_sub->prev = NULL;
  out_sub->next = NULL;
  umx_pos_t init_pos = (start == UMX_START_TAIL) ? (umx_pos_t)umx_state_current_gen(topic) : 0u;
  atomic_store_explicit(&out_sub->cons_pos, init_pos, memory_order_relaxed);
  return UMX_OK;
}

umx_err_t umx_close_sub(umx_sub_t *sub) {
  if (sub == NULL || sub->topic == NULL) return UMX_OK;
  if (!umx_topic_is_state(sub->topic)) return umx_queue_close_sub(sub);
  sub->prev = NULL;
  sub->next = NULL;
  sub->topic = NULL;
  return UMX_OK;
}

umx_err_t umx_publish(umx_pub_t *pub, const void *data, uint32_t len) {
  if (pub == NULL || pub->topic == NULL) return UMX_ERR_INVALID;
  const umx_topic_t *t = pub->topic;
  if ((t->flags & UMX_FLAG_NON_POD) != 0u) return UMX_ERR_INVALID;
  if (data == NULL && !((t->flags & UMX_FLAG_BYTES) != 0u && len == 0u)) return UMX_ERR_INVALID;
  if (umx_topic_is_state(t)) return umx_state_publish(t, data, len, NULL, NULL);
  return umx_queue_publish(t, data, len, NULL, NULL);
}

umx_err_t umx_try_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len) {
  if (sub == NULL || sub->topic == NULL || dst == NULL) return UMX_ERR_INVALID;
  const umx_topic_t *t = sub->topic;
  if ((t->flags & UMX_FLAG_NON_POD) != 0u) return UMX_ERR_INVALID;
  if (umx_topic_is_state(t)) return umx_state_read(t, sub, dst, dst_cap, out_len, NULL);
  return umx_queue_try_recv(sub, dst, dst_cap, out_len, NULL, NULL);
}

static int32_t rem_timeout_ms(const struct timespec *start_ts, int32_t total_ms) {
  if (total_ms <= 0) return total_ms;
  struct timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  int64_t elapsed_ns = (int64_t)(now.tv_sec - start_ts->tv_sec) * 1000000000LL +
                       (int64_t)(now.tv_nsec - start_ts->tv_nsec);
  int64_t elapsed_ms = (elapsed_ns > 0) ? (elapsed_ns / 1000000LL) : 0LL;
  if (elapsed_ms >= (int64_t)total_ms) return -999;
  int64_t rem = (int64_t)total_ms - elapsed_ms;
  return (rem > 0) ? (int32_t)rem : 1;
}

umx_err_t umx_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len, int32_t timeout_ms) {
  if (sub == NULL || sub->topic == NULL || dst == NULL || timeout_ms < -1) return UMX_ERR_INVALID;
  umx_err_t rc = umx_try_recv(sub, dst, dst_cap, out_len);
  if (rc != UMX_ERR_EMPTY || timeout_ms == 0) return rc;
  struct timespec start_ts;
  if (timeout_ms > 0) clock_gettime(CLOCK_MONOTONIC, &start_ts);
  while (rc == UMX_ERR_EMPTY) {
    int32_t wms = (timeout_ms > 0) ? rem_timeout_ms(&start_ts, timeout_ms) : timeout_ms;
    if (timeout_ms > 0 && wms == -999) return UMX_ERR_TIMEOUT;
    umx_err_t wrc = umx_wait_internal(sub, wms, false);
    if (wrc != UMX_OK) return wrc;
    rc = umx_try_recv(sub, dst, dst_cap, out_len);
  }
  if (rc != UMX_OK && (sub->topic->flags & UMX_FLAG_QUEUE_COMPETING) != 0u) {
    umx_notify_competing_after_recv(sub->topic);
  }
  return rc;
}

umx_err_t umx_state_get(const umx_topic_t *topic, void *dst, uint32_t dst_cap) {
  if (topic == NULL || dst == NULL || topic->ram == NULL) return UMX_ERR_INVALID;
  if (!umx_topic_is_state(topic) || (topic->flags & UMX_FLAG_NON_POD) != 0u) return UMX_ERR_INVALID;
  return umx_state_read(topic, NULL, dst, dst_cap, NULL, NULL);
}

umx_err_t umx_loan(umx_pub_t *pub, uint32_t max_len, umx_loan_t *out_loan) {
  if (pub == NULL || pub->topic == NULL || out_loan == NULL) return UMX_ERR_INVALID;
  if (umx_topic_is_state(pub->topic)) return UMX_ERR_INVALID;
  return umx_queue_loan(pub->topic, max_len, out_loan);
}

umx_err_t umx_loan_send(umx_loan_t *loan, uint32_t actual_len) { return umx_queue_loan_send(loan, actual_len); }
umx_err_t umx_loan_cancel(umx_loan_t *loan) { return umx_queue_loan_cancel(loan); }

umx_err_t umx_try_recv_view(umx_sub_t *sub, umx_view_t *out_view) {
  if (sub == NULL || sub->topic == NULL || out_view == NULL) return UMX_ERR_INVALID;
  if (umx_topic_is_state(sub->topic)) return UMX_ERR_INVALID;
  return umx_queue_try_recv(sub, NULL, 0u, NULL, NULL, out_view);
}

umx_err_t umx_view_release(umx_view_t *view) { return umx_queue_view_release(view); }

uint32_t umx_sub_dropped_bytes(const umx_sub_t *sub) {
  if (sub == NULL) return 0u;
  return atomic_load_explicit(&sub->dropped_bytes, memory_order_relaxed);
}

umx_err_t umx_publish_ctor_internal(umx_pub_t *pub, umx_ctor_fn_t ctor, void *arg) {
  if (pub == NULL || pub->topic == NULL || ctor == NULL) return UMX_ERR_INVALID;
  const umx_topic_t *t = pub->topic;
  if ((t->flags & UMX_FLAG_BYTES) != 0u) return UMX_ERR_INVALID;
  if (umx_topic_is_state(t)) return umx_state_publish(t, NULL, t->elem_size, ctor, arg);
  return umx_queue_publish(t, NULL, t->elem_size, ctor, arg);
}

umx_err_t umx_try_recv_copy_internal(umx_sub_t *sub, void *dst, umx_copy_fn_t copy_fn) {
  if (sub == NULL || sub->topic == NULL || dst == NULL) return UMX_ERR_INVALID;
  const umx_topic_t *t = sub->topic;
  if ((t->flags & UMX_FLAG_BYTES) != 0u) return UMX_ERR_INVALID;
  if ((t->flags & UMX_FLAG_NON_POD) != 0u && copy_fn == NULL) return UMX_ERR_INVALID;
  if (umx_topic_is_state(t)) return umx_state_read(t, sub, dst, t->elem_size, NULL, copy_fn);
  return umx_queue_try_recv(sub, dst, t->elem_size, NULL, copy_fn, NULL);
}

umx_err_t umx_recv_copy_internal(umx_sub_t *sub, void *dst, umx_copy_fn_t copy_fn, int32_t timeout_ms) {
  if (sub == NULL || sub->topic == NULL || dst == NULL || timeout_ms < -1) return UMX_ERR_INVALID;
  umx_err_t rc = umx_try_recv_copy_internal(sub, dst, copy_fn);
  if (rc != UMX_ERR_EMPTY || timeout_ms == 0) return rc;
  struct timespec start_ts;
  if (timeout_ms > 0) clock_gettime(CLOCK_MONOTONIC, &start_ts);
  while (rc == UMX_ERR_EMPTY) {
    int32_t wms = (timeout_ms > 0) ? rem_timeout_ms(&start_ts, timeout_ms) : timeout_ms;
    if (timeout_ms > 0 && wms == -999) return UMX_ERR_TIMEOUT;
    umx_err_t wrc = umx_wait_internal(sub, wms, false);
    if (wrc != UMX_OK) return wrc;
    rc = umx_try_recv_copy_internal(sub, dst, copy_fn);
  }
  if (rc != UMX_OK && (sub->topic->flags & UMX_FLAG_QUEUE_COMPETING) != 0u) {
    umx_notify_competing_after_recv(sub->topic);
  }
  return rc;
}

umx_err_t umx_state_get_copy_internal(const umx_topic_t *topic, void *dst, umx_copy_fn_t copy_fn) {
  if (topic == NULL || dst == NULL || topic->ram == NULL || !umx_topic_is_state(topic)) return UMX_ERR_INVALID;
  if ((topic->flags & UMX_FLAG_NON_POD) != 0u && copy_fn == NULL) return UMX_ERR_INVALID;
  return umx_state_read(topic, NULL, dst, topic->elem_size, NULL, copy_fn);
}

void umx_topic_destroy_nonpod_internal(const umx_topic_t *topic) {
  if (topic == NULL || (topic->flags & UMX_FLAG_NON_POD) == 0u) return;
  if (umx_topic_is_state(topic)) umx_state_destroy_nonpod(topic);
  else umx_queue_destroy_nonpod(topic);
}
