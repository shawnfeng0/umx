#include "umx_internal.h"
#include <string.h>

static inline umx_queue_ram_t *q_ram(const umx_topic_t *t) { return (umx_queue_ram_t *)t->ram; }
static inline umx_queue_ovw_ram_t *q_ovw(const umx_topic_t *t) { return (umx_queue_ovw_ram_t *)t->ram; }

static inline uint32_t q_hdr_load(const umx_topic_t *t, umx_pos_t off) {
  return atomic_load_explicit((const UMX_ATOMIC_U32 *)(t->buf + off), memory_order_acquire);
}
static inline void q_hdr_store_rel(const umx_topic_t *t, umx_pos_t off, uint32_t v) {
  atomic_store_explicit((UMX_ATOMIC_U32 *)(t->buf + off), v, memory_order_release);
}
static inline void q_hdr_store_sc(const umx_topic_t *t, umx_pos_t off, uint32_t v) {
  atomic_store_explicit((UMX_ATOMIC_U32 *)(t->buf + off), v, memory_order_seq_cst);
}

static inline umx_pos_t q_hdr_step(const umx_topic_t *t, uint32_t hdr) {
  uint32_t tag = umx_hdr_tag(hdr);
  if (tag == UMX_HDR_FREE) return 0u;
  if (tag == UMX_HDR_SKIP) return (umx_pos_t)umx_hdr_val(hdr);
  uint32_t mlen = ((t->flags & UMX_FLAG_BYTES) != 0u) ? umx_hdr_val(hdr) : t->elem_size;
  if (mlen > (UMX_HDR_LEN_MASK - (uint32_t)t->payload_offset)) return 0u;
  return umx_frame_stride(t, mlen);
}

static void q_advance_g0_at_least(umx_queue_ram_t *q, umx_pos_t target, umx_pos_t mod) {
  umx_pos_t g = atomic_load_explicit(&q->g0, memory_order_acquire);
  while (umx_pos_behind(g, target, mod)) {
    if (atomic_compare_exchange_weak_explicit(&q->g0, &g, target, memory_order_acq_rel, memory_order_acquire)) break;
  }
}

static void q_zero_region(const umx_topic_t *t, umx_pos_t from_pos, umx_pos_t to_pos) {
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod;
  umx_pos_t dist = umx_pos_dist(to_pos, from_pos, mod);
  if (dist == 0u) return;
  if ((t->flags & UMX_FLAG_BYTES) != 0u) {
    umx_pos_t off_from = umx_pos_off(from_pos, cap), first = cap - off_from;
    if (first >= dist) {
      umx_seqlock_zero(t->buf + off_from, dist);
    } else {
      umx_seqlock_zero(t->buf + off_from, first);
      umx_seqlock_zero(t->buf, dist - first);
    }
  } else {
    umx_pos_t stride = umx_frame_stride(t, t->elem_size), cur = from_pos;
    while (umx_pos_behind(cur, to_pos, mod)) {
      q_hdr_store_rel(t, umx_pos_off(cur, cap), 0u);
      cur = umx_pos_add(cur, stride, mod);
    }
  }
}

static void q_drag_subs(umx_queue_ram_t *q, umx_pos_t rp, umx_pos_t cand, umx_pos_t mod, bool count_drop) {
  for (umx_sub_t *s = q->subs_head; s != NULL; s = s->next) {
    umx_pos_t gp = atomic_load_explicit(&s->cons_pos, memory_order_acquire);
    while (umx_pos_behind(gp, cand, mod)) {
      umx_pos_t eff_gp = umx_pos_behind(gp, rp, mod) ? rp : gp;
      if (!umx_pos_behind(eff_gp, cand, mod)) break;
      if (atomic_compare_exchange_weak_explicit(&s->cons_pos, &gp, cand, memory_order_acq_rel, memory_order_acquire)) {
        if (count_drop) {
          atomic_fetch_add_explicit(&s->dropped_bytes, (uint32_t)umx_pos_dist(cand, eff_gp, mod), memory_order_relaxed);
        }
        break;
      }
    }
  }
}

static umx_pos_t q_ovw_evict_locked(const umx_topic_t *t, umx_pos_t wp, umx_pos_t target_max_used) {
  umx_queue_ovw_ram_t *ovw = q_ovw(t);
  umx_queue_ram_t *q = &ovw->base;
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod;
  umx_pos_t rp = atomic_load_explicit(&q->release_pos, memory_order_relaxed);
  umx_pos_t cand = rp;

  while (umx_pos_behind(cand, wp, mod) && umx_pos_dist(wp, cand, mod) > target_max_used) {
    umx_pos_t step = q_hdr_step(t, q_hdr_load(t, umx_pos_off(cand, cap)));
    if (step == 0u) break;
    umx_pos_t nxt = umx_pos_add(cand, step, mod);
    if (umx_pos_behind(wp, nxt, mod)) break;
    cand = nxt;
  }
  if (cand == rp || umx_pos_dist(wp, cand, mod) > target_max_used) return 0u;

  atomic_store_explicit(&q->evict_probe_pos, cand, memory_order_seq_cst);
  q_drag_subs(q, rp, cand, mod, true);
  atomic_store_explicit(&ovw->evict_pos, cand, memory_order_release);
  q_zero_region(t, rp, cand);
  atomic_store_explicit(&q->release_pos, cand, memory_order_release);
  q_advance_g0_at_least(q, cand, mod);
  return umx_pos_dist(cand, rp, mod);
}

static umx_pos_t q_lossless_reclaim_locked(const umx_topic_t *t, umx_pos_t wp) {
  umx_queue_ram_t *q = q_ram(t);
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod;
  umx_pos_t rp = atomic_load_explicit(&q->release_pos, memory_order_relaxed);
  umx_pos_t limit = rp;

  if ((t->flags & UMX_FLAG_QUEUE_COMPETING) != 0u) {
    limit = umx_seq_cst_load_pos(&q->g0);
    for (umx_sub_t *s = q->subs_head; s != NULL; s = s->next) {
      uintptr_t pv = atomic_load_explicit(&s->pin, memory_order_seq_cst);
      if (pv != 0u) {
        umx_pos_t ppos = (umx_pos_t)(pv & ~(uintptr_t)1u);
        if (umx_pos_behind(ppos, limit, mod)) limit = ppos;
      }
    }
  } else if (q->subs_head == NULL) {
    limit = umx_seq_cst_load_pos(&q->g0);
  } else {
    limit = wp;
    for (umx_sub_t *s = q->subs_head; s != NULL; s = s->next) {
      umx_pos_t sb = umx_seq_cst_load_pos(&s->cons_pos);
      uintptr_t pv = atomic_load_explicit(&s->pin, memory_order_seq_cst);
      if (pv != 0u) {
        umx_pos_t ppos = (umx_pos_t)(pv & ~(uintptr_t)1u);
        if (umx_pos_behind(ppos, sb, mod)) sb = ppos;
      }
      if (umx_pos_behind(sb, limit, mod)) limit = sb;
    }
  }
  if (umx_pos_behind(limit, rp, mod)) limit = rp;

  umx_pos_t cand = rp;
  while (umx_pos_behind(cand, limit, mod)) {
    umx_pos_t step = q_hdr_step(t, q_hdr_load(t, umx_pos_off(cand, cap)));
    if (step == 0u) break;
    umx_pos_t nxt = umx_pos_add(cand, step, mod);
    if (umx_pos_behind(limit, nxt, mod)) break;
    cand = nxt;
  }
  if (cand == rp) return 0u;

  /* Pass 2 Dekker: publish probe, then single-pass clamp against active pins */
  umx_pos_t probe_cand = cand;
  atomic_store_explicit(&q->evict_probe_pos, cand, memory_order_seq_cst);
  for (umx_sub_t *s = q->subs_head; s != NULL; s = s->next) {
    uintptr_t pv = atomic_load_explicit(&s->pin, memory_order_seq_cst);
    if (pv != 0u) {
      umx_pos_t ppos = (umx_pos_t)(pv & ~(uintptr_t)1u);
      if (umx_pos_behind(ppos, cand, mod)) cand = ppos;
    }
  }
  if (umx_pos_behind(cand, rp, mod)) cand = rp;
  if (cand != probe_cand) atomic_store_explicit(&q->evict_probe_pos, cand, memory_order_seq_cst);
  if (cand == rp) return 0u;

  if ((t->flags & UMX_FLAG_NON_POD) != 0u && t->dtor != NULL) {
    umx_pos_t z = rp;
    while (umx_pos_behind(z, cand, mod)) {
      umx_pos_t off = umx_pos_off(z, cap);
      uint32_t hdr = q_hdr_load(t, off);
      umx_pos_t step = q_hdr_step(t, hdr);
      if (step == 0u) break;
      if (umx_hdr_tag(hdr) == UMX_HDR_DATA) t->dtor(t->buf + off + t->payload_offset);
      q_hdr_store_rel(t, off, 0u);
      z = umx_pos_add(z, step, mod);
    }
  } else {
    q_zero_region(t, rp, cand);
  }
  atomic_store_explicit(&q->release_pos, cand, memory_order_release);
  q_advance_g0_at_least(q, cand, mod);
  return umx_pos_dist(cand, rp, mod);
}

static void q_maybe_reclaim(const umx_topic_t *t) {
  if ((t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u) return;
  umx_sub_lock(t);
  (void)q_lossless_reclaim_locked(t, atomic_load_explicit(&q_ram(t)->write_pos, memory_order_acquire));
  umx_sub_unlock(t);
}

static void q_fast_forward_empty_locked(const umx_topic_t *t, umx_pos_t wp, umx_pos_t to_end) {
  umx_queue_ram_t *q = q_ram(t);
  umx_pos_t mod = t->pos_mod, zero_pos = umx_pos_add(wp, to_end, mod);
  atomic_store_explicit(&q->evict_probe_pos, zero_pos, memory_order_seq_cst);
  if (!atomic_compare_exchange_strong_explicit(&q->write_pos, &wp, zero_pos, memory_order_acq_rel, memory_order_acquire)) {
    atomic_store_explicit(&q->evict_probe_pos, wp, memory_order_seq_cst);
    return;
  }
  q_drag_subs(q, wp, zero_pos, mod, false);
  q_advance_g0_at_least(q, zero_pos, mod);
  if ((t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u) {
    atomic_store_explicit(&q_ovw(t)->evict_pos, zero_pos, memory_order_release);
  }
  atomic_store_explicit(&q->release_pos, zero_pos, memory_order_release);
}

static umx_err_t q_claim_frame(const umx_topic_t *t, umx_pos_t fb, umx_pos_t *out_pos) {
  umx_queue_ram_t *q = q_ram(t);
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod;
  if (fb > cap) return UMX_ERR_SIZE;

  for (;;) {
    umx_pos_t rp = atomic_load_explicit(&q->release_pos, memory_order_acquire);
    umx_pos_t wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
    umx_pos_t used = umx_pos_dist(wp, rp, mod);
    if (used > cap) continue;
    umx_pos_t avail = cap - used, off_w = umx_pos_off(wp, cap), to_end = cap - off_w;
    if (fb <= to_end) {
      if (fb > avail) break;
      if (atomic_compare_exchange_weak_explicit(&q->write_pos, &wp, umx_pos_add(wp, fb, mod),
                                                memory_order_acq_rel, memory_order_acquire)) {
        *out_pos = wp;
        return UMX_OK;
      }
    } else {
      if (to_end > avail || fb > (avail - to_end)) break;
      if (atomic_compare_exchange_weak_explicit(&q->write_pos, &wp, umx_pos_add(wp, to_end + fb, mod),
                                                memory_order_acq_rel, memory_order_acquire)) {
        q_hdr_store_sc(t, off_w, umx_hdr_make(UMX_HDR_SKIP, (uint32_t)to_end));
        *out_pos = umx_pos_add(wp, to_end, mod);
        return UMX_OK;
      }
    }
  }

  umx_sub_lock(t);
  for (;;) {
    umx_pos_t rp = atomic_load_explicit(&q->release_pos, memory_order_relaxed);
    umx_pos_t wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
    umx_pos_t used = umx_pos_dist(wp, rp, mod);
    umx_pos_t avail = (used <= cap) ? (cap - used) : 0u;
    umx_pos_t off_w = umx_pos_off(wp, cap), to_end = cap - off_w;

    if (fb <= to_end && fb <= avail) {
      if (atomic_compare_exchange_strong_explicit(&q->write_pos, &wp, umx_pos_add(wp, fb, mod),
                                                  memory_order_acq_rel, memory_order_acquire)) {
        *out_pos = wp;
        umx_sub_unlock(t);
        return UMX_OK;
      }
      continue;
    }
    if (to_end < fb && to_end <= avail && fb <= (avail - to_end)) {
      if (atomic_compare_exchange_strong_explicit(&q->write_pos, &wp, umx_pos_add(wp, to_end + fb, mod),
                                                  memory_order_acq_rel, memory_order_acquire)) {
        q_hdr_store_sc(t, off_w, umx_hdr_make(UMX_HDR_SKIP, (uint32_t)to_end));
        *out_pos = umx_pos_add(wp, to_end, mod);
        umx_sub_unlock(t);
        return UMX_OK;
      }
      continue;
    }
    if (to_end < fb && used == 0u) {
      q_fast_forward_empty_locked(t, wp, to_end);
      continue;
    }
    if ((t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u) {
      umx_pos_t target = (fb <= to_end) ? (cap - fb) : ((fb <= cap - to_end) ? (cap - to_end - fb) : 0u);
      if (q_ovw_evict_locked(t, wp, target) == 0u) {
        umx_sub_unlock(t);
        return UMX_ERR_BUSY;
      }
    } else if (q_lossless_reclaim_locked(t, wp) == 0u) {
      umx_sub_unlock(t);
      return UMX_ERR_FULL;
    }
  }
}

static umx_pos_t q_scan_committed(const umx_topic_t *t, umx_pos_t start, umx_pos_t wp, bool skip_only) {
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod, cur = start;
  while (umx_pos_behind(cur, wp, mod)) {
    uint32_t hdr = q_hdr_load(t, umx_pos_off(cur, cap));
    uint32_t tag = umx_hdr_tag(hdr);
    if (skip_only ? (tag != UMX_HDR_SKIP) : (tag == UMX_HDR_FREE)) break;
    umx_pos_t step = q_hdr_step(t, hdr);
    if (step == 0u) break;
    umx_pos_t nxt = umx_pos_add(cur, step, mod);
    if (umx_pos_behind(wp, nxt, mod)) break;
    cur = nxt;
  }
  return cur;
}

umx_err_t umx_queue_open_sub(const umx_topic_t *t, umx_start_t start, umx_sub_t *sub) {
  if (t == NULL || sub == NULL) return UMX_ERR_INVALID;
  if ((t->flags & UMX_FLAG_QUEUE_COMPETING) != 0u && start != UMX_START_OLDEST) return UMX_ERR_INVALID;
  umx_queue_ram_t *q = q_ram(t);
  umx_pos_t mod = t->pos_mod;

  sub->topic = t;
  atomic_store_explicit(&sub->pin, 0u, memory_order_relaxed);
  atomic_store_explicit(&sub->dropped_bytes, 0u, memory_order_relaxed);
  sub->prev = NULL;
  sub->next = NULL;

  umx_sub_lock(t);
  umx_pos_t wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
  umx_pos_t cur = 0u;
  if ((t->flags & UMX_FLAG_QUEUE_COMPETING) != 0u) {
    cur = atomic_load_explicit(&q->g0, memory_order_acquire);
  } else {
    umx_pos_t base;
    if ((t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u) {
      base = atomic_load_explicit(&q_ovw(t)->evict_pos, memory_order_acquire);
    } else {
      umx_pos_t rp = atomic_load_explicit(&q->release_pos, memory_order_acquire);
      umx_pos_t g0 = atomic_load_explicit(&q->g0, memory_order_acquire);
      base = umx_pos_behind(rp, g0, mod) ? g0 : rp;
    }
    cur = q_scan_committed(t, base, wp, (start == UMX_START_OLDEST));
  }
  atomic_store_explicit(&sub->cons_pos, cur, memory_order_release);

  sub->next = q->subs_head;
  if (q->subs_head != NULL) q->subs_head->prev = sub;
  q->subs_head = sub;

  if ((t->flags & UMX_FLAG_QUEUE_LOSSLESS) != 0u) {
    (void)q_lossless_reclaim_locked(t, wp);
  }
  umx_sub_unlock(t);
  return UMX_OK;
}

umx_err_t umx_queue_close_sub(umx_sub_t *sub) {
  if (sub == NULL || sub->topic == NULL) return UMX_OK;
  if (atomic_load_explicit(&sub->pin, memory_order_acquire) != 0u) return UMX_ERR_BUSY;
  const umx_topic_t *t = sub->topic;
  umx_queue_ram_t *q = q_ram(t);

  umx_sub_lock(t);
  if (atomic_load_explicit(&sub->pin, memory_order_acquire) != 0u) {
    umx_sub_unlock(t);
    return UMX_ERR_BUSY;
  }
  bool was_last = (sub->prev == NULL && sub->next == NULL && q->subs_head == sub);
  if (was_last && (t->flags & UMX_FLAG_QUEUE_LOSSLESS) != 0u) {
    q_advance_g0_at_least(q, atomic_load_explicit(&sub->cons_pos, memory_order_acquire), t->pos_mod);
  }
  if (sub->prev != NULL) sub->prev->next = sub->next;
  else if (q->subs_head == sub) q->subs_head = sub->next;
  if (sub->next != NULL) sub->next->prev = sub->prev;

  if ((t->flags & UMX_FLAG_QUEUE_LOSSLESS) != 0u) {
    (void)q_lossless_reclaim_locked(t, atomic_load_explicit(&q->write_pos, memory_order_acquire));
  }
  sub->prev = NULL;
  sub->next = NULL;
  sub->topic = NULL;
  umx_sub_unlock(t);
  return UMX_OK;
}

umx_err_t umx_queue_publish(const umx_topic_t *t, const void *data, uint32_t len,
                            umx_ctor_fn_t ctor, void *arg) {
  if (t == NULL) return UMX_ERR_INVALID;
  bool is_bytes = ((t->flags & UMX_FLAG_BYTES) != 0u);
  if (ctor == NULL && data == NULL && !(is_bytes && len == 0u)) return UMX_ERR_INVALID;
  uint32_t actual_len = is_bytes ? len : t->elem_size;
  if (!is_bytes && len != t->elem_size) return UMX_ERR_SIZE;
  if (actual_len > (UMX_HDR_LEN_MASK - (uint32_t)t->payload_offset) || actual_len > t->cap_bytes) {
    return UMX_ERR_SIZE;
  }

  umx_pos_t fb = umx_frame_stride(t, actual_len), frame_pos = 0u;
  umx_err_t rc = q_claim_frame(t, fb, &frame_pos);
  if (rc != UMX_OK) return rc;

  umx_pos_t off = umx_pos_off(frame_pos, t->cap_bytes);
  void *dst = t->buf + off + t->payload_offset;
  if (ctor != NULL) {
    ctor(dst, arg);
  } else if (actual_len > 0u) {
    if ((t->flags & (UMX_FLAG_QUEUE_OVERWRITE | UMX_FLAG_BYTES)) != 0u) umx_seqlock_write_copy(dst, data, actual_len);
    else memcpy(dst, data, actual_len);
  }
  q_hdr_store_sc(t, off, umx_hdr_make(UMX_HDR_DATA, actual_len));
  umx_notify_topic(t);
  return UMX_OK;
}

umx_err_t umx_queue_loan(const umx_topic_t *t, uint32_t max_len, umx_loan_t *out_loan) {
  if (t == NULL || out_loan == NULL) return UMX_ERR_INVALID;
  if ((t->flags & (UMX_FLAG_QUEUE_OVERWRITE | UMX_FLAG_NON_POD)) != 0u) return UMX_ERR_INVALID;
  uint32_t eff_len = max_len;
  if ((t->flags & UMX_FLAG_BYTES) == 0u) {
    if (max_len != t->elem_size) return UMX_ERR_SIZE;
    eff_len = t->elem_size;
  } else if (eff_len > (UMX_HDR_LEN_MASK - (uint32_t)t->payload_offset) || eff_len > t->cap_bytes) {
    return UMX_ERR_SIZE;
  }
  umx_pos_t fb = umx_frame_stride(t, eff_len), frame_pos = 0u;
  umx_err_t rc = q_claim_frame(t, fb, &frame_pos);
  if (rc != UMX_OK) return rc;

  out_loan->topic = t;
  out_loan->pos = frame_pos;
  out_loan->reserved = eff_len;
  out_loan->payload = t->buf + umx_pos_off(frame_pos, t->cap_bytes) + t->payload_offset;
  return UMX_OK;
}

umx_err_t umx_queue_loan_send(umx_loan_t *loan, uint32_t actual_len) {
  if (loan == NULL || loan->topic == NULL || loan->payload == NULL) return UMX_ERR_INVALID;
  const umx_topic_t *t = loan->topic;
  if (actual_len > loan->reserved) return UMX_ERR_SIZE;
  if ((t->flags & UMX_FLAG_BYTES) == 0u && actual_len != t->elem_size) return UMX_ERR_SIZE;

  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod, off = umx_pos_off(loan->pos, cap);
  umx_pos_t reserved_stride = umx_frame_stride(t, loan->reserved);
  umx_pos_t actual_stride = umx_frame_stride(t, actual_len);
  if (actual_stride < reserved_stride) {
    umx_queue_ram_t *q = q_ram(t);
    umx_pos_t claim_end = umx_pos_add(loan->pos, reserved_stride, mod);
    umx_pos_t new_wp = umx_pos_add(loan->pos, actual_stride, mod);
    if (!atomic_compare_exchange_strong_explicit(&q->write_pos, &claim_end, new_wp,
                                                 memory_order_acq_rel, memory_order_acquire)) {
      q_hdr_store_rel(t, umx_pos_off(new_wp, cap),
                      umx_hdr_make(UMX_HDR_SKIP, (uint32_t)(reserved_stride - actual_stride)));
    }
  }
  q_hdr_store_sc(t, off, umx_hdr_make(UMX_HDR_DATA, actual_len));
  loan->topic = NULL;
  loan->payload = NULL;
  loan->reserved = 0u;
  umx_notify_topic(t);
  return UMX_OK;
}

umx_err_t umx_queue_loan_cancel(umx_loan_t *loan) {
  if (loan == NULL || loan->topic == NULL || loan->payload == NULL) return UMX_OK;
  const umx_topic_t *t = loan->topic;
  umx_pos_t reserved_stride = umx_frame_stride(t, loan->reserved);
  q_hdr_store_sc(t, umx_pos_off(loan->pos, t->cap_bytes),
                 umx_hdr_make(UMX_HDR_SKIP, (uint32_t)reserved_stride));
  loan->topic = NULL;
  loan->payload = NULL;
  loan->reserved = 0u;
  umx_notify_topic(t);
  return UMX_OK;
}

static umx_err_t q_try_recv_ovw(umx_sub_t *sub, void *dst, uint32_t dst_cap, uint32_t *out_len) {
  const umx_topic_t *t = sub->topic;
  umx_queue_ram_t *q = q_ram(t);
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod;

  for (;;) {
    umx_pos_t pos = atomic_load_explicit(&sub->cons_pos, memory_order_acquire);
    umx_pos_t wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
    if (!umx_pos_behind(pos, wp, mod)) return UMX_ERR_EMPTY;

    umx_pos_t off = umx_pos_off(pos, cap);
    uint32_t hdr = q_hdr_load(t, off);
    uint32_t tag = umx_hdr_tag(hdr);
    if (tag == UMX_HDR_FREE) {
      umx_pos_t probe = umx_seqlock_read_barrier_pos(&q->evict_probe_pos);
      if (umx_pos_behind(pos, probe, mod) || atomic_load_explicit(&sub->cons_pos, memory_order_acquire) != pos) continue;
      return UMX_ERR_EMPTY;
    }
    if (tag == UMX_HDR_SKIP) {
      uint32_t val = umx_hdr_val(hdr);
      umx_pos_t probe = umx_seqlock_read_barrier_pos(&q->evict_probe_pos);
      if (val == 0u || umx_pos_behind(pos, probe, mod) || atomic_load_explicit(&sub->cons_pos, memory_order_acquire) != pos) continue;
      (void)atomic_compare_exchange_weak_explicit(&sub->cons_pos, &pos, umx_pos_add(pos, (umx_pos_t)val, mod),
                                                  memory_order_acq_rel, memory_order_acquire);
      continue;
    }

    uint32_t msg_len = ((t->flags & UMX_FLAG_BYTES) != 0u) ? umx_hdr_val(hdr) : t->elem_size;
    umx_pos_t probe = umx_seqlock_read_barrier_pos(&q->evict_probe_pos);
    if (umx_pos_behind(pos, probe, mod) || atomic_load_explicit(&sub->cons_pos, memory_order_acquire) != pos) continue;
    if (msg_len > (UMX_HDR_LEN_MASK - (uint32_t)t->payload_offset) || msg_len > cap) continue;
    umx_pos_t stride = umx_frame_stride(t, msg_len);
    if (stride == 0u || stride > cap) continue;
    if (dst_cap < msg_len) {
      if (out_len != NULL) *out_len = msg_len;
      return UMX_ERR_SIZE;
    }
    if (msg_len > 0u) umx_seqlock_read_copy(dst, t->buf + off + t->payload_offset, msg_len);
    probe = umx_seqlock_read_barrier_pos(&q->evict_probe_pos);
    if (umx_pos_behind(pos, probe, mod) || atomic_load_explicit(&sub->cons_pos, memory_order_acquire) != pos) continue;

    umx_pos_t expected = pos, next_pos = umx_pos_add(pos, stride, mod);
    (void)atomic_compare_exchange_strong_explicit(&sub->cons_pos, &expected, next_pos,
                                                  memory_order_acq_rel, memory_order_acquire);
    if (out_len != NULL) *out_len = msg_len;
    return UMX_OK;
  }
}

static umx_err_t q_try_recv_pinned(umx_sub_t *sub, void *dst, uint32_t dst_cap,
                                   uint32_t *out_len, umx_copy_fn_t copy_fn, umx_view_t *out_view) {
  const umx_topic_t *t = sub->topic;
  umx_queue_ram_t *q = q_ram(t);
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod;
  bool is_competing = ((t->flags & UMX_FLAG_QUEUE_COMPETING) != 0u);
  UMX_ATOMIC_POS *cursor = is_competing ? &q->g0 : &sub->cons_pos;

  for (;;) {
    umx_pos_t pos = atomic_load_explicit(cursor, memory_order_acquire);
    umx_pos_t wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
    if (!umx_pos_behind(pos, wp, mod)) {
      if (atomic_load_explicit(&q->release_pos, memory_order_acquire) != wp) q_maybe_reclaim(t);
      return UMX_ERR_EMPTY;
    }

    atomic_store_explicit(&sub->pin, (uintptr_t)pos | (uintptr_t)1u, memory_order_seq_cst);
    umx_pos_t probe = umx_seq_cst_load_pos(&q->evict_probe_pos);
    if (umx_pos_behind(pos, probe, mod) || (is_competing && atomic_load_explicit(cursor, memory_order_acquire) != pos)) {
      atomic_store_explicit(&sub->pin, 0u, memory_order_release);
      continue;
    }

    umx_pos_t off = umx_pos_off(pos, cap);
    uint32_t hdr = q_hdr_load(t, off);
    uint32_t tag = umx_hdr_tag(hdr);
    if (tag == UMX_HDR_FREE) {
      atomic_store_explicit(&sub->pin, 0u, memory_order_release);
      probe = umx_seq_cst_load_pos(&q->evict_probe_pos);
      if (umx_pos_behind(pos, probe, mod)) continue;
      return UMX_ERR_EMPTY;
    }
    if (tag == UMX_HDR_SKIP) {
      uint32_t val = umx_hdr_val(hdr);
      atomic_store_explicit(&sub->pin, 0u, memory_order_release);
      if (val == 0u) {
        probe = umx_seq_cst_load_pos(&q->evict_probe_pos);
        if (umx_pos_behind(pos, probe, mod)) continue;
        return UMX_ERR_EMPTY;
      }
      (void)atomic_compare_exchange_weak_explicit(cursor, &pos, umx_pos_add(pos, (umx_pos_t)val, mod),
                                                  memory_order_acq_rel, memory_order_acquire);
      continue;
    }

    uint32_t msg_len = ((t->flags & UMX_FLAG_BYTES) != 0u) ? umx_hdr_val(hdr) : t->elem_size;
    if (out_view == NULL && dst_cap < msg_len) {
      atomic_store_explicit(&sub->pin, 0u, memory_order_release);
      if (is_competing && atomic_load_explicit(cursor, memory_order_acquire) != pos) continue;
      if (out_len != NULL) *out_len = msg_len;
      return UMX_ERR_SIZE;
    }

    umx_pos_t stride = umx_frame_stride(t, msg_len), next_pos = umx_pos_add(pos, stride, mod);
    uint8_t *src = t->buf + off + t->payload_offset;
    umx_pos_t expected = pos;
    if (!atomic_compare_exchange_strong_explicit(cursor, &expected, next_pos,
                                                 memory_order_acq_rel, memory_order_acquire)) {
      atomic_store_explicit(&sub->pin, 0u, memory_order_release);
      continue;
    }

    if (out_view != NULL) {
      out_view->sub = sub;
      out_view->pos = pos;
      out_view->len = msg_len;
      out_view->payload = src;
      if (out_len != NULL) *out_len = msg_len;
      if (is_competing) umx_notify_competing_after_recv(t);
      return UMX_OK;
    }

    if (copy_fn != NULL) copy_fn(dst, src);
    else if (msg_len > 0u) memcpy(dst, src, msg_len);
    atomic_store_explicit(&sub->pin, 0u, memory_order_release);

    umx_pos_t rp = atomic_load_explicit(&q->release_pos, memory_order_acquire);
    umx_pos_t cur_wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
    if (next_pos == cur_wp ||
        (umx_pos_behind(rp, next_pos, mod) && umx_pos_dist(next_pos, rp, mod) >= (cap / 2u)) ||
        (t->flags & UMX_FLAG_NON_POD) != 0u) {
      q_maybe_reclaim(t);
    }
    if (out_len != NULL) *out_len = msg_len;
    if (is_competing) umx_notify_competing_after_recv(t);
    return UMX_OK;
  }
}

umx_err_t umx_queue_try_recv(umx_sub_t *sub, void *dst, uint32_t dst_cap,
                             uint32_t *out_len, umx_copy_fn_t copy_fn, umx_view_t *out_view) {
  if (sub == NULL || sub->topic == NULL) return UMX_ERR_INVALID;
  const umx_topic_t *t = sub->topic;
  if (out_view != NULL && (t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u) return UMX_ERR_INVALID;
  if (out_view == NULL && dst == NULL) return UMX_ERR_INVALID;
  if (atomic_load_explicit(&sub->pin, memory_order_acquire) != 0u) return UMX_ERR_BUSY;
  if ((t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u) return q_try_recv_ovw(sub, dst, dst_cap, out_len);
  return q_try_recv_pinned(sub, dst, dst_cap, out_len, copy_fn, out_view);
}

umx_err_t umx_queue_view_release(umx_view_t *view) {
  if (view == NULL || view->sub == NULL || view->sub->topic == NULL) return UMX_OK;
  umx_sub_t *sub = view->sub;
  const umx_topic_t *t = sub->topic;
  atomic_store_explicit(&sub->pin, 0u, memory_order_release);
  view->sub = NULL;
  view->payload = NULL;
  view->len = 0u;
  view->pos = 0u;
  q_maybe_reclaim(t);
  return UMX_OK;
}

bool umx_queue_has_data(const umx_sub_t *sub) {
  if (sub == NULL || sub->topic == NULL) return false;
  const umx_topic_t *t = sub->topic;
  umx_queue_ram_t *q = q_ram(t);
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod;
  bool is_competing = ((t->flags & UMX_FLAG_QUEUE_COMPETING) != 0u);
  bool is_ovw = ((t->flags & UMX_FLAG_QUEUE_OVERWRITE) != 0u);

  for (uint32_t spins = 0u; spins < 8u; ++spins) {
    umx_pos_t start_pos = is_competing ? atomic_load_explicit(&q->g0, memory_order_acquire)
                                       : atomic_load_explicit(&sub->cons_pos, memory_order_acquire);
    umx_pos_t wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
    umx_pos_t pos = start_pos;
    bool retry = false;
    while (umx_pos_behind(pos, wp, mod)) {
      uint32_t hdr = q_hdr_load(t, umx_pos_off(pos, cap));
      uint32_t tag = umx_hdr_tag(hdr);
      if (tag == UMX_HDR_FREE || tag == UMX_HDR_DATA) {
        umx_pos_t probe = umx_seqlock_read_barrier_pos(&q->evict_probe_pos);
        if (umx_pos_behind(pos, probe, mod) ||
            (is_ovw && atomic_load_explicit(&sub->cons_pos, memory_order_acquire) != start_pos) ||
            (is_competing && atomic_load_explicit(&q->g0, memory_order_acquire) != start_pos)) {
          retry = true;
          break;
        }
        return (tag == UMX_HDR_DATA);
      }
      uint32_t val = umx_hdr_val(hdr);
      if (val == 0u) {
        retry = true;
        break;
      }
      pos = umx_pos_add(pos, (umx_pos_t)val, mod);
    }
    if (!retry) return false;
  }
  return false;
}

void umx_queue_destroy_nonpod(const umx_topic_t *t) {
  if (t == NULL || (t->flags & UMX_FLAG_NON_POD) == 0u || t->dtor == NULL) return;
  umx_queue_ram_t *q = q_ram(t);
  umx_pos_t cap = t->cap_bytes, mod = t->pos_mod;
  umx_pos_t cur = atomic_load_explicit(&q->release_pos, memory_order_acquire);
  umx_pos_t wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
  umx_pos_t fixed_stride = ((t->flags & UMX_FLAG_BYTES) == 0u) ? umx_frame_stride(t, t->elem_size) : 0u;

  while (umx_pos_behind(cur, wp, mod)) {
    umx_pos_t off = umx_pos_off(cur, cap);
    uint32_t hdr = q_hdr_load(t, off);
    umx_pos_t step = q_hdr_step(t, hdr);
    if (step == 0u) {
      if (fixed_stride == 0u) break;
      cur = umx_pos_add(cur, fixed_stride, mod);
      continue;
    }
    if (umx_hdr_tag(hdr) == UMX_HDR_DATA) t->dtor(t->buf + off + t->payload_offset);
    atomic_store_explicit((UMX_ATOMIC_U32 *)(t->buf + off), 0u, memory_order_relaxed);
    umx_pos_t nxt = umx_pos_add(cur, step, mod);
    if (umx_pos_behind(wp, nxt, mod)) break;
    cur = nxt;
  }
  atomic_store_explicit(&q->release_pos, cur, memory_order_release);
}
