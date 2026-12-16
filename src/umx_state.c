#include "umx_internal.h"

static uint32_t umx_pp_next_gen(uint32_t g) {
  uint32_t n = (g + 1u) & UMX_PP_GEN_MASK;
  return (n == 0u) ? 1u : n;
}

static uint32_t umx_obj_next_gen(uint32_t g) {
  uint32_t n = (g + 1u) & UMX_OBJ_GEN_MASK;
  return (n == 0u) ? 1u : n;
}

static uint8_t *umx_state_slot_ptr(const umx_topic_t *t, uint32_t idx) {
  return t->buf + ((umx_pos_t)idx * t->cap_bytes);
}

umx_err_t umx_state_publish(const umx_topic_t *t, const void *data, uint32_t len,
                            umx_ctor_fn_t ctor, void *arg) {
  if ((t->flags & UMX_FLAG_STATE_PP) != 0u) {
    if (len != t->elem_size || data == NULL) {
      return (data == NULL) ? UMX_ERR_INVALID : UMX_ERR_SIZE;
    }
    umx_state_pp_ram_t *ram = (umx_state_pp_ram_t *)t->ram;
    uint32_t cur = atomic_load_explicit(&ram->ctrl, memory_order_acquire);
    for (;;) {
      if ((cur & UMX_PP_WRITING_BIT) != 0u) return UMX_ERR_BUSY;
      if (atomic_compare_exchange_weak_explicit(
              &ram->ctrl, &cur, cur | UMX_PP_WRITING_BIT,
              memory_order_acquire, memory_order_relaxed)) {
        break;
      }
    }
    uint32_t dst_idx = 1u - (cur & UMX_PP_ACTIVE_MASK);
    uint32_t gen = umx_pp_next_gen((cur >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK);
    umx_seqlock_write_copy(umx_state_slot_ptr(t, dst_idx), data, t->elem_size);
    uint32_t nxt = dst_idx | (gen << UMX_PP_GEN_SHIFT);
    atomic_store_explicit(&ram->ctrl, nxt, memory_order_seq_cst);
    umx_notify_topic(t);
    return UMX_OK;
  }

  if (ctor == NULL) return UMX_ERR_INVALID;
  umx_state_obj_ram_t *ram = (umx_state_obj_ram_t *)t->ram;
  uint32_t cur = atomic_load_explicit(&ram->ctrl, memory_order_acquire);
  for (;;) {
    if ((cur & UMX_OBJ_WRITING_BIT) != 0u) return UMX_ERR_BUSY;
    if (atomic_compare_exchange_weak_explicit(
            &ram->ctrl, &cur, cur | UMX_OBJ_WRITING_BIT,
            memory_order_acquire, memory_order_relaxed)) {
      break;
    }
  }
  uint32_t active = cur & UMX_OBJ_ACTIVE_MASK;
  uint32_t cmask  = (cur >> UMX_OBJ_CONSTRUCTED_SHIFT) & UMX_OBJ_CONSTRUCTED_MASK;
  uint32_t gen    = (cur >> UMX_OBJ_GEN_SHIFT) & UMX_OBJ_GEN_MASK;
  uint32_t dst    = 3u;
  for (uint32_t i = 0u; i < 3u; ++i) {
    if (i == active && gen != 0u) continue;
    if (atomic_load_explicit(&ram->slot_refs[i], memory_order_seq_cst) == 0u) {
      dst = i;
      break;
    }
  }
  if (dst == 3u) {
    atomic_store_explicit(&ram->ctrl, cur & ~UMX_OBJ_WRITING_BIT, memory_order_release);
    return UMX_ERR_BUSY;
  }
  uint8_t *slot = umx_state_slot_ptr(t, dst);
  if ((cmask & (1u << dst)) != 0u && t->dtor != NULL) {
    t->dtor(slot);
    cmask &= ~(1u << dst);
  }
  ctor(slot, arg);
  cmask |= (1u << dst);
  uint32_t ngen = umx_obj_next_gen(gen);
  uint32_t nxt = dst | (cmask << UMX_OBJ_CONSTRUCTED_SHIFT) | (ngen << UMX_OBJ_GEN_SHIFT);
  atomic_store_explicit(&ram->ctrl, nxt, memory_order_seq_cst);
  umx_notify_topic(t);
  return UMX_OK;
}

umx_err_t umx_state_read(const umx_topic_t *t, umx_sub_t *sub, void *dst,
                         uint32_t dst_cap, uint32_t *out_len, umx_copy_fn_t copy_fn) {
  if ((t->flags & UMX_FLAG_STATE_PP) != 0u) {
    if (dst_cap < t->elem_size) {
      if (out_len) *out_len = t->elem_size;
      return UMX_ERR_SIZE;
    }
    if (dst == NULL) return UMX_ERR_INVALID;
    const umx_state_pp_ram_t *ram = (const umx_state_pp_ram_t *)t->ram;
    uint32_t last_gen = sub ? (uint32_t)atomic_load_explicit(&sub->cons_pos, memory_order_relaxed) : 0u;
    for (;;) {
      uint32_t c1 = atomic_load_explicit(&ram->ctrl, memory_order_acquire);
      uint32_t gen = (c1 >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK;
      if (gen == 0u || (sub != NULL && gen == last_gen)) return UMX_ERR_EMPTY;
      uint32_t idx = c1 & UMX_PP_ACTIVE_MASK;
      umx_seqlock_read_copy(dst, umx_state_slot_ptr(t, idx), t->elem_size);
      uint32_t c2 = umx_seqlock_read_barrier_u32(&ram->ctrl);
      if (((c2 >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK) == gen) {
        if (sub != NULL) atomic_store_explicit(&sub->cons_pos, (umx_pos_t)gen, memory_order_relaxed);
        if (out_len) *out_len = t->elem_size;
        return UMX_OK;
      }
    }
  }

  if (dst_cap < t->elem_size) {
    if (out_len) *out_len = t->elem_size;
    return UMX_ERR_SIZE;
  }
  if (dst == NULL || copy_fn == NULL) return UMX_ERR_INVALID;
  umx_state_obj_ram_t *ram = (umx_state_obj_ram_t *)t->ram;
  uint32_t last_gen = sub ? (uint32_t)atomic_load_explicit(&sub->cons_pos, memory_order_relaxed) : 0u;
  for (;;) {
    uint32_t c1 = atomic_load_explicit(&ram->ctrl, memory_order_acquire);
    uint32_t gen = (c1 >> UMX_OBJ_GEN_SHIFT) & UMX_OBJ_GEN_MASK;
    if (gen == 0u || (sub != NULL && gen == last_gen)) return UMX_ERR_EMPTY;
    uint32_t idx = c1 & UMX_OBJ_ACTIVE_MASK;
    atomic_fetch_add_explicit(&ram->slot_refs[idx], 1u, memory_order_seq_cst);
    uint32_t c2 = atomic_load_explicit(&ram->ctrl, memory_order_seq_cst);
    uint32_t gen2 = (c2 >> UMX_OBJ_GEN_SHIFT) & UMX_OBJ_GEN_MASK;
    if (gen2 != gen || (c2 & UMX_OBJ_ACTIVE_MASK) != idx) {
      atomic_fetch_sub_explicit(&ram->slot_refs[idx], 1u, memory_order_acq_rel);
      continue;
    }
    copy_fn(dst, umx_state_slot_ptr(t, idx));
    atomic_fetch_sub_explicit(&ram->slot_refs[idx], 1u, memory_order_acq_rel);
    if (sub != NULL) atomic_store_explicit(&sub->cons_pos, (umx_pos_t)gen, memory_order_relaxed);
    if (out_len) *out_len = t->elem_size;
    return UMX_OK;
  }
}

bool umx_state_has_data(const umx_sub_t *sub) {
  const umx_topic_t *t = sub->topic;
  uint32_t last_gen = (uint32_t)atomic_load_explicit(&sub->cons_pos, memory_order_relaxed);
  uint32_t gen = umx_state_current_gen(t);
  return (gen != 0u) && (gen != last_gen);
}

uint32_t umx_state_current_gen(const umx_topic_t *t) {
  if ((t->flags & UMX_FLAG_STATE_PP) != 0u) {
    uint32_t c = atomic_load_explicit(&((const umx_state_pp_ram_t *)t->ram)->ctrl, memory_order_acquire);
    return (c >> UMX_PP_GEN_SHIFT) & UMX_PP_GEN_MASK;
  }
  uint32_t c = atomic_load_explicit(&((const umx_state_obj_ram_t *)t->ram)->ctrl, memory_order_acquire);
  return (c >> UMX_OBJ_GEN_SHIFT) & UMX_OBJ_GEN_MASK;
}

void umx_state_destroy_nonpod(const umx_topic_t *t) {
  if ((t->flags & UMX_FLAG_STATE_OBJ) == 0u || t->dtor == NULL) return;
  umx_state_obj_ram_t *ram = (umx_state_obj_ram_t *)t->ram;
  uint32_t cur = atomic_load_explicit(&ram->ctrl, memory_order_acquire);
  uint32_t cmask = (cur >> UMX_OBJ_CONSTRUCTED_SHIFT) & UMX_OBJ_CONSTRUCTED_MASK;
  for (uint32_t i = 0u; i < 3u; ++i) {
    if ((cmask & (1u << i)) != 0u) {
      t->dtor(umx_state_slot_ptr(t, i));
    }
  }
  atomic_store_explicit(&ram->ctrl, 0u, memory_order_release);
}
