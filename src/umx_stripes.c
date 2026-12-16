#include "umx_os_posix.h"
#include "umx_internal.h"

static pthread_once_t  g_stripes_once = PTHREAD_ONCE_INIT;
static pthread_mutex_t g_wait_mtx[UMX_WAIT_STRIPES];
static pthread_mutex_t g_sub_mtx[UMX_SUB_STRIPES];

static void umx_init_stripes(void) {
  for (size_t i = 0u; i < UMX_WAIT_STRIPES; ++i) {
    umx_os_mutex_init_pi(&g_wait_mtx[i]);
  }
  for (size_t i = 0u; i < UMX_SUB_STRIPES; ++i) {
    umx_os_mutex_init_pi(&g_sub_mtx[i]);
  }
}

static size_t umx_stripe_idx(const umx_topic_t *t, size_t n) {
  return (n <= 1u) ? 0u : (((uintptr_t)t->ram >> 4u) % n);
}

static void umx_wait_lock(const umx_topic_t *t) {
  (void)pthread_once(&g_stripes_once, umx_init_stripes);
  pthread_mutex_lock(&g_wait_mtx[umx_stripe_idx(t, UMX_WAIT_STRIPES)]);
}

static void umx_wait_unlock(const umx_topic_t *t) {
  pthread_mutex_unlock(&g_wait_mtx[umx_stripe_idx(t, UMX_WAIT_STRIPES)]);
}

void umx_sub_lock(const umx_topic_t *t) {
  (void)pthread_once(&g_stripes_once, umx_init_stripes);
  pthread_mutex_lock(&g_sub_mtx[umx_stripe_idx(t, UMX_SUB_STRIPES)]);
}

void umx_sub_unlock(const umx_topic_t *t) {
  pthread_mutex_unlock(&g_sub_mtx[umx_stripe_idx(t, UMX_SUB_STRIPES)]);
}

static UMX_ATOMIC_UPTR *umx_topic_waiters_head(const umx_topic_t *t) {
  if ((t->flags & UMX_FLAG_STATE_PP) != 0u) {
    return &((umx_state_pp_ram_t *)t->ram)->waiters_head;
  }
  if ((t->flags & UMX_FLAG_STATE_OBJ) != 0u) {
    return &((umx_state_obj_ram_t *)t->ram)->waiters_head;
  }
  return &((umx_queue_ram_t *)t->ram)->waiters_head;
}

static void umx_store_waiters_head(UMX_ATOMIC_UPTR *wh, umx_waker_reg_t *head) {
  uintptr_t armed = 0u;
  for (umx_waker_reg_t *c = head; c != NULL; c = c->next) {
    if (c->signaled == 0u) {
      armed = UMX_WAIT_ARMED_BIT;
      break;
    }
  }
  atomic_store_explicit(wh, (uintptr_t)head | armed, memory_order_seq_cst);
}

static void umx_wake_locked(const umx_topic_t *t, UMX_ATOMIC_UPTR *wh) {
  uintptr_t raw = atomic_load_explicit(wh, memory_order_relaxed);
  umx_waker_reg_t *head = (umx_waker_reg_t *)(raw & UMX_WAIT_PTR_MASK);
  bool is_comp = (t->flags & UMX_FLAG_QUEUE_COMPETING) != 0u;
  if (is_comp) {
    for (umx_waker_reg_t *c = head; c != NULL; c = c->next) {
      if (c->signaled == 0u) {
        c->signaled = 1u;
        c->on_signal(c->ctx);
        break;
      }
    }
    umx_store_waiters_head(wh, head);
  } else {
    for (umx_waker_reg_t *c = head; c != NULL; c = c->next) {
      if (c->signaled == 0u) {
        c->signaled = 1u;
        c->on_signal(c->ctx);
      }
    }
    atomic_store_explicit(wh, (uintptr_t)head, memory_order_seq_cst);
  }
}

void umx_notify_topic(const umx_topic_t *t) {
  UMX_ATOMIC_UPTR *wh = umx_topic_waiters_head(t);
  uintptr_t raw = atomic_load_explicit(wh, memory_order_seq_cst);
  if ((raw & UMX_WAIT_ARMED_BIT) == 0u) {
    return;
  }
  umx_wait_lock(t);
  if ((atomic_load_explicit(wh, memory_order_relaxed) & UMX_WAIT_ARMED_BIT) != 0u) {
    umx_wake_locked(t, wh);
  }
  umx_wait_unlock(t);
}

void umx_notify_competing_after_recv(const umx_topic_t *t) {
  const umx_queue_ram_t *q = (const umx_queue_ram_t *)t->ram;
  umx_pos_t wp = atomic_load_explicit(&q->write_pos, memory_order_acquire);
  umx_pos_t g0 = atomic_load_explicit(&q->g0, memory_order_acquire);
  if (wp == g0) return;
  umx_notify_topic(t);
}

umx_err_t umx_attach_waker(const umx_sub_t *sub, umx_wake_fn_t on_signal, void *ctx, umx_waker_reg_t *reg) {
  if (!sub || !sub->topic || !on_signal || !reg || reg->attached != 0u) {
    return UMX_ERR_INVALID;
  }
  const umx_topic_t *t = sub->topic;
  UMX_ATOMIC_UPTR *wh = umx_topic_waiters_head(t);
  umx_wait_lock(t);
  uintptr_t raw = atomic_load_explicit(wh, memory_order_relaxed);
  umx_waker_reg_t *head = (umx_waker_reg_t *)(raw & UMX_WAIT_PTR_MASK);
  reg->topic    = t;
  reg->on_signal = on_signal;
  reg->ctx      = ctx;
  reg->prev     = NULL;
  reg->next     = head;
  reg->signaled = 0u;
  reg->attached = 1u;
  if (head != NULL) head->prev = reg;
  atomic_store_explicit(wh, (uintptr_t)reg | UMX_WAIT_ARMED_BIT, memory_order_seq_cst);
  umx_wait_unlock(t);
  return UMX_OK;
}

umx_err_t umx_detach_waker_internal(umx_waker_reg_t *reg, bool relay_if_competing) {
  if (!reg || reg->attached == 0u || reg->topic == NULL) {
    return UMX_OK;
  }
  const umx_topic_t *t = reg->topic;
  UMX_ATOMIC_UPTR *wh = umx_topic_waiters_head(t);
  bool need_relay = false;
  umx_wait_lock(t);
  if (reg->attached != 0u && reg->topic == t) {
    uintptr_t raw = atomic_load_explicit(wh, memory_order_relaxed);
    umx_waker_reg_t *head = (umx_waker_reg_t *)(raw & UMX_WAIT_PTR_MASK);
    if (reg->prev != NULL) {
      reg->prev->next = reg->next;
    } else if (head == reg) {
      head = reg->next;
    }
    if (reg->next != NULL) {
      reg->next->prev = reg->prev;
    }
    bool was_sig = (reg->signaled != 0u);
    reg->topic     = NULL;
    reg->on_signal = NULL;
    reg->ctx       = NULL;
    reg->prev      = NULL;
    reg->next      = NULL;
    reg->signaled  = 0u;
    reg->attached  = 0u;

    umx_store_waiters_head(wh, head);
    need_relay = (relay_if_competing && was_sig &&
                  (t->flags & UMX_FLAG_QUEUE_COMPETING) != 0u && head != NULL);
  }
  umx_wait_unlock(t);
  if (need_relay) {
    umx_sub_t tmp_sub = UMX_SUB_INIT;
    tmp_sub.topic = t;
    if (umx_queue_has_data(&tmp_sub)) {
      umx_notify_topic(t);
    }
  }
  return UMX_OK;
}

umx_err_t umx_detach_waker(umx_waker_reg_t *reg) {
  return umx_detach_waker_internal(reg, true);
}

umx_err_t umx_rearm_waker(umx_waker_reg_t *reg) {
  if (!reg || reg->attached == 0u || reg->topic == NULL) {
    return UMX_ERR_INVALID;
  }
  const umx_topic_t *t = reg->topic;
  UMX_ATOMIC_UPTR *wh = umx_topic_waiters_head(t);
  umx_wait_lock(t);
  if (reg->attached == 0u || reg->topic != t) {
    umx_wait_unlock(t);
    return UMX_ERR_INVALID;
  }
  uintptr_t raw = atomic_load_explicit(wh, memory_order_relaxed);
  umx_waker_reg_t *head = (umx_waker_reg_t *)(raw & UMX_WAIT_PTR_MASK);
  reg->signaled = 0u;
  atomic_store_explicit(wh, (uintptr_t)head | UMX_WAIT_ARMED_BIT, memory_order_seq_cst);
  umx_wait_unlock(t);
  return UMX_OK;
}

static void umx_wait_cb(void *ctx) {
  umx_wait_event_signal((umx_wait_event_t *)ctx);
}

umx_err_t umx_wait_internal(const umx_sub_t *sub, int32_t timeout_ms, bool relay_if_competing) {
  if (!sub || !sub->topic || timeout_ms < -1) return UMX_ERR_INVALID;
  if (umx_sub_has_data(sub)) return UMX_OK;
  if (timeout_ms == 0) return UMX_ERR_TIMEOUT;

  struct timespec start_ts;
  if (timeout_ms > 0) clock_gettime(CLOCK_MONOTONIC, &start_ts);

  umx_wait_event_t ev;
  if (!umx_wait_event_init(&ev)) return UMX_ERR_INVALID;

  umx_err_t res = UMX_ERR_TIMEOUT;
  for (;;) {
    int32_t rem_ms = timeout_ms;
    if (timeout_ms > 0) {
      struct timespec now_ts;
      clock_gettime(CLOCK_MONOTONIC, &now_ts);
      int64_t el_ms = ((int64_t)(now_ts.tv_sec - start_ts.tv_sec) * 1000LL) +
                      ((int64_t)(now_ts.tv_nsec - start_ts.tv_nsec) / 1000000LL);
      if (el_ms >= (int64_t)timeout_ms) break;
      rem_ms = (int32_t)((int64_t)timeout_ms - el_ms);
    }
    pthread_mutex_lock(&ev.mtx);
    ev.signaled = false;
    pthread_mutex_unlock(&ev.mtx);

    umx_waker_reg_t reg = UMX_WAKER_REG_INIT;
    umx_err_t ae = umx_attach_waker(sub, umx_wait_cb, &ev, &reg);
    if (ae != UMX_OK) { res = ae; break; }
    if (umx_sub_has_data(sub)) {
      (void)umx_detach_waker_internal(&reg, relay_if_competing);
      res = UMX_OK;
      break;
    }
    bool woken = umx_wait_event_wait(&ev, rem_ms);
    bool has = umx_sub_has_data(sub);
    if (has) {
      (void)umx_detach_waker_internal(&reg, relay_if_competing);
      res = UMX_OK;
      break;
    }
    (void)umx_detach_waker_internal(&reg, true);
    if (umx_sub_has_data(sub)) {
      res = UMX_OK;
      break;
    }
    if (!woken) {
      res = UMX_ERR_TIMEOUT;
      break;
    }
  }
  umx_wait_event_destroy(&ev);
  return res;
}

umx_err_t umx_wait(const umx_sub_t *sub, int32_t timeout_ms) {
  return umx_wait_internal(sub, timeout_ms, true);
}

bool umx_sub_has_data(const umx_sub_t *sub) {
  if (!sub || !sub->topic) return false;
  if (umx_topic_is_state(sub->topic)) return umx_state_has_data(sub);
  return umx_queue_has_data(sub);
}

umx_err_t umx_sub_relocate_internal(umx_sub_t *dst, umx_sub_t *src) {
  if (!dst || !src) return UMX_ERR_INVALID;
  if (dst == src) return UMX_OK;
  if (src->topic == NULL) {
    umx_sub_t z = UMX_SUB_INIT;
    *dst = z;
    return UMX_OK;
  }
  const umx_topic_t *t = src->topic;
  if (atomic_load_explicit(&src->pin, memory_order_acquire) != 0u) {
    return UMX_ERR_BUSY;
  }
  if (umx_topic_is_state(t)) {
    dst->topic = t;
    atomic_init(&dst->cons_pos, atomic_load_explicit(&src->cons_pos, memory_order_relaxed));
    atomic_init(&dst->pin, 0u);
    atomic_init(&dst->dropped_bytes, 0u);
    dst->prev = NULL;
    dst->next = NULL;
    umx_sub_t z = UMX_SUB_INIT;
    *src = z;
    return UMX_OK;
  }
  umx_sub_lock(t);
  if (atomic_load_explicit(&src->pin, memory_order_acquire) != 0u) {
    umx_sub_unlock(t);
    return UMX_ERR_BUSY;
  }
  umx_queue_ram_t *q = (umx_queue_ram_t *)t->ram;
  dst->topic = t;
  atomic_init(&dst->cons_pos, atomic_load_explicit(&src->cons_pos, memory_order_acquire));
  atomic_init(&dst->pin, 0u);
  atomic_init(&dst->dropped_bytes, atomic_load_explicit(&src->dropped_bytes, memory_order_acquire));
  dst->prev = src->prev;
  dst->next = src->next;
  if (src->prev != NULL) {
    src->prev->next = dst;
  } else if (q->subs_head == src) {
    q->subs_head = dst;
  }
  if (src->next != NULL) {
    src->next->prev = dst;
  }
  umx_sub_t z = UMX_SUB_INIT;
  *src = z;
  umx_sub_unlock(t);
  return UMX_OK;
}
