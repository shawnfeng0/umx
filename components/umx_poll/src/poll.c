#if !defined(_POSIX_C_SOURCE) && !defined(__APPLE__) && !defined(__ZEPHYR__) && !defined(__NuttX__)
#define _POSIX_C_SOURCE 200809L
#endif
#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE
#endif

#include <umx_poll/poll.h>

#include <errno.h>
#include <pthread.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

typedef struct umx_poll_event {
  pthread_mutex_t mtx;
  pthread_cond_t  cond;
  bool            signaled;
  bool            use_monotonic;
} umx_poll_event_t;

_Static_assert(sizeof(umx_poll_event_t) <= UMX_POLL_EVENT_STORAGE_BYTES,
               "UMX_POLL_EVENT_STORAGE_BYTES too small for umx_poll_event_t");

static bool poll_event_init(umx_poll_event_t *ev) {
  ev->signaled = false;
  ev->use_monotonic = false;
  if (pthread_mutex_init(&ev->mtx, NULL) != 0) return false;
#if !defined(__APPLE__)
  pthread_condattr_t attr;
  if (pthread_condattr_init(&attr) == 0) {
    if (pthread_condattr_setclock(&attr, CLOCK_MONOTONIC) == 0) {
      int rc = pthread_cond_init(&ev->cond, &attr);
      pthread_condattr_destroy(&attr);
      if (rc == 0) {
        ev->use_monotonic = true;
        return true;
      }
    } else {
      pthread_condattr_destroy(&attr);
    }
  }
#endif
  if (pthread_cond_init(&ev->cond, NULL) == 0) return true;
  pthread_mutex_destroy(&ev->mtx);
  return false;
}

static void poll_event_destroy(umx_poll_event_t *ev) {
  pthread_cond_destroy(&ev->cond);
  pthread_mutex_destroy(&ev->mtx);
}

static void poll_wake_cb(void *ctx) {
  umx_poll_event_t *ev = (umx_poll_event_t *)ctx;
  pthread_mutex_lock(&ev->mtx);
  ev->signaled = true;
  pthread_cond_signal(&ev->cond);
  pthread_mutex_unlock(&ev->mtx);
}

static bool poll_event_wait(umx_poll_event_t *ev, int32_t timeout_ms) {
  struct timespec start_ts;
  struct timespec deadline;
  bool has_deadline = (timeout_ms > 0);
  if (has_deadline) {
#if defined(__APPLE__)
    clock_gettime(CLOCK_MONOTONIC, &start_ts);
#else
    clock_gettime(ev->use_monotonic ? CLOCK_MONOTONIC : CLOCK_REALTIME, &start_ts);
#endif
    int64_t add_ns = (int64_t)timeout_ms * 1000000LL;
    deadline.tv_sec = start_ts.tv_sec + (time_t)(add_ns / 1000000000LL);
    deadline.tv_nsec = start_ts.tv_nsec + (long)(add_ns % 1000000000LL);
    if (deadline.tv_nsec >= 1000000000L) {
      deadline.tv_sec += 1;
      deadline.tv_nsec -= 1000000000L;
    }
  }
  pthread_mutex_lock(&ev->mtx);
  while (!ev->signaled) {
    if (timeout_ms == 0) break;
    int rc;
    if (!has_deadline) {
      rc = pthread_cond_wait(&ev->cond, &ev->mtx);
    } else {
#if defined(__APPLE__)
      struct timespec now_ts;
      clock_gettime(CLOCK_MONOTONIC, &now_ts);
      int64_t rem_ns = ((int64_t)(deadline.tv_sec - now_ts.tv_sec) * 1000000000LL) +
                       (int64_t)(deadline.tv_nsec - now_ts.tv_nsec);
      if (rem_ns <= 0) break;
      struct timespec rel = { (time_t)(rem_ns / 1000000000LL), (long)(rem_ns % 1000000000LL) };
      rc = pthread_cond_timedwait_relative_np(&ev->cond, &ev->mtx, &rel);
#else
      rc = pthread_cond_timedwait(&ev->cond, &ev->mtx, &deadline);
#endif
    }
    if (rc == ETIMEDOUT) break;
    if (rc != 0 && rc != EINTR) break;
  }
  bool ok = ev->signaled;
  pthread_mutex_unlock(&ev->mtx);
  return ok;
}

static size_t poll_scan_items(umx_poll_item_t *items, size_t count, size_t start, size_t *out_first) {
  size_t ready = 0u;
  size_t first = 0u;
  for (size_t k = 0u; k < count; ++k) {
    size_t idx = (start + k) % count;
    if (umx_sub_has_data(items[idx].sub)) {
      items[idx].ready = true;
      if (ready == 0u) first = idx;
      ++ready;
    } else {
      items[idx].ready = false;
    }
  }
  if (out_first != NULL) *out_first = first;
  return ready;
}

umx_err_t umx_waitset_init(umx_waitset_t *ws) {
  if (ws == NULL) return UMX_ERR_INVALID;
  memset(ws, 0, sizeof(*ws));
  umx_poll_event_t *ev = (umx_poll_event_t *)(void *)ws->_ev;
  if (!poll_event_init(ev)) return UMX_ERR_INVALID;
  ws->cursor = 0u;
  ws->initialized = 1u;
  return UMX_OK;
}

umx_err_t umx_waitset_destroy(umx_waitset_t *ws) {
  if (ws == NULL || ws->initialized == 0u) return UMX_OK;
  umx_poll_event_t *ev = (umx_poll_event_t *)(void *)ws->_ev;
  poll_event_destroy(ev);
  ws->initialized = 0u;
  ws->cursor = 0u;
  return UMX_OK;
}

umx_err_t umx_wait_any(umx_waitset_t *ws, umx_poll_item_t *items,
                       size_t count, int32_t timeout_ms, size_t *out_ready) {
  if (out_ready != NULL) *out_ready = 0u;
  if (items == NULL || count == 0u || timeout_ms < -1 || (ws != NULL && ws->initialized == 0u)) {
    return UMX_ERR_INVALID;
  }

  for (size_t i = 0u; i < count; ++i) items[i].ready = false;

  size_t start = (ws != NULL) ? (ws->cursor % count) : 0u;
  size_t first_ready = 0u;
  size_t ready_cnt = poll_scan_items(items, count, start, &first_ready);
  if (ready_cnt > 0u) {
    if (out_ready != NULL) *out_ready = ready_cnt;
    if (ws != NULL) ws->cursor = (first_ready + 1u) % count;
    return UMX_OK;
  }
  if (timeout_ms == 0) return UMX_ERR_TIMEOUT;

  umx_poll_event_t local_ev;
  umx_poll_event_t *ev = (ws != NULL) ? (umx_poll_event_t *)(void *)ws->_ev : &local_ev;
  if (ws == NULL && !poll_event_init(&local_ev)) return UMX_ERR_INVALID;

  struct timespec start_ts;
  if (timeout_ms > 0) clock_gettime(CLOCK_MONOTONIC, &start_ts);

  umx_err_t res = UMX_ERR_TIMEOUT;
  for (;;) {
    int32_t rem_ms = timeout_ms;
    if (timeout_ms > 0) {
      struct timespec now_ts;
      clock_gettime(CLOCK_MONOTONIC, &now_ts);
      int64_t el_ns = ((int64_t)(now_ts.tv_sec - start_ts.tv_sec) * 1000000000LL) +
                      (int64_t)(now_ts.tv_nsec - start_ts.tv_nsec);
      int64_t el_ms = (el_ns > 0) ? (el_ns / 1000000LL) : 0LL;
      if (el_ms >= (int64_t)timeout_ms) break;
      rem_ms = (int32_t)((int64_t)timeout_ms - el_ms);
    }

    pthread_mutex_lock(&ev->mtx);
    ev->signaled = false;
    pthread_mutex_unlock(&ev->mtx);

    umx_err_t ae = UMX_OK;
    size_t attached_cnt = 0u;
    for (size_t i = 0u; i < count; ++i) {
      umx_waker_reg_t z = UMX_WAKER_REG_INIT;
      items[i]._reg = z;
      ae = umx_attach_waker(items[i].sub, poll_wake_cb, ev, &items[i]._reg);
      if (ae != UMX_OK) break;
      ++attached_cnt;
    }
    if (ae != UMX_OK) {
      for (size_t j = 0u; j < attached_cnt; ++j) (void)umx_detach_waker(&items[j]._reg);
      res = ae;
      break;
    }

    start = (ws != NULL) ? (ws->cursor % count) : 0u;
    ready_cnt = poll_scan_items(items, count, start, &first_ready);
    if (ready_cnt > 0u) {
      for (size_t i = 0u; i < count; ++i) (void)umx_detach_waker(&items[i]._reg);
      if (out_ready != NULL) *out_ready = ready_cnt;
      if (ws != NULL) ws->cursor = (first_ready + 1u) % count;
      res = UMX_OK;
      break;
    }

    bool woken = poll_event_wait(ev, rem_ms);
    for (size_t i = 0u; i < count; ++i) (void)umx_detach_waker(&items[i]._reg);

    start = (ws != NULL) ? (ws->cursor % count) : 0u;
    ready_cnt = poll_scan_items(items, count, start, &first_ready);
    if (ready_cnt > 0u) {
      if (out_ready != NULL) *out_ready = ready_cnt;
      if (ws != NULL) ws->cursor = (first_ready + 1u) % count;
      res = UMX_OK;
      break;
    }
    if (!woken) {
      res = UMX_ERR_TIMEOUT;
      break;
    }
  }

  if (ws == NULL) poll_event_destroy(&local_ev);
  return res;
}
