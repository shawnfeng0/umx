#ifndef UMX_OS_POSIX_H
#define UMX_OS_POSIX_H

#if !defined(_POSIX_C_SOURCE) && !defined(__APPLE__) && !defined(__ZEPHYR__) && !defined(__NuttX__)
#define _POSIX_C_SOURCE 200809L
#endif
#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE
#endif

#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <time.h>
#include <unistd.h>

static inline void umx_os_mutex_init_pi(pthread_mutex_t *mtx) {
#if (defined(_POSIX_THREAD_PRIO_INHERIT) || defined(PTHREAD_PRIO_INHERIT)) && !defined(__ZEPHYR__)
  pthread_mutexattr_t attr;
  if (pthread_mutexattr_init(&attr) == 0) {
    int rc = pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_INHERIT);
    if (rc == 0 && pthread_mutex_init(mtx, &attr) == 0) {
      pthread_mutexattr_destroy(&attr);
      return;
    }
    pthread_mutexattr_destroy(&attr);
  }
#endif
  (void)pthread_mutex_init(mtx, NULL);
}

typedef struct umx_wait_event {
  pthread_mutex_t mtx;
  pthread_cond_t  cond;
  bool            signaled;
  bool            use_monotonic;
} umx_wait_event_t;

static inline bool umx_wait_event_init(umx_wait_event_t *ev) {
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

static inline void umx_wait_event_destroy(umx_wait_event_t *ev) {
  pthread_cond_destroy(&ev->cond);
  pthread_mutex_destroy(&ev->mtx);
}

static inline void umx_wait_event_signal(umx_wait_event_t *ev) {
  pthread_mutex_lock(&ev->mtx);
  ev->signaled = true;
  pthread_cond_signal(&ev->cond);
  pthread_mutex_unlock(&ev->mtx);
}

static inline bool umx_wait_event_wait(umx_wait_event_t *ev, int32_t timeout_ms) {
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

#endif
