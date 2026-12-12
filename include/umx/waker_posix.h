/**
 * @file waker_posix.h
 * Third-party vetted direct waker constructors for POSIX / Linux wait primitives
 * (compatible with strict ISO C11 and C++17).
 */

#pragma once

#include <umx/waker.h>

#if defined(__linux__)
#ifdef __cplusplus
extern "C" {
#endif

static inline umx_waker_t umx_waker_eventfd(int efd) {
  umx_waker_t w;
  w.on_ready = NULL;
  w.ctx = NULL;
  w.sub_token = NULL;
  w.extra = (uint32_t)efd;
  w.adapter_kind = (uint8_t)UMX_WAKER_ADAPTER_POSIX_EVENTFD;
  return w;
}

#ifdef __cplusplus
}  // extern "C"
#endif
#endif  // defined(__linux__)

#if (defined(__unix__) || defined(__ZEPHYR__) || defined(__NuttX__)) && \
    !defined(__APPLE__) && !(defined(UMX_PAL_RTX5) && UMX_PAL_RTX5)
#include <semaphore.h>
#ifdef __cplusplus
extern "C" {
#endif

static inline umx_waker_t umx_waker_posix_sem(sem_t *sem) {
  umx_waker_t w;
  w.on_ready = NULL;
  w.ctx = (void *)sem;
  w.sub_token = NULL;
  w.extra = 0u;
  w.adapter_kind = (uint8_t)UMX_WAKER_ADAPTER_POSIX_SEM;
  return w;
}

#ifdef __cplusplus
}  // extern "C"
#endif
#endif
