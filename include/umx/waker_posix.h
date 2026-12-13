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
  w.priv_on_ready_ = NULL;
  w.priv_ctx_ = NULL;
  w.priv_sub_token_ = NULL;
  w.priv_extra_ = (uint32_t)efd;
  w.priv_kind_ = 2u;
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
  w.priv_on_ready_ = NULL;
  w.priv_ctx_ = (void *)sem;
  w.priv_sub_token_ = NULL;
  w.priv_extra_ = 0u;
  w.priv_kind_ = 3u;
  return w;
}

#ifdef __cplusplus
}  // extern "C"
#endif
#endif
