/**
 * @file waker_rtos.h
 * Third-party vetted direct waker constructors for RTOS kernel wait primitives
 * (Keil RTX5 CMSIS-RTOS2 and Zephyr RTOS; compatible with ISO C11 and C++17).
 */

#pragma once

#include <umx/waker.h>

#if defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
#include "cmsis_os2.h"
#ifdef __cplusplus
extern "C" {
#endif

static inline umx_waker_t umx_waker_rtx5_sem(osSemaphoreId_t sem) {
  umx_waker_t w;
  w.on_ready = NULL;
  w.ctx = (void *)sem;
  w.sub_token = NULL;
  w.extra = 0u;
  w.adapter_kind = (uint8_t)UMX_WAKER_ADAPTER_RTX5_SEM;
  return w;
}

static inline umx_waker_t umx_waker_rtx5_evflags(osEventFlagsId_t ef,
                                                 uint32_t flags) {
  umx_waker_t w;
  w.on_ready = NULL;
  w.ctx = (void *)ef;
  w.sub_token = NULL;
  w.extra = flags;
  w.adapter_kind = (uint8_t)UMX_WAKER_ADAPTER_RTX5_EVFLAGS;
  return w;
}

#ifdef __cplusplus
}  // extern "C"
#endif
#endif  // UMX_PAL_RTX5

#if defined(__ZEPHYR__)
#include <zephyr/kernel.h>
#ifdef __cplusplus
extern "C" {
#endif

static inline umx_waker_t umx_waker_zephyr_sem(struct k_sem *sem) {
  umx_waker_t w;
  w.on_ready = NULL;
  w.ctx = (void *)sem;
  w.sub_token = NULL;
  w.extra = 0u;
  w.adapter_kind = (uint8_t)UMX_WAKER_ADAPTER_ZEPHYR_SEM;
  return w;
}

static inline umx_waker_t umx_waker_zephyr_poll_signal(
    struct k_poll_signal *sig, int result) {
  umx_waker_t w;
  w.on_ready = NULL;
  w.ctx = (void *)sig;
  w.sub_token = NULL;
  w.extra = (uint32_t)result;
  w.adapter_kind = (uint8_t)UMX_WAKER_ADAPTER_ZEPHYR_POLL;
  return w;
}

#ifdef __cplusplus
}  // extern "C"
#endif
#endif  // __ZEPHYR__
