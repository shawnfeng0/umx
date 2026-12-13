/**
 * @file waker.h
 * Waker callback / vetted direct-notifier types and dispatcher configuration
 * for UMX (compatible with strict ISO C11 and C++17).
 */

#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <umx/types.h>

#ifndef UMX_DISPATCHER_PRIORITY_DEFAULT
#if defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
#define UMX_DISPATCHER_PRIORITY_DEFAULT 24 /* osPriorityNormal */
#elif defined(UMX_PAL_FREERTOS) && UMX_PAL_FREERTOS
#define UMX_DISPATCHER_PRIORITY_DEFAULT (configMAX_PRIORITIES / 2)
#elif defined(__ZEPHYR__)
#define UMX_DISPATCHER_PRIORITY_DEFAULT 5
#elif defined(__NuttX__) || defined(UMX_RTOS_NUTTX)
#define UMX_DISPATCHER_PRIORITY_DEFAULT 100
#else
#define UMX_DISPATCHER_PRIORITY_DEFAULT 0 /* explicit SCHED_OTHER */
#endif
#endif

#ifndef UMX_DISPATCHER_STACK_BYTES_DEFAULT
#if defined(UMX_PAL_RTX5) && UMX_PAL_RTX5
#define UMX_DISPATCHER_STACK_BYTES_DEFAULT 2048u
#elif defined(__ARM_ARCH_6M__) || defined(__ARM_ARCH_7M__) || \
    defined(__ARM_ARCH_7EM__) || defined(__ARM_ARCH_8M_BASE__) || \
    defined(__ARM_ARCH_8M_MAIN__) || \
    (defined(UMX_SINGLE_CORE_MCU) && UMX_SINGLE_CORE_MCU)
#define UMX_DISPATCHER_STACK_BYTES_DEFAULT 1536u
#else
#define UMX_DISPATCHER_STACK_BYTES_DEFAULT 0u
#endif
#endif

#ifdef __cplusplus
extern "C" {
#endif

typedef enum {
  UMX_DISPATCHER_LAZY = 0,          /**< Auto-start dispatcher thread on first wait/waker */
  UMX_DISPATCHER_EXPLICIT_ONLY = 1, /**< Return UMX_ERR_STATE unless StartDispatcher() called */
  UMX_DISPATCHER_EXTERNAL = 2,      /**< Never spawn dispatcher thread; user calls DrainDispatcher() */
} umx_dispatcher_mode_t;

typedef struct {
  size_t stack_bytes;   /**< 0 => UMX_DISPATCHER_STACK_BYTES_DEFAULT */
  void *stack_buf;      /**< Optional static stack buffer (zero-heap mode) */
  int priority;         /**< Used when has_priority == true */
  bool has_priority;    /**< false => UMX_DISPATCHER_PRIORITY_DEFAULT */
  const char *name;     /**< Optional thread name (NULL => "umx_disp") */
} umx_dispatcher_options_t;

typedef struct {
  uint32_t dispatched_events;
  uint32_t rescan_all_count;
  uint32_t event_overflow_count;
} umx_notify_stats_t;

typedef void (*umx_ready_fn)(void *ctx, void *sub_token);

typedef struct {
  umx_ready_fn priv_on_ready_;
  void *priv_ctx_;
  void *priv_sub_token_;
  uint32_t priv_extra_;
  uint8_t priv_kind_;
} umx_waker_t;

/// Construct a user callback waker (always dispatched on dispatcher context,
/// never called inline on publisher/ISR context).
static inline umx_waker_t umx_waker_callback(umx_ready_fn fn, void *ctx,
                                             void *sub_token) {
  umx_waker_t w;
  w.priv_on_ready_ = fn;
  w.priv_ctx_ = ctx;
  w.priv_sub_token_ = sub_token;
  w.priv_extra_ = 0u;
  w.priv_kind_ = 0u;
  return w;
}

#ifdef __cplusplus
}  // extern "C"

namespace umx {

enum class DispatcherMode : uint8_t {
  kLazy = UMX_DISPATCHER_LAZY,
  kExplicitOnly = UMX_DISPATCHER_EXPLICIT_ONLY,
  kExternal = UMX_DISPATCHER_EXTERNAL,
};

struct DispatcherOptions {
  size_t stack_bytes{0u};
  void *stack_buf{nullptr};
  int priority{UMX_DISPATCHER_PRIORITY_DEFAULT};
  const char *name{nullptr};
};

struct NotifyStats {
  uint32_t dispatched_events{0u};
  uint32_t rescan_all_count{0u};
  uint32_t event_overflow_count{0u};
};

inline umx_waker_t MakeCallbackWaker(umx_ready_fn fn, void *ctx,
                                     void *sub_token = nullptr) noexcept {
  return umx_waker_callback(fn, ctx, sub_token);
}

}  // namespace umx
#endif  // __cplusplus
