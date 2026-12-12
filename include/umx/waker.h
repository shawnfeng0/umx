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

#ifdef __cplusplus
#include <umx_pal/pal.h>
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

typedef enum {
  UMX_WAKER_ADAPTER_CALLBACK = 0,      /**< General user callback (runs ONLY on dispatcher thread) */
  UMX_WAKER_ADAPTER_WAKE_EVENT = 1,    /**< Internal umx::pal::WakeEvent* (ISR/publisher direct OK) */
  UMX_WAKER_ADAPTER_POSIX_EVENTFD = 2, /**< Linux eventfd fd (ISR/publisher direct OK) */
  UMX_WAKER_ADAPTER_POSIX_SEM = 3,     /**< POSIX sem_t* (ISR/publisher direct OK) */
  UMX_WAKER_ADAPTER_RTX5_SEM = 4,      /**< Keil RTX5 osSemaphoreId_t (ISR/publisher direct OK) */
  UMX_WAKER_ADAPTER_RTX5_EVFLAGS = 5,  /**< Keil RTX5 osEventFlagsId_t + flags (ISR/publisher direct OK) */
  UMX_WAKER_ADAPTER_ZEPHYR_SEM = 6,    /**< Zephyr struct k_sem* (ISR/publisher direct OK) */
  UMX_WAKER_ADAPTER_ZEPHYR_POLL = 7,   /**< Zephyr struct k_poll_signal* (ISR/publisher direct OK) */
} umx_waker_adapter_kind_t;

typedef struct {
  umx_ready_fn on_ready;
  void *ctx;
  void *sub_token;
  uint32_t extra;
  uint8_t adapter_kind;
} umx_waker_t;

/// Construct a user callback waker (always dispatched on dispatcher context,
/// never called inline on publisher/ISR context).
static inline umx_waker_t umx_waker_callback(umx_ready_fn fn, void *ctx,
                                             void *sub_token) {
  umx_waker_t w;
  w.on_ready = fn;
  w.ctx = ctx;
  w.sub_token = sub_token;
  w.extra = 0u;
  w.adapter_kind = (uint8_t)UMX_WAKER_ADAPTER_CALLBACK;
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

inline umx_waker_t MakeDirectWakeEventWaker(pal::WakeEvent *ev,
                                            void *sub_token = nullptr) noexcept {
  umx_waker_t w{};
  w.on_ready = nullptr;
  w.ctx = ev;
  w.sub_token = sub_token;
  w.extra = 0u;
  w.adapter_kind = static_cast<uint8_t>(UMX_WAKER_ADAPTER_WAKE_EVENT);
  return w;
}

}  // namespace umx
#endif  // __cplusplus
