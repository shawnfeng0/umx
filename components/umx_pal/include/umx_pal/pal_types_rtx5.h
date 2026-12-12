/**
 * @file pal_types_rtx5.h
 * Native storage types for umx_pal on Keil RTX5 (CMSIS-RTOS2).
 *
 * Select with -DUMX_PAL_RTX5=1 and build src/pal_rtx5.cc instead of
 * pal_posix.cc. Control blocks are embedded (user `cb_mem`), so the PAL does
 * zero heap allocation for Mutex / CondVar / WakeEvent / Thread control blocks
 * and works with OS_*_OBJ_MEM = 0 in RTX_Config.h. Kernel objects are created
 * lazily on first use (RTX objects cannot be created before osKernelInitialize,
 * and static C++ objects are constructed before it).
 *
 * The opaque byte arrays are static_assert-checked against the real RTX control
 * block sizes in pal_rtx5.cc.
 */

#pragma once

#include <stdint.h>

#include <atomic>

namespace umx {
namespace pal {
namespace detail {

struct NativeMutexStorage {
  std::atomic<void *> id{nullptr};  ///< osMutexId_t (null until first use)
  alignas(8) uint8_t cb[32];
};

struct NativeSemStorage {
  std::atomic<void *> id{nullptr};  ///< osSemaphoreId_t (null until first use)
  alignas(8) uint8_t cb[32];
};

struct NativeCondVarStorage {
  NativeSemStorage sem;                 ///< wake tokens
  std::atomic<uint32_t> waiters{0u};    ///< waiters not yet claimed by a notify
};

struct NativeWakeStorage {
  NativeSemStorage sem;  ///< binary semaphore (max 1)
};

struct NativeThreadStorage {
  void *id{nullptr};          ///< osThreadId_t
  void *owned_stack{nullptr}; ///< stack allocated via pal::AllocAligned (freed on Join)
  alignas(8) uint8_t cb[96];
};

}  // namespace detail
}  // namespace pal
}  // namespace umx
