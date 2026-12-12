/**
 * @file pal_rtx5.cc
 * umx_pal implementation for Keil RTX5 (CMSIS-RTOS2), e.g. Cortex-M.
 *
 * ISR rule: only WakeEvent::Signal() is ISR-callable. It uses
 * osSemaphoreRelease(), which RTX5 itself routes to the ISR FIFO when called
 * from an interrupt, so no FromISR variant / IPSR check is needed here.
 * Everything else is thread-context only.
 */

#include <umx_pal/pal.h>

#include <stdlib.h>
#include <string.h>

#include <atomic>

#include "cmsis_os2.h"
#include "rtx_os.h"

namespace umx {
namespace pal {

static_assert(sizeof(detail::NativeMutexStorage::cb) >= sizeof(osRtxMutex_t),
              "mutex cb too small");
static_assert(sizeof(detail::NativeSemStorage::cb) >= sizeof(osRtxSemaphore_t),
              "semaphore cb too small");
static_assert(sizeof(detail::NativeThreadStorage::cb) >= sizeof(osRtxThread_t),
              "thread cb too small");

namespace {

std::atomic<ClockFn> g_clock_hook{nullptr};
std::atomic<AllocFn> g_alloc_fn{nullptr};
std::atomic<FreeFn> g_free_fn{nullptr};

constexpr uint32_t kDefaultStackBytes = 2048u;
constexpr uint32_t kMaxWaitSliceTicks = 0x7FFFFFFFu;

uint32_t TickFreq() noexcept {
  const uint32_t f = osKernelGetTickFreq();
  return f == 0u ? 1000u : f;
}

/// Serialize lazy object creation without a mutex: on a single core,
/// osKernelLock() is a scheduler lock. Before kernel start it fails and we are
/// single-context anyway.
class CreateGuard {
 public:
  CreateGuard() noexcept : prev_(osKernelLock()) {}
  ~CreateGuard() noexcept {
    if (prev_ >= 0) {
      (void)osKernelRestoreLock(prev_);
    }
  }
  CreateGuard(const CreateGuard &) = delete;
  CreateGuard &operator=(const CreateGuard &) = delete;

 private:
  int32_t prev_;
};

osMutexId_t EnsureMutex(detail::NativeMutexStorage &s) noexcept {
  void *id = s.id.load(std::memory_order_acquire);
  if (id != nullptr) {
    return static_cast<osMutexId_t>(id);
  }
  CreateGuard g;
  id = s.id.load(std::memory_order_acquire);
  if (id == nullptr) {
    osMutexAttr_t attr = {};
    attr.attr_bits = osMutexPrioInherit;
    attr.cb_mem = s.cb;
    attr.cb_size = sizeof(s.cb);
    id = osMutexNew(&attr);
    if (id != nullptr) {
      s.id.store(id, std::memory_order_release);
    }
  }
  return static_cast<osMutexId_t>(id);
}

osSemaphoreId_t EnsureSem(detail::NativeSemStorage &s, uint32_t max_count,
                          bool *created = nullptr) noexcept {
  void *id = s.id.load(std::memory_order_acquire);
  if (id != nullptr) {
    return static_cast<osSemaphoreId_t>(id);
  }
  CreateGuard g;
  id = s.id.load(std::memory_order_acquire);
  if (id == nullptr) {
    osSemaphoreAttr_t attr = {};
    attr.cb_mem = s.cb;
    attr.cb_size = sizeof(s.cb);
    id = osSemaphoreNew(max_count, 0u, &attr);
    if (id != nullptr) {
      s.id.store(id, std::memory_order_seq_cst);
      if (created != nullptr) {
        *created = true;
      }
    }
  }
  return static_cast<osSemaphoreId_t>(id);
}

uint32_t NsToTicksCeil(uint64_t ns) noexcept {
  const uint64_t hz = TickFreq();
  const uint64_t ticks = (ns / kNsPerSec) * hz +
                         ((ns % kNsPerSec) * hz + kNsPerSec - 1u) / kNsPerSec;
  return ticks > kMaxWaitSliceTicks ? kMaxWaitSliceTicks
                                    : static_cast<uint32_t>(ticks);
}

// Extend the 32-bit RTX tick to 64 bits using only 32-bit atomics.
std::atomic<uint32_t> g_last_tick{0u};
std::atomic<uint32_t> g_tick_wraps{0u};

uint64_t NativeMonotonicTimeNs() noexcept {
  uint32_t wraps = g_tick_wraps.load(std::memory_order_acquire);
  const uint32_t tick = osKernelGetTickCount();
  uint32_t last = g_last_tick.load(std::memory_order_acquire);
  if (tick < last) {
    if (g_last_tick.compare_exchange_strong(last, tick,
                                            std::memory_order_acq_rel)) {
      wraps = g_tick_wraps.fetch_add(1u, std::memory_order_acq_rel) + 1u;
    } else {
      wraps = g_tick_wraps.load(std::memory_order_acquire);
    }
  } else if (tick > last) {
    (void)g_last_tick.compare_exchange_strong(last, tick,
                                              std::memory_order_acq_rel);
  }
  const uint64_t ticks = (static_cast<uint64_t>(wraps) << 32) | tick;
  const uint64_t hz = TickFreq();
  return (ticks / hz) * kNsPerSec + ((ticks % hz) * kNsPerSec) / hz;
}

}  // namespace

// ============================================================================
// Thread & Clock
// ============================================================================

void ThreadYield() noexcept { (void)osThreadYield(); }

uint64_t CurrentThreadId() noexcept {
  const uintptr_t id = reinterpret_cast<uintptr_t>(osThreadGetId());
  return id == 0u ? 1u : static_cast<uint64_t>(id);
}

void *Thread::RunEntry(void *raw) noexcept {
  auto *arg = static_cast<TrampolineArg *>(raw);
  if (arg && arg->fn) {
    arg->fn(arg->ctx);
  }
  return nullptr;
}

bool Thread::Start(ThreadEntryFn fn, void *ctx,
                   const ThreadOptions &opts) noexcept {
  if (!fn || started_) {
    return false;
  }
  arg_.fn = fn;
  arg_.ctx = ctx;
  arg_.name[0] = '\0';
  if (opts.name && opts.name[0] != '\0') {
    size_t i = 0u;
    for (; i < sizeof(arg_.name) - 1u && opts.name[i] != '\0'; ++i) {
      arg_.name[i] = opts.name[i];
    }
    arg_.name[i] = '\0';
  }

  uint32_t stack_bytes = static_cast<uint32_t>(opts.stack_bytes);
  void *stack = opts.stack_buf;
  storage_.owned_stack = nullptr;
  if (stack == nullptr || stack_bytes == 0u) {
    if (stack_bytes == 0u) {
      stack_bytes = kDefaultStackBytes;
    }
    stack = AllocAligned(stack_bytes, 8u);
    if (stack == nullptr) {
      return false;
    }
    storage_.owned_stack = stack;
  }

  osThreadAttr_t attr = {};
  attr.name = arg_.name[0] != '\0' ? arg_.name : nullptr;
  attr.attr_bits = osThreadJoinable;
  attr.cb_mem = storage_.cb;
  attr.cb_size = sizeof(storage_.cb);
  attr.stack_mem = stack;
  attr.stack_size = stack_bytes;
  static_assert(osPriorityNormal == 24,
                "UMX_DISPATCHER_PRIORITY_DEFAULT assumes osPriorityNormal == 24");
  int prio = osPriorityNormal;
  if (opts.explicit_sched) {
    prio = opts.priority;
    if (prio < osPriorityLow) prio = osPriorityLow;
    if (prio > osPriorityRealtime7) prio = osPriorityRealtime7;
  } else if (opts.priority > 0) {
    prio = osPriorityNormal + opts.priority * 8;
    if (prio > osPriorityRealtime7) prio = osPriorityRealtime7;
  }
  attr.priority = static_cast<osPriority_t>(prio);

  auto tramp = [](void *raw) { (void)Thread::RunEntry(raw); };
  storage_.id = osThreadNew(tramp, &arg_, &attr);
  if (storage_.id == nullptr) {
    if (storage_.owned_stack) {
      FreeAligned(storage_.owned_stack);
      storage_.owned_stack = nullptr;
    }
    return false;
  }
  started_ = true;
  return true;
}

void Thread::Join() noexcept {
  if (started_) {
    (void)osThreadJoin(static_cast<osThreadId_t>(storage_.id));
    if (storage_.owned_stack) {
      FreeAligned(storage_.owned_stack);
      storage_.owned_stack = nullptr;
    }
    storage_.id = nullptr;
    started_ = false;
  }
}

void SetClockHook(ClockFn fn) noexcept {
  g_clock_hook.store(fn, std::memory_order_release);
}

bool HasClockHook() noexcept {
  return g_clock_hook.load(std::memory_order_acquire) != nullptr;
}

uint64_t MonotonicTimeNs() noexcept {
  const ClockFn hook = g_clock_hook.load(std::memory_order_acquire);
  if (UMX_UNLIKELY(hook != nullptr)) {
    return hook();
  }
  return NativeMonotonicTimeNs();
}

// ============================================================================
// Mutex (priority-inheriting RTX mutex; created lazily)
// ============================================================================

Mutex::Mutex() noexcept {}

Mutex::~Mutex() noexcept {
  void *id = storage_.id.load(std::memory_order_acquire);
  if (id != nullptr) {
    (void)osMutexDelete(static_cast<osMutexId_t>(id));
  }
}

void Mutex::Lock() noexcept {
  const osMutexId_t id = EnsureMutex(storage_);
  if (id != nullptr) {
    (void)osMutexAcquire(id, osWaitForever);
  }
}

void Mutex::Unlock() noexcept {
  const osMutexId_t id = EnsureMutex(storage_);
  if (id != nullptr) {
    (void)osMutexRelease(id);
  }
}

bool Mutex::TryLock() noexcept {
  const osMutexId_t id = EnsureMutex(storage_);
  return id == nullptr ? true : (osMutexAcquire(id, 0u) == osOK);
}

// ============================================================================
// CondVar (waiter-count + counting semaphore; tokens are anonymous)
// ============================================================================

CondVar::CondVar() noexcept {}

CondVar::~CondVar() noexcept {
  void *id = storage_.sem.id.load(std::memory_order_acquire);
  if (id != nullptr) {
    (void)osSemaphoreDelete(static_cast<osSemaphoreId_t>(id));
  }
}

void CondVar::NotifyOne() noexcept {
  uint32_t w = storage_.waiters.load(std::memory_order_seq_cst);
  while (w != 0u) {
    if (storage_.waiters.compare_exchange_weak(w, w - 1u,
                                               std::memory_order_seq_cst)) {
      const osSemaphoreId_t sem = EnsureSem(storage_.sem, 0xFFFFu);
      if (sem != nullptr) {
        (void)osSemaphoreRelease(sem);
      }
      return;
    }
  }
}

void CondVar::NotifyAll() noexcept {
  uint32_t w = storage_.waiters.exchange(0u, std::memory_order_seq_cst);
  if (w == 0u) {
    return;
  }
  const osSemaphoreId_t sem = EnsureSem(storage_.sem, 0xFFFFu);
  while (w-- != 0u) {
    if (sem != nullptr) {
      (void)osSemaphoreRelease(sem);
    }
  }
}

void CondVar::Wait(Mutex &mu) noexcept { (void)WaitUntilNs(mu, UINT64_MAX); }

bool CondVar::WaitForNs(Mutex &mu, uint64_t timeout_ns) noexcept {
  const uint64_t now = MonotonicTimeNs();
  const uint64_t deadline =
      (UINT64_MAX - now < timeout_ns) ? UINT64_MAX : (now + timeout_ns);
  return WaitUntilNs(mu, deadline);
}

bool CondVar::WaitUntilNs(Mutex &mu, uint64_t deadline_ns) noexcept {
  const osSemaphoreId_t sem = EnsureSem(storage_.sem, 0xFFFFu);
  if (sem == nullptr) {
    return false;
  }
  const ClockFn hook = g_clock_hook.load(std::memory_order_acquire);
  const bool forever = (deadline_ns == UINT64_MAX) && hook == nullptr;

  uint32_t ticks = osWaitForever;
  if (!forever) {
    const uint64_t now = (hook != nullptr) ? hook() : NativeMonotonicTimeNs();
    if (now >= deadline_ns) {
      return false;
    }
    // Sim-time mode: poll in 1-tick slices so a moving virtual clock is seen.
    ticks = (hook != nullptr) ? 1u : NsToTicksCeil(deadline_ns - now) + 1u;
  }

  storage_.waiters.fetch_add(1u, std::memory_order_seq_cst);
  mu.Unlock();
  const osStatus_t st = osSemaphoreAcquire(sem, ticks);
  mu.Lock();
  if (st == osOK) {
    return hook != nullptr ? (hook() < deadline_ns) : true;
  }
  // Timed out: retract our registration. If a notifier already claimed us
  // (waiters==0) its token is on the way - consume it and report "notified".
  uint32_t w = storage_.waiters.load(std::memory_order_seq_cst);
  while (w != 0u) {
    if (storage_.waiters.compare_exchange_weak(w, w - 1u,
                                               std::memory_order_seq_cst)) {
      return hook != nullptr ? (hook() < deadline_ns) : false;
    }
  }
  (void)osSemaphoreAcquire(sem, osWaitForever);
  return true;
}

// ============================================================================
// WakeEvent (ISR-callable Signal via osSemaphoreRelease)
// ============================================================================

WakeEvent::WakeEvent() noexcept {}

WakeEvent::~WakeEvent() noexcept {
  void *id = storage_.sem.id.load(std::memory_order_acquire);
  if (id != nullptr) {
    (void)osSemaphoreDelete(static_cast<osSemaphoreId_t>(id));
  }
}

void WakeEvent::Signal() noexcept {
  // ISR-safe: no creation, no locks. If the semaphore does not exist yet, the
  // pending_ flag alone carries the wakeup; the consumer realigns on create.
  if (pending_.exchange(1u, std::memory_order_seq_cst) == 0u) {
    void *id = storage_.sem.id.load(std::memory_order_seq_cst);
    if (id != nullptr) {
      (void)osSemaphoreRelease(static_cast<osSemaphoreId_t>(id));
    }
  }
}

bool WakeEvent::TryWait() noexcept {
  bool created = false;
  const osSemaphoreId_t sem = EnsureSem(storage_.sem, 1u, &created);
  if (sem == nullptr) {
    return false;
  }
  if (created && pending_.load(std::memory_order_seq_cst) != 0u) {
    (void)osSemaphoreRelease(sem);  // Signal() ran before creation
  }
  if (osSemaphoreAcquire(sem, 0u) != osOK) {
    return false;
  }
  (void)pending_.exchange(0u, std::memory_order_seq_cst);
  return true;
}

bool WakeEvent::AcquireBlocking(uint64_t timeout_ns, bool forever) noexcept {
  bool created = false;
  const osSemaphoreId_t sem = EnsureSem(storage_.sem, 1u, &created);
  if (sem == nullptr) {
    return false;
  }
  if (created && pending_.load(std::memory_order_seq_cst) != 0u) {
    (void)osSemaphoreRelease(sem);
  }
  const uint32_t ticks = forever ? osWaitForever : NsToTicksCeil(timeout_ns) + 1u;
  if (osSemaphoreAcquire(sem, ticks) != osOK) {
    return false;
  }
  (void)pending_.exchange(0u, std::memory_order_seq_cst);
  return true;
}

void WakeEvent::Wait() noexcept { (void)AcquireBlocking(0u, true); }

bool WakeEvent::WaitForNs(uint64_t timeout_ns) noexcept {
  return AcquireBlocking(timeout_ns, false);
}

// ============================================================================
// Allocator
// ============================================================================

bool SetAllocator(AllocFn alloc_fn, FreeFn free_fn) noexcept {
  if ((alloc_fn == nullptr) != (free_fn == nullptr)) {
    return false;
  }
  g_alloc_fn.store(alloc_fn, std::memory_order_release);
  g_free_fn.store(free_fn, std::memory_order_release);
  return true;
}

void *Alloc(size_t size) noexcept {
  if (size == 0) {
    return nullptr;
  }
  const AllocFn fn = g_alloc_fn.load(std::memory_order_acquire);
  return fn ? fn(size) : ::malloc(size);
}

void Free(void *ptr) noexcept {
  if (!ptr) {
    return;
  }
  const FreeFn fn = g_free_fn.load(std::memory_order_acquire);
  if (fn) {
    fn(ptr);
  } else {
    ::free(ptr);
  }
}

void *AllocAligned(size_t size, size_t alignment) noexcept {
  if (size == 0 || alignment == 0 || (alignment & (alignment - 1)) != 0) {
    return nullptr;
  }
  if (alignment < sizeof(void *)) {
    alignment = sizeof(void *);
  }
  const size_t overhead = alignment - 1 + sizeof(void *);
  if (size > SIZE_MAX - overhead) {
    return nullptr;
  }
  void *raw = Alloc(size + overhead);
  if (!raw) {
    return nullptr;
  }
  const uintptr_t raw_addr = reinterpret_cast<uintptr_t>(raw) + sizeof(void *);
  const uintptr_t aligned_addr =
      (raw_addr + (alignment - 1)) & ~static_cast<uintptr_t>(alignment - 1);
  reinterpret_cast<void **>(aligned_addr)[-1] = raw;
  return reinterpret_cast<void *>(aligned_addr);
}

void FreeAligned(void *aligned_ptr) noexcept {
  if (!aligned_ptr) {
    return;
  }
  void *raw = reinterpret_cast<void **>(aligned_ptr)[-1];
  Free(raw);
}

}  // namespace pal
}  // namespace umx
