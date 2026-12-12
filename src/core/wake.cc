#include <umx/detail/wake.h>

#include <climits>
#include <cstdint>
#include <new>

#include <umx/detail/dispatcher.h>
#include <umx/waker.h>
#include <umx_pal/pal.h>

namespace umx {
namespace detail {

namespace {

constexpr uint64_t kSimClockMaxWaitSliceNs = 1000000ULL;

#if defined(UMX_SINGLE_CORE_MCU) && UMX_SINGLE_CORE_MCU
constexpr size_t kInlineWaitNodes = 4u;
#else
constexpr size_t kInlineWaitNodes = 8u;
#endif

uint64_t ComputeDeadlineNs(int64_t timeout_ns) noexcept {
  if (timeout_ns <= 0) {
    return 0u;
  }
  const uint64_t now = pal::MonotonicTimeNs();
  const uint64_t delta = static_cast<uint64_t>(timeout_ns);
  if (delta > (UINT64_MAX - now)) {
    return UINT64_MAX;
  }
  return now + delta;
}

bool ComputeWaitSliceNs(int64_t timeout_ns, uint64_t deadline_ns,
                        uint64_t *out_slice_ns, bool *out_infinite) noexcept {
  if (timeout_ns == 0) {
    *out_infinite = false;
    *out_slice_ns = 0u;
    return false;
  }
  if (timeout_ns > 0) {
    const uint64_t now = pal::MonotonicTimeNs();
    if (now >= deadline_ns) {
      *out_infinite = false;
      *out_slice_ns = 0u;
      return false;
    }
    uint64_t rem = deadline_ns - now;
    if (pal::HasClockHook() && rem > kSimClockMaxWaitSliceNs) {
      rem = kSimClockMaxWaitSliceNs;
    }
    if (rem > static_cast<uint64_t>(INT64_MAX)) {
      rem = static_cast<uint64_t>(INT64_MAX);
    }
    *out_infinite = false;
    *out_slice_ns = rem;
    return true;
  }
  if (pal::HasClockHook()) {
    *out_infinite = false;
    *out_slice_ns = kSimClockMaxWaitSliceNs;
    return true;
  }
  *out_infinite = true;
  *out_slice_ns = 0u;
  return true;
}

void WaitOneSlice(pal::WakeEvent &ev, bool infinite, uint64_t slice_ns) noexcept {
  if (infinite) {
    ev.Wait();
  } else {
    (void)ev.WaitForNs(slice_ns);
  }
}

void DrainWakeEvent(pal::WakeEvent &ev) noexcept { (void)ev.TryWait(); }

struct SingleWatcherGuard {
  NotifyHub *hub{nullptr};
  WatcherNode *node{nullptr};
  bool registered{false};

  ~SingleWatcherGuard() noexcept {
    if (registered && hub && node) {
      hub->UnregisterWatcher(node);
    }
  }
};

struct MultiWatcherGuard {
  const WaitChannelItem *items{nullptr};
  WatcherNode *nodes{nullptr};
  size_t registered_count{0u};
  bool heap_allocated{false};

  ~MultiWatcherGuard() noexcept {
    if (nodes && items) {
      for (size_t i = registered_count; i > 0u; --i) {
        const size_t idx = i - 1u;
        NotifyHub *hub = ResolveHubForHot(items[idx].hot);
        if (hub) {
          hub->UnregisterWatcher(&nodes[idx]);
        }
        if (heap_allocated) {
          nodes[idx].~WatcherNode();
        }
      }
      if (heap_allocated) {
        pal::FreeAligned(nodes);
      }
    }
  }
};

}  // namespace

void NotifyChannel(ChannelHotHeader *hot, bool /*shared*/) noexcept {
  if (!hot) {
    return;
  }
  NotifyHotHeader(hot);
}

umx_err WaitChannelBell(ChannelHotHeader *hot, bool (*pred)(void *ctx), void *ctx,
                        int64_t timeout_ns, const WakeOptions &opts,
                        const std::atomic<bool> *cancel) noexcept {
  (void)opts;
  if (!hot || !pred) {
    return UMX_ERR_INVALID;
  }
  if (cancel && cancel->load(std::memory_order_acquire)) {
    return UMX_ERR_CANCELED;
  }
  if (pred(ctx)) {
    return UMX_OK;
  }
  if (timeout_ns == 0) {
    return UMX_ERR_TIMEOUT;
  }

  NotifyHub *hub = ResolveHubForHot(hot);
  if (!hub) {
    return UMX_ERR_INVALID;
  }

  const uint64_t deadline_ns = ComputeDeadlineNs(timeout_ns);

  // Declare WakeEvent BEFORE SingleWatcherGuard so the watcher is always
  // unregistered before WakeEvent destructs.
  pal::WakeEvent ev;
  WatcherNode node{};
  SingleWatcherGuard guard{hub, &node, false};

  const umx_waker_t waker = MakeDirectWakeEventWaker(&ev);
  const umx_err reg_rc = hub->RegisterWatcher(hot, &node, waker, /*wake_on_add=*/true);
  if (reg_rc != UMX_OK) {
    return reg_rc;
  }
  guard.registered = true;

  for (;;) {
    DrainWakeEvent(ev);
    if (cancel && cancel->load(std::memory_order_acquire)) {
      return UMX_ERR_CANCELED;
    }
    if (pred(ctx)) {
      return UMX_OK;
    }
    if (hub->NeedLazyRetry()) {
      const umx_err retry_rc =
          hub->StartDispatcher(nullptr, /*wait_if_starting=*/false);
      if (retry_rc != UMX_OK) {
        return retry_rc;
      }
      continue;
    }

    uint64_t slice_ns = 0u;
    bool infinite = false;
    if (!ComputeWaitSliceNs(timeout_ns, deadline_ns, &slice_ns, &infinite)) {
      return UMX_ERR_TIMEOUT;
    }
    WaitOneSlice(ev, infinite, slice_ns);
  }
}

umx_err WaitAnyChannel(const WaitChannelItem *items, size_t count,
                       int64_t timeout_ns, size_t *out_ready_idx,
                       const std::atomic<bool> *cancel) noexcept {
  if (count == 0u || count > kMaxWaitAnyChannels || !items) {
    return UMX_ERR_INVALID;
  }
  for (size_t i = 0u; i < count; ++i) {
    if (!items[i].hot || !items[i].pred) {
      return UMX_ERR_INVALID;
    }
  }
  if (cancel && cancel->load(std::memory_order_acquire)) {
    return UMX_ERR_CANCELED;
  }
  for (size_t i = 0u; i < count; ++i) {
    if (items[i].pred(items[i].ctx)) {
      if (out_ready_idx) {
        *out_ready_idx = i;
      }
      return UMX_OK;
    }
  }
  if (timeout_ns == 0) {
    return UMX_ERR_TIMEOUT;
  }

  const uint64_t deadline_ns = ComputeDeadlineNs(timeout_ns);

  // Declare WakeEvent BEFORE MultiWatcherGuard so all watchers unregister before
  // WakeEvent destructs.
  pal::WakeEvent ev;
  WatcherNode inline_nodes[kInlineWaitNodes]{};
  WatcherNode *nodes = inline_nodes;
  bool heap_allocated = false;
  if (count > kInlineWaitNodes) {
    void *raw = pal::AllocAligned(count * sizeof(WatcherNode),
                                  alignof(WatcherNode));
    if (!raw) {
      return UMX_ERR_NO_MEM;
    }
    nodes = static_cast<WatcherNode *>(raw);
    for (size_t i = 0u; i < count; ++i) {
      ::new (&nodes[i]) WatcherNode{};
    }
    heap_allocated = true;
  }

  MultiWatcherGuard guard{items, nodes, 0u, heap_allocated};
  const umx_waker_t waker = MakeDirectWakeEventWaker(&ev);

  for (size_t i = 0u; i < count; ++i) {
    NotifyHub *hub = ResolveHubForHot(items[i].hot);
    if (!hub) {
      // If a failure occurred while heap_allocated, ensure remaining un-registered
      // placement-new objects are still destroyed cleanly on return.
      if (heap_allocated) {
        for (size_t j = i; j < count; ++j) {
          nodes[j].~WatcherNode();
        }
      }
      return UMX_ERR_INVALID;
    }
    const umx_err rc =
        hub->RegisterWatcher(items[i].hot, &nodes[i], waker, /*wake_on_add=*/true);
    if (rc != UMX_OK) {
      if (heap_allocated) {
        for (size_t j = i; j < count; ++j) {
          nodes[j].~WatcherNode();
        }
      }
      return rc;
    }
    guard.registered_count = i + 1u;
  }

  for (;;) {
    DrainWakeEvent(ev);
    if (cancel && cancel->load(std::memory_order_acquire)) {
      return UMX_ERR_CANCELED;
    }
    for (size_t i = 0u; i < count; ++i) {
      if (items[i].pred(items[i].ctx)) {
        if (out_ready_idx) {
          *out_ready_idx = i;
        }
        return UMX_OK;
      }
    }
    bool retried = false;
    for (size_t i = 0u; i < count; ++i) {
      NotifyHub *hub = ResolveHubForHot(items[i].hot);
      if (hub && hub->NeedLazyRetry()) {
        const umx_err retry_rc =
            hub->StartDispatcher(nullptr, /*wait_if_starting=*/false);
        if (retry_rc != UMX_OK) {
          return retry_rc;
        }
        retried = true;
      }
    }
    if (retried) {
      continue;
    }

    uint64_t slice_ns = 0u;
    bool infinite = false;
    if (!ComputeWaitSliceNs(timeout_ns, deadline_ns, &slice_ns, &infinite)) {
      return UMX_ERR_TIMEOUT;
    }
    WaitOneSlice(ev, infinite, slice_ns);
  }
}

bool WakeSupportsNativeWaitv() noexcept { return false; }

}  // namespace detail
}  // namespace umx
