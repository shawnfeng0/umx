#include "core/wake.h"

#include <climits>
#include <cstdint>
#include <new>

#include "core/channel_backing.h"
#include "core/dispatcher.h"
#include <umx/node.h>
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
  WatcherNode *nodes{nullptr};
  size_t registered_count{0u};
  bool heap_allocated{false};

  ~MultiWatcherGuard() noexcept {
    if (nodes) {
      for (size_t i = registered_count; i > 0u; --i) {
        const size_t idx = i - 1u;
        NotifyHub *hub = nodes[idx].hub;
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

WaitChannelItem MakeWaitChannelItem(const SubscriberBase &sub) noexcept {
  WaitChannelItem item{};
  if (!sub.valid()) return item;
  ChannelBacking *b = EngineAccess::SubBacking(sub);
  item.hot = &b->hot;
  item.domain = b->domain;
  item.pred = &SubHasDataPred;
  item.ctx = const_cast<SubscriberBase *>(&sub);
  return item;
}

WaitChannelItem MakeWaitChannelItem(const WaitItem &item) noexcept {
  const SubscriberBase *sub = NodeAccess::SubBase(item);
  if (!sub) return WaitChannelItem{};
  return MakeWaitChannelItem(*sub);
}

ChannelHotHeader *GetHotHeader(const WaitItem &item) noexcept {
  return MakeWaitChannelItem(item).hot;
}

void RetainChannelBacking(ChannelBacking *b) noexcept { RetainBacking(b); }

ChannelBacking *RetainChannelBackingForWaitItem(const WaitItem &item) noexcept {
  const SubscriberBase *sub = NodeAccess::SubBase(item);
  if (!sub || !sub->valid()) return nullptr;
  ChannelBacking *b = EngineAccess::SubBacking(*sub);
  if (!b) return nullptr;
  RetainBacking(b);
  return b;
}

void ReleaseChannelBacking(ChannelBacking *b) noexcept { ReleaseBacking(b); }

void NotifyChannel(ChannelHotHeader *hot) noexcept { NotifyChannelHot(hot); }

umx_err WaitChannelBellForDomain(DomainContext *domain, ChannelHotHeader *hot,
                                 bool (*pred)(void *ctx), void *ctx,
                                 int64_t timeout_ns,
                                 const std::atomic<bool> *cancel) noexcept {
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

  NotifyHub *hub =
      domain ? EnsureDomainNotifyHub(domain) : ResolveHubForHot(hot);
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
  const umx_err reg_rc =
      hub->RegisterWatcher(hot, &node, waker, /*wake_on_add=*/true);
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

umx_err WaitChannelBell(ChannelHotHeader *hot, bool (*pred)(void *ctx), void *ctx,
                        int64_t timeout_ns,
                        const std::atomic<bool> *cancel) noexcept {
  return WaitChannelBellForDomain(nullptr, hot, pred, ctx, timeout_ns, cancel);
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
    void *raw =
        pal::AllocAligned(count * sizeof(WatcherNode), alignof(WatcherNode));
    if (!raw) {
      return UMX_ERR_NO_MEM;
    }
    nodes = static_cast<WatcherNode *>(raw);
    for (size_t i = 0u; i < count; ++i) {
      ::new (&nodes[i]) WatcherNode{};
    }
    heap_allocated = true;
  }

  MultiWatcherGuard guard{nodes, 0u, heap_allocated};
  const umx_waker_t waker = MakeDirectWakeEventWaker(&ev);

  for (size_t i = 0u; i < count; ++i) {
    NotifyHub *hub = items[i].domain ? EnsureDomainNotifyHub(items[i].domain)
                                     : ResolveHubForHot(items[i].hot);
    if (!hub) {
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
      NotifyHub *hub = nodes[i].hub;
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

umx_err SubscriberBase::WaitForData(int64_t timeout_ns,
                                    const std::atomic<bool> *cancel) const
    noexcept {
  if (!valid()) return error() != UMX_OK ? error() : UMX_ERR_INVALID;
  return WaitChannelBellForDomain(backing_->domain, &backing_->hot,
                                  &SubHasDataPred,
                                  const_cast<SubscriberBase *>(this),
                                  timeout_ns, cancel);
}

umx_err SubscriberBase::RecvFixed(void *out, size_t size, int64_t timeout_ns,
                                  SampleMeta *meta_out,
                                  const std::atomic<bool> *cancel) noexcept {
  for (;;) {
    const umx_err rc = TryRecvFixed(out, size, meta_out);
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

umx_err SubscriberBase::RecvObject(void *out, int64_t timeout_ns,
                                   SampleMeta *meta_out,
                                   const std::atomic<bool> *cancel) noexcept {
  for (;;) {
    const umx_err rc = TryRecvObject(out, meta_out);
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

umx_err SubscriberBase::RecvVarView(BytesView *out, int64_t timeout_ns,
                                    const std::atomic<bool> *cancel) noexcept {
  for (;;) {
    const umx_err rc = TryRecvVarView(out);
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

umx_err SubscriberBase::RecvVarCopy(void *out, size_t buf_cap, uint32_t *out_len,
                                    int64_t timeout_ns, SampleMeta *meta_out,
                                    const std::atomic<bool> *cancel) noexcept {
  for (;;) {
    const umx_err rc = TryRecvVarCopy(out, buf_cap, out_len, meta_out);
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

}  // namespace detail

bool WaitItem::valid() const noexcept { return sub_ != nullptr && sub_->valid(); }

umx_err WaitAny(const WaitItem *items, size_t count, int64_t timeout_ns,
                size_t *out_ready_index,
                const std::atomic<bool> *cancel) noexcept {
  if (!items || count == 0u || count > detail::kMaxWaitAnyChannels) {
    return UMX_ERR_INVALID;
  }
  constexpr size_t kInlineItems = 16u;
  detail::WaitChannelItem stack_items[kInlineItems]{};
  detail::WaitChannelItem *raw_items = stack_items;
  void *heap_items = nullptr;
  if (count > kInlineItems) {
    heap_items = pal::AllocAligned(
        count * sizeof(detail::WaitChannelItem),
        alignof(detail::WaitChannelItem));
    if (!heap_items) return UMX_ERR_NO_MEM;
    raw_items = static_cast<detail::WaitChannelItem *>(heap_items);
  }
  for (size_t i = 0u; i < count; ++i) {
    raw_items[i] = detail::MakeWaitChannelItem(items[i]);
  }
  const umx_err rc = detail::WaitAnyChannel(raw_items, count, timeout_ns,
                                            out_ready_index, cancel);
  if (heap_items) {
    pal::FreeAligned(heap_items);
  }
  return rc;
}

}  // namespace umx
