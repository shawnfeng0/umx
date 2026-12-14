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

struct WatcherGroupGuard {
  WatcherNode *nodes{nullptr};
  size_t registered_count{0u};
  bool heap_allocated{false};

  ~WatcherGroupGuard() noexcept {
    if (!nodes) return;
    for (size_t i = registered_count; i > 0u; --i) {
      WatcherNode *n = &nodes[i - 1u];
      if (n->hub) {
        n->hub->UnregisterWatcher(n);
      }
      if (heap_allocated) {
        n->~WatcherNode();
      }
    }
    if (heap_allocated) {
      pal::FreeAligned(nodes);
    }
  }
};

umx_err WaitItemsImpl(const WaitChannelItem *items, size_t count,
                      WatcherNode *nodes, bool heap_allocated,
                      int64_t timeout_ns, size_t *out_ready_idx,
                      const std::atomic<bool> *cancel) noexcept {
  NotifyHub *hub = EnsureDefaultNotifyHub();
  if (!hub) return UMX_ERR_INVALID;

  const uint64_t deadline_ns = ComputeDeadlineNs(timeout_ns);

  // Declare WakeEvent BEFORE WatcherGroupGuard so all watchers unregister
  // before WakeEvent destructs.
  pal::WakeEvent ev;
  WatcherGroupGuard guard{nodes, 0u, heap_allocated};
  const umx_waker_t waker = MakeDirectWakeEventWaker(&ev);

  for (size_t i = 0u; i < count; ++i) {
    const umx_err rc =
        hub->RegisterWatcher(items[i].hot, &nodes[i], waker, /*wake_on_add=*/true);
    if (rc != UMX_OK) {
      if (heap_allocated) {
        for (size_t j = i; j < count; ++j) nodes[j].~WatcherNode();
      }
      return rc;
    }
    guard.registered_count = i + 1u;
  }

  for (;;) {
    (void)ev.TryWait();
    if (cancel && cancel->load(std::memory_order_acquire)) {
      return UMX_ERR_CANCELED;
    }
    for (size_t i = 0u; i < count; ++i) {
      if (items[i].pred(items[i].ctx)) {
        if (out_ready_idx) *out_ready_idx = i;
        return UMX_OK;
      }
    }
    if (hub->NeedLazyRetry()) {
      const umx_err retry_rc =
          hub->StartDispatcher(nullptr, /*wait_if_starting=*/false);
      if (retry_rc != UMX_OK) return retry_rc;
      continue;
    }

    uint64_t slice_ns = 0u;
    bool infinite = false;
    if (!ComputeWaitSliceNs(timeout_ns, deadline_ns, &slice_ns, &infinite)) {
      return UMX_ERR_TIMEOUT;
    }
    if (infinite) {
      ev.Wait();
    } else {
      (void)ev.WaitForNs(slice_ns);
    }
  }
}

template <typename TryFn>
umx_err RecvBlockingLoop(SubscriberBase *self, int64_t timeout_ns,
                         const std::atomic<bool> *cancel,
                         TryFn &&try_fn) noexcept {
  for (;;) {
    const umx_err rc = try_fn();
    if (rc != UMX_ERR_EMPTY) return rc;
    const umx_err wrc = self->WaitForData(timeout_ns, cancel);
    if (wrc != UMX_OK) return wrc;
  }
}

}  // namespace

WaitChannelItem MakeWaitChannelItem(const SubscriberBase &sub) noexcept {
  WaitChannelItem item{};
  if (!sub.valid()) return item;
  ChannelBacking *b = EngineAccess::SubBacking(sub);
  item.hot = &b->hot;
  item.pred = &SubHasDataPred;
  item.ctx = const_cast<SubscriberBase *>(&sub);
  return item;
}

WaitChannelItem MakeWaitChannelItem(const WaitItem &item) noexcept {
  const SubscriberBase *sub = NodeAccess::SubBase(item);
  return sub ? MakeWaitChannelItem(*sub) : WaitChannelItem{};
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

umx_err WaitChannelBell(ChannelHotHeader *hot, bool (*pred)(void *ctx),
                        void *ctx, int64_t timeout_ns,
                        const std::atomic<bool> *cancel) noexcept {
  if (!hot || !pred) return UMX_ERR_INVALID;
  if (cancel && cancel->load(std::memory_order_acquire)) return UMX_ERR_CANCELED;
  if (pred(ctx)) return UMX_OK;
  if (timeout_ns == 0) return UMX_ERR_TIMEOUT;

  const WaitChannelItem item{hot, pred, ctx};
  WatcherNode node{};
  return WaitItemsImpl(&item, 1u, &node, false, timeout_ns, nullptr, cancel);
}

umx_err WaitAnyChannel(const WaitChannelItem *items, size_t count,
                       int64_t timeout_ns, size_t *out_ready_idx,
                       const std::atomic<bool> *cancel) noexcept {
  if (count == 0u || count > kMaxWaitAnyChannels || !items) {
    return UMX_ERR_INVALID;
  }
  for (size_t i = 0u; i < count; ++i) {
    if (!items[i].hot || !items[i].pred) return UMX_ERR_INVALID;
  }
  if (cancel && cancel->load(std::memory_order_acquire)) return UMX_ERR_CANCELED;
  for (size_t i = 0u; i < count; ++i) {
    if (items[i].pred(items[i].ctx)) {
      if (out_ready_idx) *out_ready_idx = i;
      return UMX_OK;
    }
  }
  if (timeout_ns == 0) return UMX_ERR_TIMEOUT;

  WatcherNode inline_nodes[kInlineWaitNodes]{};
  WatcherNode *nodes = inline_nodes;
  bool heap_allocated = false;
  if (count > kInlineWaitNodes) {
    void *raw =
        pal::AllocAligned(count * sizeof(WatcherNode), alignof(WatcherNode));
    if (!raw) return UMX_ERR_NO_MEM;
    nodes = static_cast<WatcherNode *>(raw);
    for (size_t i = 0u; i < count; ++i) ::new (&nodes[i]) WatcherNode{};
    heap_allocated = true;
  }
  return WaitItemsImpl(items, count, nodes, heap_allocated, timeout_ns,
                       out_ready_idx, cancel);
}

umx_err SubscriberBase::WaitForData(int64_t timeout_ns,
                                    const std::atomic<bool> *cancel) const
    noexcept {
  if (!valid()) return error() != UMX_OK ? error() : UMX_ERR_INVALID;
  return WaitChannelBell(&backing_->hot, &SubHasDataPred,
                         const_cast<SubscriberBase *>(this), timeout_ns,
                         cancel);
}

umx_err SubscriberBase::RecvFixed(void *out, size_t size, int64_t timeout_ns,
                                  SampleMeta *meta_out,
                                  const std::atomic<bool> *cancel) noexcept {
  return RecvBlockingLoop(this, timeout_ns, cancel, [&]() {
    return TryRecvFixed(out, size, meta_out);
  });
}

umx_err SubscriberBase::RecvObject(void *out, int64_t timeout_ns,
                                   SampleMeta *meta_out,
                                   const std::atomic<bool> *cancel) noexcept {
  return RecvBlockingLoop(this, timeout_ns, cancel,
                          [&]() { return TryRecvObject(out, meta_out); });
}

umx_err SubscriberBase::RecvVarView(BytesView *out, int64_t timeout_ns,
                                    const std::atomic<bool> *cancel) noexcept {
  return RecvBlockingLoop(this, timeout_ns, cancel,
                          [&]() { return TryRecvVarView(out); });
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
